"""The watch loop: ingest over loopback HTTP and the drop dir, the 1 s first-trade probe, prewarm at
arming, entry then stop over keep-alive HTTP to a mock fapi, stop-failure flatten, crash recovery,
paper == live, latency records, and the bench. Mock HTTP and in-process fakes only."""

import io
import json
import queue
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from listings import bench, cli, daemon, engine, latency, net
from listings.core import MIN
from listings.executors import BinanceFuturesExecutor, PaperExecutor, client_id
from listings.market import Market, Upstream
from listings.mock_fapi import FILL_MS, FakeAccount, MockFapi, env_for
from listings.store import Store

from .fakes import T0, TEST_LIMITS, TEST_USD, PublicApi

RECV = T0 + 15_000
FIRST = T0  # Bithumb: anchor = min(first trade, alert) = T0
ENTRY = T0 + 2 * MIN


def bithumb(i="1", symbol="BTW"):
    return {"id": i, "event": "listing_live", "exchange": "Bithumb", "symbol": symbol, "pairs": f"KRW-{symbol}",
            "detected_ms": RECV - 1000, "recv_ms": RECV}


def probes(api):
    return [u for u in api.calls if "count=1" in u]


class Rig:
    """An engine on a controllable clock, with paper or a live executor on a loopback MockFapi."""

    def __init__(self, test, executor="paper", account=None, delay_ms=0.0, path=":memory:"):
        self.clock = [RECV + 1000]
        self.api = PublicApi(perps={"BTWUSDT": "TRADING"}, korean_trades=[],
                             price=lambda t: (0.12345, 0.125, 0.12, 0.1235))
        self.store = Store(path)
        test.addCleanup(self.store.close)
        test.addCleanup(net.close_all)
        market = Market(self.api)
        if executor == "binance":
            self.mock = MockFapi(account or FakeAccount(), delay_ms).__enter__()
            test.addCleanup(self.mock.__exit__)
            ex = BinanceFuturesExecutor(env_for(self.mock.url))
        else:
            self.mock = None
            ex = PaperExecutor(market, usd=TEST_USD)
        self.ex = ex
        self.ctx = engine.Ctx(self.store, market, {executor: ex}, executor, self.clock[0], clock=lambda: self.clock[0],
                              limits=TEST_LIMITS)
        self.engine = engine.Engine(self.ctx)

    def at(self, ms):
        self.clock[0] = ms
        self.engine.run_once()
        return self

    def row(self, i="1"):
        return self.store.get(i)

    def stages(self, i="1"):
        st = self.store.stamps().get(i, {})
        return [s for s in latency.STAGES if s in st]


class PollingTrigger(unittest.TestCase):
    def test_probe_once_a_second_then_fire_at_the_entry_minute(self):
        r = Rig(self)
        engine.ingest_records(r.store, [bithumb()])
        r.at(RECV + 1000)
        self.assertEqual(r.row()["state"], "waiting_first_krw_trade")
        self.assertEqual(len(probes(r.api)), 1)
        r.at(RECV + 1500)  # not due yet: no second request within the second
        self.assertEqual(len(probes(r.api)), 1)
        r.at(RECV + 2000)
        self.assertEqual(len(probes(r.api)), 2)

        r.api.korean_trades = [FIRST]
        r.at(RECV + 3000)
        row = r.row()
        self.assertEqual((row["state"], row["first_trade_ms"], row["entry_ms"]), ("waiting_first_krw_trade", FIRST, ENTRY))
        self.assertIn("first_krw_trade_seen", r.stages())

        r.at(ENTRY - 1)
        self.assertEqual(r.row()["state"], "waiting_first_krw_trade")
        self.assertEqual(r.engine.next_wake_ms(), ENTRY)  # the loop sleeps until exactly the entry minute
        r.at(ENTRY)
        row = r.row()
        self.assertEqual((row["state"], row["entry_px"], row["entry_lag_s"]), ("open", 0.12345, 0.0))
        self.assertEqual(r.stages(), list(latency.STAGES))

    def test_korean_429_pauses_probes_to_that_exchange(self):
        r = Rig(self)
        engine.ingest_records(r.store, [bithumb()])
        inner = r.api

        def limited(url):
            if "count=1" in url:
                inner.calls.append(url)
                raise Upstream("api.bithumb.com: HTTP 429", 429)
            return inner(url)

        r.ctx.market.get = limited
        r.at(RECV + 1000)
        for dt in (2000, 6000, 10_000):
            r.at(RECV + dt)
        self.assertEqual(len(probes(inner)), 1)
        r.at(RECV + 12_000)
        self.assertEqual(len(probes(inner)), 2)

    def test_tick_is_one_pass_of_the_same_loop(self):
        r = Rig(self)
        r.api.korean_trades = [FIRST]
        engine.ingest_records(r.store, [bithumb()])
        ctx = engine.Ctx(r.store, r.ctx.market, r.ctx.executors, "paper", ENTRY + 30_000, limits=TEST_LIMITS)
        notes = engine.tick(ctx)
        self.assertEqual(r.row()["state"], "open")
        self.assertIn("1 BTW: pending -> waiting_first_krw_trade", notes)
        self.assertEqual(r.stages(), list(latency.STAGES))


class LiveFirePath(unittest.TestCase):
    def armed(self, account=None):
        r = Rig(self, "binance", account)
        engine.ingest_records(r.store, [bithumb()])
        r.at(RECV + 1000)
        return r

    def test_prewarm_happens_at_arming_not_at_entry(self):
        r = self.armed()
        paths = r.mock.paths()
        for p in ("GET /fapi/v1/exchangeInfo", "GET /fapi/v1/positionSide/dual",
                  "POST /fapi/v1/leverage", "POST /fapi/v1/marginType", "GET /fapi/v3/positionRisk",
                  "GET /fapi/v1/premiumIndex"):
            self.assertIn(p, paths)
        by = {f"{q['method']} {q['path']}": q["params"] for q in r.mock.requests}
        self.assertEqual((by["POST /fapi/v1/leverage"]["leverage"], by["POST /fapi/v1/marginType"]["marginType"]),
                         ("1", "ISOLATED"))
        self.assertNotIn("POST /fapi/v1/order", paths)
        self.assertEqual(r.stages(), ["alert_received", "armed"])

    def test_entry_then_stop_back_to_back_on_one_kept_alive_connection(self):
        r = self.armed()
        r.api.korean_trades = [FIRST]
        r.at(RECV + 2000)
        r.at(ENTRY - 2000)  # the pre-entry clock sync
        n = len(r.mock.requests)
        r.at(ENTRY)
        fired = r.mock.paths()[n:]
        self.assertEqual(fired[:2], ["POST /fapi/v1/order", "POST /fapi/v1/algoOrder"])
        stop = r.mock.requests[n + 1]["params"]
        self.assertEqual((stop["type"], stop["workingType"], stop["reduceOnly"], stop["triggerPrice"], stop["quantity"]),
                         ("STOP_MARKET", "MARK_PRICE", "true", "0.1481", "162"))
        row = r.row()
        self.assertEqual((row["state"], row["executor"], row["entry_px"], row["qty"], row["entry_ms"]),
                         ("open", "binance", 0.12345, 162.0, FILL_MS))
        self.assertEqual(r.mock.connections, 1)
        self.assertEqual(r.stages(), list(latency.STAGES))

    def test_stop_failure_flattens_and_settles_the_trade(self):
        acct = FakeAccount()
        acct.fail_next["POST /fapi/v1/algoOrder"] = [(400, {"code": -2021, "msg": "Order would immediately trigger."})]
        r = self.armed(acct)
        r.api.korean_trades = [FIRST]
        r.at(ENTRY)
        row = r.row()
        self.assertEqual((row["state"], row["exit_reason"]), ("closed", "stop_failed"))
        closes = [q["params"] for q in r.mock.requests if q["path"] == "/fapi/v1/order" and q["method"] == "POST"]
        self.assertEqual([(c["side"], c.get("reduceOnly")) for c in closes], [("SELL", "false"), ("BUY", "true")])
        self.assertEqual(acct._amt(), "0")
        self.assertTrue(any("stop placement failed" in n for n in r.ctx.notes))

    def test_a_trade_with_a_decision_is_recovered_never_fired_twice(self):
        acct = FakeAccount()
        r = self.armed(acct)
        r.api.korean_trades = [FIRST]
        r.at(RECV + 2000)
        # A previous process decided and sent the order, then died before recording the fill.
        r.store.stamp("1", "decision", *latency.now())
        acct.orders[client_id("1", "o")] = {"status": "FILLED", "avgPrice": "0.12345", "executedQty": "162",
                                            "updateTime": FILL_MS}
        acct.positions = [{"symbol": "BTWUSDT", "positionAmt": "-162", "notional": "-19.9"}]
        r.engine = engine.Engine(r.ctx)  # the restarted process
        r.at(ENTRY + 5000)
        self.assertEqual(r.row()["state"], "open")
        self.assertEqual(r.mock.paths().count("POST /fapi/v1/order"), 0)
        self.assertEqual(r.mock.paths().count("POST /fapi/v1/algoOrder"), 1)  # the missing stop is put in place


class PaperEqualsLive(unittest.TestCase):
    def run_to_open(self, executor):
        r = Rig(self, executor)
        r.api.korean_trades = [FIRST]
        engine.ingest_records(r.store, [bithumb()])
        r.at(RECV + 1000)
        r.at(ENTRY)
        return r

    def test_same_stages_and_same_order_fields(self):
        paper, live = self.run_to_open("paper"), self.run_to_open("binance")
        self.assertEqual(paper.stages(), live.stages())
        self.assertEqual((paper.row()["state"], paper.row()["entry_px"]), ("open", 0.12345))

        calls = [r["params"] for r in live.mock.requests
                 if r["path"] in ("/fapi/v1/order", "/fapi/v1/algoOrder") and r["method"] == "POST"]
        self.assertEqual(len(calls), len(paper.ex.sent))
        for simulated, request in zip(paper.ex.sent, calls):
            fields = request.keys() - {"signature", "timestamp", "recvWindow"}
            self.assertEqual(set(simulated), fields)
            for key in simulated.keys() - {"quantity", "triggerPrice"}:
                value = simulated[key]
                self.assertEqual(str(value).lower() if isinstance(value, bool) else str(value), request[key])


class Ingest(unittest.TestCase):
    def watcher(self, d, **kw):
        r = Rig(self, path=str(Path(d) / "listings.sqlite3"))
        logs = []
        inbox = queue.Queue()
        w = daemon.Watcher(r.engine, inbox, log=logs.append, **kw)
        return r, w, inbox, logs

    def post(self, port, payload, headers=None):
        req = urllib.request.Request(f"http://127.0.0.1:{port}/ingest", data=json.dumps(payload).encode(),
                                     headers={"Content-Type": "application/json", **(headers or {})}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def serve(self, inbox, secret):
        server = daemon.ingest_server(inbox, 0, secret)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def test_http_ingest_is_loopback_only_checks_the_secret_and_wakes_the_loop(self):
        with tempfile.TemporaryDirectory() as d:
            r, w, inbox, logs = self.watcher(d, poll_s=5.0)
            server = self.serve(inbox, "s3cret")
            host, port = server.server_address
            self.assertEqual(host, "127.0.0.1")
            self.assertEqual(self.post(port, bithumb())[0], 401)
            self.assertEqual(self.post(port, bithumb(), {"X-Listings-Secret": "wrong"})[0], 401)
            self.assertTrue(inbox.empty())

            stop = threading.Event()
            w.log = lambda m: (logs.append(m), m.startswith("ingest http") and stop.set())
            sent = {}

            def later():
                time.sleep(0.3)
                sent["t"] = time.monotonic()
                sent["reply"] = self.post(port, {"records": [bithumb("7"), {"no": "id"}]}, {"X-Listings-Secret": "s3cret"})

            threading.Thread(target=later, daemon=True).start()
            w.run(stop)  # poll_s is 5 s: only the queued event can end this quickly
            self.assertLess(time.monotonic() - sent["t"], 1.0)
            self.assertEqual(sent["reply"], (202, {"queued": 2}))
            self.assertEqual(r.store.get("7")["id"], "7")
            self.assertIn("alert_received", r.store.stamps()["7"])
            self.assertIn("ingest http: new=['7'] duplicate=[] invalid=1", logs)

    def test_drop_dir_files_are_ingested_and_moved(self):
        with tempfile.TemporaryDirectory() as d:
            drop = Path(d) / "drop"
            drop.mkdir()
            r, w, _, logs = self.watcher(d, drop_dir=drop)
            (drop / "a.json").write_text(json.dumps([bithumb("1"), bithumb("2")]))
            (drop / "b.json").write_text("{not json")
            (drop / "c.json.tmp").write_text(json.dumps(bithumb("3")))  # still being written
            w.pass_once()
            self.assertEqual(sorted(t["id"] for t in r.store.rows()), ["1", "2"])
            self.assertEqual(sorted(p.name for p in drop.rglob("*") if p.is_file()),
                             ["a.json", "b.json", "c.json.tmp"])
            self.assertTrue((drop / "done" / "a.json").exists() and (drop / "bad" / "b.json").exists())
            self.assertEqual(r.row("1")["state"], "waiting_first_krw_trade")  # the same pass armed it


class Commands(unittest.TestCase):
    def run_cli(self, *argv, env):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = cli.main(list(argv), env=env)
        return code, out.getvalue(), err.getvalue()

    def test_latency_command_reports_the_headline(self):
        with tempfile.TemporaryDirectory() as d:
            r = Rig(self, path=str(Path(d) / "listings.sqlite3"))
            r.api.korean_trades = [FIRST]
            engine.ingest_records(r.store, [bithumb()])
            r.at(ENTRY)
            code, out, _ = self.run_cli("latency", "--json", env={"LISTINGS_STATE_DIR": d})
        self.assertEqual(code, 0)
        rep = json.loads(out)
        self.assertEqual((rep["headline"], rep["headline_ms"]["n"]), ("decision->order_sent", 1))
        self.assertEqual(rep["events"][0]["stages"], list(latency.STAGES))
        self.assertGreaterEqual(rep["headline_ms"]["p50"], 0)

    def test_tick_refuses_while_another_loop_holds_the_state_dir(self):
        with tempfile.TemporaryDirectory() as d:
            with cli.loop_lock(Path(d)):
                code, _, err = self.run_cli("tick", env={"LISTINGS_STATE_DIR": d})
        self.assertEqual(code, 1)
        self.assertIn("loop.lock", err)


class Bench(unittest.TestCase):
    def test_decision_to_order_sent_p95_under_100ms_on_the_loopback_mock(self):
        r = bench.run(runs=200, delay_ms=2.0)
        self.assertEqual((r["orders_received"], r["stops_received"], r["connections"]), (200, 200, 1))
        s = r["decision->order_sent"]
        self.assertEqual(s["n"], 200)
        self.assertLess(s["p95"], 100.0)
        self.assertGreaterEqual(r["order_sent->ack"]["p50"], 2.0)  # the mock's delay is really on the wire


if __name__ == "__main__":
    unittest.main()
