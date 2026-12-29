"""Paper state machine through ingest/tick/report with offline public APIs, plus the CLI."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from listings import cli, core, engine
from listings.core import HOUR, MIN
from listings.executors import PaperExecutor
from listings.market import Market
from listings.store import Store

from .fakes import T0, TEST_LIMITS, TEST_USD, PublicApi

DAY = core.HOLD_MIN * MIN


def upbit_event(i="1", symbol="X", recv=T0 + 15_000, pairs=None, event="listing_live", exchange="Upbit"):
    pairs = f"USDT-{symbol}|KRW-{symbol}|BTC-{symbol}" if pairs is None else pairs
    return {"id": i, "event": event, "exchange": exchange, "symbol": symbol, "pairs": pairs,
            "detected_ms": recv - 1000, "recv_ms": recv}


class Harness:
    def __init__(self, test: unittest.TestCase, api: PublicApi):
        self.store = Store(":memory:")
        test.addCleanup(self.store.close)
        self.api = api
        self.market = Market(api)

    def tick(self, now, **kw):
        ctx = engine.Ctx(self.store, Market(self.api), {"paper": PaperExecutor(self.market, usd=TEST_USD)}, "paper", now,
                         **{"limits": TEST_LIMITS, **kw})
        return engine.tick(ctx)

    def row(self, i="1"):
        return self.store.get(i)


class Lifecycle(unittest.TestCase):
    FIRST = T0 + 47 * MIN  # first KRW trade on Upbit, 47 min after the live alert
    ENTRY = T0 + 49 * MIN

    def api(self, stop=False):
        def price(t):
            if stop and t == self.ENTRY + 90 * MIN:
                return (101.0, 125.0, 100.0, 118.0)
            if t == self.ENTRY + DAY:
                return (91.0, 92.0, 89.0, 90.0)
            return (100.0, 101.0, 99.0, 100.0)
        funding = [(T0 + 8 * HOUR, 0.0001), (T0 + 16 * HOUR, 0.0002), (T0 + 48 * HOUR, 0.01)]
        return PublicApi(korean_trades=[self.FIRST, self.FIRST + MIN], price=price, funding=funding)

    def test_pending_waits_for_first_krw_trade_then_opens_and_time_exits(self):
        h = Harness(self, self.api())
        engine.ingest(h.store, upbit_event(), T0)
        h.api.korean_trades = []
        h.tick(T0 + 20 * MIN)
        self.assertEqual(h.row()["state"], "waiting_first_krw_trade")

        h.api.korean_trades = [self.FIRST, self.FIRST + MIN]
        h.tick(self.FIRST + 30_000)  # first trade seen, entry minute not yet open
        r = h.row()
        self.assertEqual((r["state"], r["first_trade_ms"], r["entry_ms"]), ("waiting_first_krw_trade", self.FIRST, self.ENTRY))

        h.tick(self.ENTRY + 20_000)
        r = h.row()
        self.assertEqual((r["state"], r["executor"], r["entry_px"]), ("open", "paper", 100.0))
        self.assertAlmostEqual(r["qty"] * r["entry_px"], TEST_USD)
        self.assertAlmostEqual(r["slippage_proxy_pct"], 0.05)

        h.tick(self.ENTRY + DAY)  # +24h candle still forming
        self.assertEqual(h.row()["state"], "open")

        h.tick(self.ENTRY + DAY + MIN)
        r = h.row()
        self.assertEqual((r["state"], r["exit_reason"], r["exit_px"]), ("closed", "time", 90.0))
        self.assertAlmostEqual(r["gross_pct"], 10.0)
        self.assertAlmostEqual(r["mfe_pct"], 11)
        self.assertAlmostEqual(r["mae_pct"], 1)
        self.assertAlmostEqual(r["funding_pct"], 0.03)
        self.assertAlmostEqual(r["net_pct"], 9.43)

    def test_stop_at_plus_20(self):
        h = Harness(self, self.api(stop=True))
        engine.ingest(h.store, upbit_event(), T0)
        h.tick(self.ENTRY + 3 * HOUR)
        r = h.row()
        self.assertEqual((r["state"], r["exit_reason"], r["exit_ms"]), ("stopped", "stop", self.ENTRY + 90 * MIN))
        self.assertAlmostEqual(r["gross_pct"], -20.0)
        self.assertAlmostEqual(r["net_pct"], -20.6, places=6)

    def test_tick_is_idempotent(self):
        h = Harness(self, self.api())
        engine.ingest(h.store, upbit_event(), T0)
        for now in (self.ENTRY + 5 * MIN, self.ENTRY + 2 * DAY):
            h.tick(now)
            first = h.store.rows()
            h.tick(now)
            strip = lambda rows: [{k: v for k, v in r.items() if k != "updated_ms"} for r in rows]  # noqa: E731
            self.assertEqual(strip(h.store.rows()), strip(first))
        self.assertEqual(h.row()["state"], "closed")

    def test_ingest_is_idempotent_by_id(self):
        h = Harness(self, self.api())
        self.assertTrue(engine.ingest(h.store, upbit_event(), T0)[1])
        self.assertFalse(engine.ingest(h.store, {**upbit_event(), "symbol": "OTHER"}, T0)[1])
        self.assertEqual([r["symbol"] for r in h.store.rows()], ["X"])


class Skips(unittest.TestCase):
    def reason(self, event, api=None, now=T0 + HOUR, **kw):
        h = Harness(self, api or PublicApi(korean_trades=[T0 + 5 * MIN]))
        engine.ingest(h.store, event, T0)
        h.tick(now, **kw)
        r = h.row(event["id"])
        return r["state"], r["reason"]

    def test_screening_reasons(self):
        self.assertEqual(self.reason(upbit_event(event="listing_announced")), ("skipped", "non_listing_event"))
        self.assertEqual(self.reason(upbit_event(exchange="OKX")), ("skipped", "not_korean_exchange"))
        self.assertEqual(self.reason(upbit_event(pairs="USDT-X|BTC-X")), ("skipped", "no_krw_pair"))
        self.assertEqual(self.reason(upbit_event(symbol="NOPE")), ("skipped", "no_perp"))
        self.assertEqual(self.reason(upbit_event(), PublicApi(perps={"XUSDT": "SETTLING"})), ("skipped", "not_trading"))

    def test_recent_old_event_uses_receipt_window_and_exact_base(self):
        limits = core.Limits.from_env({"LISTINGS_RELISTING_LOOKBACK_MIN": str(core.HOLD_MIN)})
        for symbol, age, expected in (("X_OLD", DAY, "relisting"), ("X_OLD", DAY + MIN, None),
                                      ("X_OLD", -MIN, None), ("XX_OLD", MIN, None)):
            with self.subTest(symbol=symbol, age=age):
                h = Harness(self, PublicApi())
                engine.ingest(h.store, upbit_event("old", symbol, T0 - age, exchange="Bithumb"), T0)
                engine.ingest(h.store, upbit_event(recv=T0, exchange="Bithumb"), T0)
                h.tick(T0, limits=limits)
                self.assertEqual(h.row()["reason"], expected)

    def test_duplicate_symbol_across_exchanges(self):
        for state in ("pending", "waiting_first_krw_trade", "open"):
            with self.subTest(state=state):
                h = Harness(self, PublicApi())
                engine.ingest(h.store, upbit_event(recv=T0), T0)
                if state == "open":
                    h.api.korean_trades = [T0]
                if state != "pending":
                    h.tick(T0 + HOUR)
                self.assertEqual(h.row()["state"], state)
                engine.ingest(h.store, upbit_event("2", "x", T0 + HOUR, pairs="KRW-X", exchange="Bithumb"), T0)
                ctx = engine.Ctx(h.store, h.market, {}, "paper", T0 + HOUR)
                engine.Engine(ctx).advance(h.row("2"))
                self.assertEqual((h.row("2")["state"], h.row("2")["reason"]), ("skipped", "duplicate_symbol"))
                self.assertEqual(h.row()["state"], state)

    def test_closed_trade_releases_symbol(self):
        h = Harness(self, PublicApi(korean_trades=[T0]))
        engine.ingest(h.store, upbit_event(recv=T0), T0)
        later = T0 + DAY + HOUR
        h.tick(later)
        self.assertEqual(h.row()["state"], "closed")
        engine.ingest(h.store, upbit_event("2", recv=later, exchange="Bithumb"), later)
        h.api.korean_trades = [later]
        h.tick(later + HOUR)
        self.assertEqual(h.row("2")["state"], "open")

    def test_no_first_trade_within_6h_times_out(self):
        self.assertEqual(self.reason(upbit_event(), PublicApi(), now=T0 + 5 * HOUR), ("waiting_first_krw_trade", None))
        self.assertEqual(self.reason(upbit_event(), PublicApi(), now=T0 + 7 * HOUR), ("skipped", "first_krw_trade_timeout"))

    def test_kill_switch_blocks_new_entries(self):
        self.assertEqual(self.reason(upbit_event(), kill=True), ("skipped", "kill_switch"))

    def test_live_entry_lag_limit(self):
        self.assertEqual(self.reason(upbit_event(), now=T0 + HOUR, max_entry_lag_ms=10 * MIN),
                         ("skipped", "entry_window_missed"))

    def test_max_open_at_entry_time(self):
        h = Harness(self, PublicApi(korean_trades=[T0 + 5 * MIN], perps={"AUSDT": "TRADING", "BUSDT": "TRADING", "CUSDT": "TRADING"}))
        for i, sym in enumerate("ABC"):
            engine.ingest(h.store, upbit_event(i=str(i), symbol=sym, recv=T0 + i * 1000), T0)
        h.tick(T0 + HOUR)
        self.assertEqual([(r["symbol"], r["state"], r["reason"]) for r in h.store.rows()],
                         [("A", "open", None), ("B", "open", None), ("C", "skipped", "max_open")])

    def test_pause_after_loss_streak(self):
        h = Harness(self, PublicApi(korean_trades=[T0 + 5 * MIN]))
        for i in range(TEST_LIMITS.pause_loss_streak):
            h.store.db.execute("INSERT INTO trades (id, detected_ms, recv_ms, state, executor, entry_ms, exit_ms, net_pct)"
                               " VALUES (?, 0, 0, 'closed', 'paper', ?, ?, -1.0)", (f"L{i}", i, T0 - HOUR + i))
        engine.ingest(h.store, upbit_event(), T0)
        h.tick(T0 + HOUR)
        self.assertEqual((h.row()["state"], h.row()["reason"]), ("skipped", "paused_loss_streak"))


class RealizedLoss(unittest.TestCase):
    def record(self, h, name, exit_ms, net, state="closed"):
        engine.ingest(h.store, upbit_event(name, name, exit_ms - DAY), T0)
        h.store.update(name, exit_ms, state=state, executor="paper", entry_ms=exit_ms - DAY,
                       exit_ms=exit_ms, qty=2, entry_px=TEST_USD, net_pct=net)

    def test_art_rollover_after_recovery(self):
        saturday = T0 + 19 * HOUR
        monday = saturday + 2 * DAY
        for period, reset in (("daily", saturday), ("weekly", monday)):
            with self.subTest(period=period):
                h = Harness(self, PublicApi())
                limits = core.Limits.from_env({f"LISTINGS_PAUSE_{period.upper()}_LOSS_USD": str(TEST_USD * 2 / 100)})
                ctx = engine.Ctx(h.store, h.market, {}, "paper", reset, limits=limits)
                trade = upbit_event()
                self.record(h, "gain", T0, 1)
                self.record(h, "loss", T0 + MIN, -1)
                self.assertIsNone(engine.entry_block(ctx, trade, T0 + MIN))
                self.record(h, "stop", T0 + 2 * MIN, -1, "stopped")
                self.record(h, "recovery", T0 + 3 * MIN, 1)
                self.assertEqual(engine.entry_block(ctx, trade, reset - 1), f"paused_{period}_loss")
                self.assertIsNone(engine.entry_block(ctx, trade, reset))

    def test_live_checks_losses_since_scheduled_entry(self):
        h = Harness(self, PublicApi())
        self.record(h, "loss", T0 + MIN, -1)
        limits = core.Limits(pause_daily_loss_usd=TEST_USD * 2 / 100)
        ctx = engine.Ctx(h.store, h.market, {}, "binance", T0 + MIN, limits=limits)
        self.assertEqual(engine.entry_block(ctx, upbit_event(), T0), "paused_daily_loss")

    def test_paper_pauses_block_only_new_entries(self):
        for period, stop in (("daily", True), ("weekly", False)):
            with self.subTest(period=period):
                api = PublicApi(perps={"XUSDT": "TRADING", "YUSDT": "TRADING"}, korean_trades=[T0])
                h = Harness(self, api)
                limits = core.Limits.from_env({f"LISTINGS_PAUSE_{period.upper()}_LOSS_USD": str(TEST_USD * 2 / 100)})
                engine.ingest(h.store, upbit_event(), T0)
                h.tick(T0 + HOUR, limits=limits)
                self.assertEqual(h.row()["state"], "open")
                self.record(h, "loss", T0 + HOUR, -1)
                api.korean_trades = [T0 + HOUR]
                engine.ingest(h.store, upbit_event("2", "Y", T0 + HOUR), T0 + HOUR)
                h.tick(T0 + 2 * HOUR, limits=limits)
                self.assertEqual((h.row("2")["state"], h.row("2")["reason"]), ("skipped", f"paused_{period}_loss"))
                self.assertEqual(h.row()["state"], "open")
                if stop:
                    api.price = lambda t: (100, 125 if t == T0 + 2 * HOUR else 100, 100, 100)
                h.tick(T0 + (3 * HOUR if stop else DAY + HOUR), limits=limits)
                self.assertEqual(h.row()["exit_reason"], "stop" if stop else "time")


class Cli(unittest.TestCase):
    def run_cli(self, *argv, env):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = cli.main(list(argv), env=env)
        return code, out.getvalue(), err.getvalue()

    def test_ingest_file_twice_then_report(self):
        with tempfile.TemporaryDirectory() as d:
            env = {"LISTINGS_STATE_DIR": d}
            f = Path(d) / "ev.json"
            f.write_text(json.dumps({"records": [upbit_event(), upbit_event(i="2")]}))
            self.assertEqual(json.loads(self.run_cli("ingest", "--file", str(f), env=env)[1])["new"], ["1", "2"])
            self.assertEqual(json.loads(self.run_cli("ingest", "--file", str(f), env=env)[1])["duplicate"], ["1", "2"])
            code, out, _ = self.run_cli("report", env=env)
            self.assertEqual(code, 0)
            self.assertIn("FAIL  n", out)
            self.assertTrue(os.path.exists(Path(d) / "listings.sqlite3"))

    def test_paper_starts_without_live_risk_settings(self):
        with tempfile.TemporaryDirectory() as d:
            code, out, err = self.run_cli("tick", env={"LISTINGS_STATE_DIR": d})
            self.assertEqual(code, 0, err)
            self.assertEqual(json.loads(out)["executor"], "paper")

    def test_binance_executor_requires_live_flag_and_keys(self):
        for env, missing in (({}, "LISTINGS_LIVE=true"), ({"LISTINGS_LIVE": "true"}, "BINANCE_FUTURES_API_KEY")):
            with self.subTest(missing=missing), tempfile.TemporaryDirectory() as d:
                code, _, err = self.run_cli("tick", "--executor", "binance", env={**env, "LISTINGS_STATE_DIR": d})
                self.assertEqual(code, 1)
                self.assertIn(missing, err)

    def test_binance_executor_refuses_mainnet_without_live_flag(self):
        env = {"BINANCE_FUTURES_BASE_URL": "https://fapi.binance.com"}
        with tempfile.TemporaryDirectory() as d:
            code, _, err = self.run_cli("tick", "--executor", "binance", env={**env, "LISTINGS_STATE_DIR": d})
        self.assertEqual(code, 1)
        self.assertIn("LISTINGS_LIVE=true", err)

    def test_kill_switch_file_and_env(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertFalse(cli.kill_switch({}, Path(d)))
            self.assertTrue(cli.kill_switch({"LISTINGS_KILL": "1"}, Path(d)))
            (Path(d) / "KILL").touch()
            self.assertTrue(cli.kill_switch({}, Path(d)))

    def test_since_accepts_id_or_date(self):
        self.assertEqual(cli.parse_since("157"), (157, 0))
        self.assertEqual(cli.parse_since("2026-11-24"), (0, 1795478400000))


if __name__ == "__main__":
    unittest.main()
