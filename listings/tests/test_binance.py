"""BinanceFuturesExecutor against the mock futures API."""

import hmac
import json
import random
import unittest
from decimal import Decimal
from unittest.mock import patch

from listings import executors as ex
from listings.core import HOLD_MIN, MIN
from listings.executors import (BinanceError, BinanceFuturesExecutor, LiveRefused, SkipEntry, StopFailed, client_id,
                                live_config)
from listings.latency import Recorder
from listings.mock_fapi import SYM, MockWhale, env_for
from listings.whale_mcp import LiveWhaleMCP
from listings.mock_fapi import FakeAccount as Exchange

from .fakes import T0, Transport

ENV = env_for("http://127.0.0.1:0")
del ENV["BINANCE_FUTURES_BASE_URL"]
TRADE = {"id": "174", "symbol": "BTW", "entry_ms": T0, "entry_px": 0.12345, "qty": 162.0}


def executor(exchange, env=ENV, **kw):
    t = Transport(exchange)
    sleeps = []
    e = BinanceFuturesExecutor(env, transport=t, sleep=sleeps.append, clock_ms=lambda: 1591702613943,
                               rng=random.Random(7), **kw)
    return e, t, sleeps


def open_short(e, trade=TRADE):
    """The daemon's sequence for one entry: arm, prepare, fire."""
    e.arm(trade)
    rec = Recorder()
    return e.fire(trade, e.prepare(trade), T0, rec), rec


class VenueContract(unittest.TestCase):
    @patch("listings.whale_mcp.subprocess.run")
    def test_local_mcp_uses_live_mode_with_an_isolated_environment(self, run):
        e = LiveWhaleMCP("mock-whale", ex.TESTNET_URL)
        payload = MockWhale(transport=Transport(Exchange())).call("position_mode")
        result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
        init = {"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-03-26"}}
        reply = {"jsonrpc": "2.0", "id": 2, "result": result}
        run.return_value.stdout = json.dumps(init) + "\n" + json.dumps(reply)
        self.assertEqual(e.call("position_mode"), payload)
        run.assert_called_once()
        self.assertEqual(run.call_args.args[0], ["mock-whale"])
        self.assertEqual(set(run.call_args.kwargs["env"]), {"HOME", "PATH", "BINANCE_FUTURES_API_URL"})
        self.assertEqual(run.call_args.kwargs["env"]["BINANCE_FUTURES_API_URL"], ex.TESTNET_URL)
        request = json.loads(run.call_args.kwargs["input"].splitlines()[-1])
        self.assertEqual(request["params"], {"name": "binance_perp", "arguments": {
            "action": "position_mode", "mode": "live"}})

    def test_entry_and_protection_match_direct_inputs(self):
        e, t, _ = executor(Exchange())
        open_short(e)
        entry, stop = [r["params"] for r in t.requests[-2:]]
        self.assertEqual((entry["symbol"], entry["side"], entry["type"], entry["quantity"],
                          entry["newClientOrderId"], entry["reduceOnly"]),
                         (SYM, "SELL", "MARKET", "162", client_id("174", "o"), "false"))
        self.assertEqual((stop["symbol"], stop["side"], stop["type"], stop["quantity"],
                          stop["clientAlgoId"], stop["reduceOnly"], stop["triggerPrice"]),
                         (SYM, "BUY", "STOP_MARKET", "162", client_id("174", "s"), "true", "0.1481"))

    def test_unattended_entry_stop_and_flatten_sign_only_private_requests(self):
        e, t, _ = executor(Exchange(), dict(ENV, BINANCE_FUTURES_BASE_URL="https://venue.invalid"))
        open_short(e)
        e.close(TRADE, T0, "flatten")
        self.assertEqual(t.paths().count("POST /fapi/v1/order"), 2)
        self.assertIn("POST /fapi/v1/algoOrder", t.paths())
        self.assertIn("DELETE /fapi/v1/algoOrder", t.paths())
        for request in t.requests:
            if request["path"] in ("/fapi/v1/exchangeInfo", "/fapi/v1/premiumIndex", "/fapi/v1/time"):
                self.assertNotIn("X-MBX-APIKEY", request["headers"])
                self.assertTrue({"timestamp", "signature", "recvWindow"}.isdisjoint(request["params"]))
                continue
            self.assertEqual(request["headers"]["X-MBX-APIKEY"], ENV["BINANCE_FUTURES_API_KEY"])
            query, mac = request["query"].split("&signature=")
            self.assertIn("timestamp", request["params"])
            self.assertEqual(mac, hmac.digest(ENV["BINANCE_FUTURES_API_SECRET"].encode(), query.encode(), "sha256").hex())


class Gate(unittest.TestCase):
    def test_testnet_is_the_default(self):
        self.assertEqual(live_config(ENV).base_url, "https://testnet.binancefuture.com")

    def test_mainnet_needs_listings_live(self):
        main = dict(ENV, BINANCE_FUTURES_BASE_URL="https://fapi.binance.com")
        del main["LISTINGS_LIVE"]
        with self.assertRaises(LiveRefused):
            BinanceFuturesExecutor(main)
        with self.assertRaises(LiveRefused):
            BinanceFuturesExecutor({**main, "LISTINGS_LIVE": "1"})
        self.assertEqual(live_config({**main, "LISTINGS_LIVE": "true"}).base_url, "https://fapi.binance.com")

    def test_plain_http_is_for_loopback_only(self):
        with self.assertRaises(LiveRefused):
            BinanceFuturesExecutor(dict(ENV, BINANCE_FUTURES_BASE_URL="http://127.0.0.1@venue.invalid"))

    def test_live_requires_opt_in_and_credentials(self):
        for key in ("LISTINGS_LIVE", "BINANCE_FUTURES_API_KEY", "BINANCE_FUTURES_API_SECRET"):
            for value in (None, "", " "):
                env = dict(ENV, LISTINGS_WHALE_LIVE_COMMAND="unused")
                if value is None:
                    del env[key]
                else:
                    env[key] = value
                with self.subTest(key=key, value=value), self.assertRaises(LiveRefused):
                    BinanceFuturesExecutor(env)

    def test_every_live_limit_is_required_positive_and_finite(self):
        for key in ENV:
            if not key.startswith("LISTINGS_") or key == "LISTINGS_LIVE":
                continue
            for value in (None, "", " ", "bad", "0", "-1", "inf", "-inf", "NaN"):
                env = dict(ENV)
                if value is None:
                    del env[key]
                else:
                    env[key] = value
                with self.subTest(key=key, value=value), self.assertRaises(LiveRefused):
                    BinanceFuturesExecutor(env)

    def test_account_max_open(self):
        other = dict(symbol="AUSDT", positionAmt="-1", notional="-1")
        e, t, _ = executor(Exchange(positions=[other]), dict(ENV, LISTINGS_MAX_OPEN="1"))
        with self.assertRaisesRegex(SkipEntry, "max_open"):
            e.prepare(TRADE)
        self.assertNotIn("POST /fapi/v1/order", t.paths())

    def test_caps_default_to_the_env_ceilings_and_cannot_be_raised(self):
        cfg = live_config({k: v for k, v in ENV.items() if not k.startswith("LISTINGS_MAX_") and k != "LISTINGS_LIVE"})
        self.assertEqual((cfg.max_usd_per_trade, cfg.max_usd_total), (20.0, 50.0))
        self.assertEqual(live_config({**ENV, "LISTINGS_MAX_USD_PER_TRADE": "10"}).max_usd_per_trade, 10.0)
        for k, v in (("LISTINGS_MAX_USD_PER_TRADE", "21"), ("LISTINGS_MAX_USD_TOTAL", "51"), ("LISTINGS_MAX_USD_PER_TRADE", "0")):
            with self.assertRaises(LiveRefused):
                live_config({**ENV, k: v})


class OpenShort(unittest.TestCase):
    def test_presets_at_arm_then_entry_and_stop_back_to_back(self):
        e, t, _ = executor(Exchange())
        e.arm(TRADE)
        self.assertEqual(t.paths(), ["GET /fapi/v1/positionSide/dual", "POST /fapi/v1/leverage",
                                     "POST /fapi/v1/marginType", "GET /fapi/v1/exchangeInfo"])
        by = {r["method"] + " " + r["path"]: r["params"] for r in t.requests}
        self.assertEqual(by["POST /fapi/v1/leverage"]["leverage"], "1")
        self.assertEqual(by["POST /fapi/v1/marginType"]["marginType"], "ISOLATED")
        prep = e.prepare(TRADE)
        t.requests.clear()
        fill = e.fire(TRADE, prep, T0, Recorder())
        self.assertEqual(t.paths(), ["POST /fapi/v1/order", "POST /fapi/v1/algoOrder"])
        order, stop = (r["params"] for r in t.requests)
        self.assertEqual((order["side"], order["type"], order["quantity"], order["newClientOrderId"]),
                         ("SELL", "MARKET", "162", client_id("174", "o")))  # floor(20 / 0.1234) = 162
        self.assertEqual((stop["algoType"], stop["type"], stop["side"], stop["reduceOnly"], stop["workingType"]),
                         ("CONDITIONAL", "STOP_MARKET", "BUY", "true", "MARK_PRICE"))
        # +20% of the ack's avgPrice 0.12345, floored to the 0.0001 tick
        self.assertEqual((stop["triggerPrice"], stop["quantity"], stop["clientAlgoId"]), ("0.1481", "162", client_id("174", "s")))
        self.assertEqual((fill.px, fill.qty, fill.ms), (0.12345, 162.0, T0 + 2000))

    def test_fire_records_every_stage_in_order(self):
        e, _, _ = executor(Exchange())
        _, rec = open_short(e)
        self.assertEqual([s[0] for s in rec.stamps], ["order_sent", "ack", "fill", "stop_sent", "stop_ack"])

    def test_unfilled_ack_requires_a_confirmed_fill_before_protection(self):
        e, t, _ = executor(Exchange(ack_status="NEW"))
        fill, rec = open_short(e)
        stop = next(r["params"] for r in t.requests if r["path"] == "/fapi/v1/algoOrder")
        self.assertEqual(stop["triggerPrice"], "0.1481")
        self.assertEqual(t.paths()[-2:], ["GET /fapi/v1/order", "POST /fapi/v1/algoOrder"])
        self.assertEqual(fill.px, 0.12345)
        self.assertEqual([s[0] for s in rec.stamps], ["order_sent", "ack", "fill", "stop_sent", "stop_ack"])

    def test_stop_failure_closes_the_position_reduce_only(self):
        x = Exchange()
        x.fail_next["POST /fapi/v1/algoOrder"] = [(400, {"code": -2021, "msg": "Order would immediately trigger."})]
        e, t, _ = executor(x)
        e.arm(TRADE)
        prep = e.prepare(TRADE)
        t.requests.clear()
        with self.assertRaises(StopFailed) as cm:
            e.fire(TRADE, prep, T0, Recorder())
        paths = t.paths()
        self.assertEqual(paths[:2], ["POST /fapi/v1/order", "POST /fapi/v1/algoOrder"])
        close = [r["params"] for r in t.requests if r["method"] == "POST" and r["path"] == "/fapi/v1/order"][1]
        self.assertEqual((close["side"], close["type"], close["reduceOnly"], close["quantity"], close["newClientOrderId"]),
                         ("BUY", "MARKET", "true", "162", client_id("174", "c")))
        self.assertEqual(x._amt(), "0")
        self.assertEqual((cm.exception.fill.px, cm.exception.exit.reason), (0.12345, "stop_failed"))

    def test_unknown_stop_is_confirmed_by_client_id_before_flattening(self):
        x = Exchange()

        def lost_stop_ack(request):
            reply = x(request)
            if request["method"] == "POST" and request["path"] == "/fapi/v1/algoOrder":
                return 503, {}
            return reply

        e, t, _ = executor(lost_stop_ack)
        fill, _ = open_short(e)
        self.assertEqual(fill.qty, 162.0)
        self.assertIn("GET /fapi/v1/openAlgoOrders", t.paths())
        self.assertEqual(t.paths().count("POST /fapi/v1/algoOrder"), 1)
        self.assertEqual(t.paths().count("POST /fapi/v1/order"), 1)
        self.assertEqual(x.algo[0]["clientAlgoId"], client_id("174", "s"))

    def test_rejected_stop_after_partial_fill_flattens_only_executed_quantity(self):
        x = Exchange(ack_status="PARTIALLY_FILLED")
        x.fail_next["POST /fapi/v1/algoOrder"] = [(400, {"code": -2021})]
        e, t, _ = executor(x)
        with self.assertRaises(StopFailed) as failed:
            open_short(e)
        self.assertEqual(failed.exception.fill.qty, 81.0)
        orders = [r["params"] for r in t.requests if r["method"] == "POST" and r["path"] == "/fapi/v1/order"]
        self.assertEqual(len(orders), 2)
        self.assertEqual((orders[1]["side"], orders[1]["reduceOnly"], orders[1]["quantity"]), ("BUY", "true", "81"))
        self.assertEqual(x._amt(), "0")

    def test_malformed_stop_ack_flattens_the_position(self):
        x = Exchange()

        def malformed(request):
            response = x(request)
            if request["method"] == "POST" and request["path"] == "/fapi/v1/algoOrder":
                return 200, dict(response[1], quantity="invalid")
            return response

        e, _, _ = executor(malformed)
        with self.assertRaises(StopFailed):
            open_short(e)
        self.assertEqual(x._amt(), "0")
        self.assertEqual(x.algo, [])

    def test_recovery_flattens_when_replacement_stop_is_rejected(self):
        x = Exchange()
        fill, _ = open_short(executor(x)[0])
        x.algo.clear()
        x.fail_next["POST /fapi/v1/algoOrder"] = [(400, {"code": -2021})]
        restarted, _, _ = executor(x)
        with self.assertRaises(StopFailed) as failed:
            restarted.recover(TRADE, T0)
        self.assertEqual(failed.exception.fill, fill)
        self.assertEqual(x._amt(), "0")
        self.assertTrue(x.orders[client_id("174", "c")]["reduceOnly"])

    def test_client_ids_are_deterministic_and_valid(self):
        self.assertEqual(client_id("174", "o"), client_id("174", "o"))
        self.assertNotEqual(client_id("174", "o"), client_id("175", "o"))
        self.assertRegex(client_id("weird id/ü", "s"), r"^[\.A-Z\:/a-z0-9_-]{1,36}$")

    def test_recover_adopts_a_sent_entry_without_submitting_again(self):
        x = Exchange()
        e, t, _ = executor(x)
        fill, _ = open_short(e)
        t.requests.clear()
        self.assertEqual(e.recover(TRADE, T0), fill)
        self.assertNotIn("POST /fapi/v1/order", t.paths())
        self.assertNotIn("POST /fapi/v1/algoOrder", t.paths())

    def test_missing_order_leaves_recovery_unresolved(self):
        e, t, _ = executor(Exchange())
        with self.assertRaises(BinanceError):
            e.recover(TRADE, T0)
        self.assertEqual(t.paths(), ["GET /fapi/v1/order"])

    def test_ambiguous_failure_queries_by_client_id_without_retrying(self):
        x = Exchange(lose_order_response=True)  # the order reaches the book, the response is a 503
        e, t, sleeps = executor(x)
        fill, _ = open_short(e)
        self.assertEqual(t.paths().count("POST /fapi/v1/order"), 1)
        self.assertEqual(t.paths()[-3:], ["POST /fapi/v1/order", "GET /fapi/v1/order", "POST /fapi/v1/algoOrder"])
        self.assertEqual((fill.qty, sleeps), (162.0, []))

    def test_unknown_entry_with_missing_lookup_never_resubmits(self):
        x = Exchange()
        x.fail_next["POST /fapi/v1/order"] = [(503, {})]
        e, t, _ = executor(x)
        with self.assertRaises(BinanceError):
            open_short(e)
        with self.assertRaises(BinanceError):
            e.recover(TRADE, T0)
        self.assertEqual(t.paths().count("POST /fapi/v1/order"), 1)
        self.assertNotIn("POST /fapi/v1/algoOrder", t.paths())
        lookups = [r["params"]["origClientOrderId"] for r in t.requests if r["method"] == "GET"
                   and r["path"] == "/fapi/v1/order"]
        self.assertEqual(lookups, [client_id("174", "o")] * 2)

    def test_partial_fill_cancels_remainder_and_protects_executed_quantity(self):
        x = Exchange(ack_status="PARTIALLY_FILLED")
        e, t, _ = executor(x)
        fill, _ = open_short(e)
        self.assertEqual((fill.qty, fill.px), (81.0, 0.12345))
        self.assertEqual(t.paths().count("DELETE /fapi/v1/order"), 1)
        self.assertEqual(x.orders[client_id("174", "o")]["status"], "CANCELED")
        self.assertEqual((x.algo[0]["quantity"], x.algo[0]["triggerPrice"]), ("81", "0.1481"))
        restarted, after, _ = executor(x)
        self.assertEqual(restarted.recover(TRADE, T0), fill)
        self.assertFalse(any(path.startswith("POST ") for path in after.paths()))

    def test_lost_cancel_ack_reconciles_the_partial_fill(self):
        x = Exchange(ack_status="PARTIALLY_FILLED")

        def lost_cancel(request):
            response = x(request)
            if request["method"] == "DELETE" and request["path"] == "/fapi/v1/order":
                return 503, {}
            return response

        e, t, _ = executor(lost_cancel)
        fill, _ = open_short(e)
        self.assertEqual(fill.qty, 81.0)
        self.assertEqual(t.paths().count("DELETE /fapi/v1/order"), 1)
        self.assertEqual(x.algo[0]["quantity"], "81")

    def test_existing_position_on_symbol_is_refused(self):
        e, t, _ = executor(Exchange(positions=[{"symbol": SYM, "positionAmt": "-5", "notional": "-0.6"}]))
        with self.assertRaisesRegex(SkipEntry, "existing_position"):
            e.prepare(TRADE)
        self.assertNotIn("POST /fapi/v1/order", t.paths())

    def test_hedge_mode_is_refused(self):
        e, t, _ = executor(Exchange(dual=True))
        with self.assertRaises(LiveRefused):
            e.arm(TRADE)
        self.assertNotIn("POST /fapi/v1/order", t.paths())

    def test_total_open_notional_cap(self):
        e, t, _ = executor(Exchange(positions=[{"symbol": "AUSDT", "positionAmt": "-1", "notional": "-35"}]))
        with self.assertRaisesRegex(SkipEntry, "total_cap"):
            e.prepare(TRADE)
        self.assertNotIn("POST /fapi/v1/order", t.paths())

    def test_lower_per_trade_cap_sizes_down(self):
        e, t, _ = executor(Exchange(), env={**ENV, "LISTINGS_MAX_USD_PER_TRADE": "10"})
        open_short(e)
        order = next(r["params"] for r in t.requests if r["method"] == "POST" and r["path"] == "/fapi/v1/order")
        self.assertEqual(order["quantity"], "81")  # floor(10 / 0.1234)

    def test_order_below_min_notional_is_rejected(self):
        e, t, _ = executor(Exchange(mark="30"))  # 20/30 rounds down to 0 at step 1
        with self.assertRaisesRegex(SkipEntry, "order_too_small"):
            e.prepare(TRADE)
        self.assertNotIn("POST /fapi/v1/order", t.paths())


class Rounding(unittest.TestCase):
    F = executor(Exchange())[0].filters(SYM)

    def test_quantity_floors_to_step_and_respects_market_max(self):
        f = ex.Filters(Decimal("0.001"), Decimal("0.001"), Decimal("0.5"), Decimal("0.1"), Decimal("5"))
        self.assertEqual(ex.order_qty(20, 61.37, f), Decimal("0.325"))
        self.assertEqual(ex.order_qty(20, 10, f), Decimal("0.5"))
        with self.assertRaises(SkipEntry):
            ex.order_qty(4, 61.37, f)  # 0.065 * 61.37 = 3.99 < MIN_NOTIONAL 5

    def test_market_lot_size_wins_over_lot_size(self):
        self.assertEqual(self.F.max_qty, Decimal("500000"))

    def test_stop_price_rounds_down_to_tick(self):
        self.assertEqual(ex.stop_price(0.12345, self.F.tick), Decimal("0.1481"))
        self.assertEqual(ex.fmt(ex.stop_price(0.12345, self.F.tick)), "0.1481")


class RateLimits(unittest.TestCase):
    def test_429_respects_retry_after_then_succeeds(self):
        x = Exchange()
        x.fail_next["GET /fapi/v1/positionSide/dual"] = [(429, {"code": -1003, "msg": "Too many requests"}, {"Retry-After": "7"})]
        e, t, sleeps = executor(x)
        e.require_one_way()
        self.assertEqual(t.paths().count("GET /fapi/v1/positionSide/dual"), 2)
        self.assertEqual(len(sleeps), 1)
        self.assertGreaterEqual(sleeps[0], 7)

    def test_backoff_is_exponential_with_jitter_and_bounded(self):
        x = Exchange()
        x.fail_next["GET /fapi/v1/positionSide/dual"] = [(429, {"code": -1003, "msg": "slow down"}, {})] * 10
        e, t, sleeps = executor(x, retries=4)
        with self.assertRaises(BinanceError) as cm:
            e.require_one_way()
        self.assertEqual(cm.exception.status, 429)
        self.assertEqual(t.paths().count("GET /fapi/v1/positionSide/dual"), 5)
        self.assertEqual(len(sleeps), 4)
        for i, s in enumerate(sleeps):
            self.assertTrue(2 ** i * 0.5 <= s <= 2 ** i, (i, s))

    def test_418_with_long_ban_raises_without_sleeping(self):
        x = Exchange()
        x.fail_next["GET /fapi/v1/positionSide/dual"] = [(418, {"code": -1003, "msg": "banned"}, {"Retry-After": "3600"})]
        e, _, sleeps = executor(x)
        with self.assertRaises(BinanceError):
            e.require_one_way()
        self.assertEqual(sleeps, [])

    def test_errors_never_include_secret_or_signature(self):
        x = Exchange()
        x.fail_next["GET /fapi/v1/positionSide/dual"] = [(401, {"code": -2015, "msg": "Invalid API-key"}, {})]
        e, t, _ = executor(x)
        with self.assertRaises(BinanceError) as cm:
            e.require_one_way()
        self.assertNotIn(t.requests[-1]["params"]["signature"], str(cm.exception))
        self.assertNotIn(ENV["BINANCE_FUTURES_API_SECRET"], str(cm.exception))
        self.assertNotIn(ENV["BINANCE_FUTURES_API_KEY"], str(cm.exception))
        self.assertNotIn("Invalid API-key", str(cm.exception))


class Exits(unittest.TestCase):
    def opened(self):
        x = Exchange()
        e, t, _ = executor(x)
        open_short(e)
        t.requests.clear()
        return x, e, t

    def test_time_exit_closes_reduce_only_then_cancels_stop(self):
        x, e, t = self.opened()
        out = e.poll_exit(TRADE, T0 + HOLD_MIN * MIN)
        self.assertEqual(t.paths(), ["GET /fapi/v3/positionRisk", "POST /fapi/v1/order", "GET /fapi/v3/positionRisk",
                                     "GET /fapi/v1/openAlgoOrders", "DELETE /fapi/v1/algoOrder"])
        close = next(r["params"] for r in t.requests if r["method"] == "POST")
        self.assertEqual((close["side"], close["type"], close["reduceOnly"], close["quantity"], close["newClientOrderId"]),
                         ("BUY", "MARKET", "true", "162", client_id("174", "c")))
        self.assertEqual(out.reason, "time")
        self.assertEqual(x.algo, [])

    def test_partial_close_keeps_protection_until_flat(self):
        x, e, t = self.opened()
        x.fail_next["POST /fapi/v1/order"] = [(200, dict(clientOrderId=client_id("174", "c"), symbol=SYM,
                                                        side="BUY", reduceOnly=True, status="PARTIALLY_FILLED",
                                                        executedQty="81", avgPrice="0.12345", updateTime=T0))]
        x.fail_next["GET /fapi/v3/positionRisk"] = [
            (200, x.positions), (200, [{"symbol": SYM, "positionAmt": "-81"}])]
        with self.assertRaises(BinanceError):
            e.close(TRADE, T0, "manual")
        self.assertEqual(t.paths().count("POST /fapi/v1/order"), 1)
        self.assertNotIn("DELETE /fapi/v1/algoOrder", t.paths())
        self.assertEqual(x.algo[0]["clientAlgoId"], client_id("174", "s"))

    def test_open_position_keeps_its_stop(self):
        x, e, t = self.opened()
        self.assertIsNone(e.poll_exit(TRADE, T0 + 60 * MIN))
        self.assertNotIn("POST /fapi/v1/algoOrder", t.paths())
        x.algo.clear()  # someone cancelled the stop: the next poll puts it back
        e.poll_exit(TRADE, T0 + 61 * MIN)
        self.assertIn("POST /fapi/v1/algoOrder", t.paths())

    def test_flat_position_reads_the_stop_fill(self):
        x, e, _ = self.opened()
        x.positions = [{"symbol": SYM, "positionAmt": "0", "notional": "0"}]
        x.algo.clear()
        out = e.poll_exit(TRADE, T0 + 60 * MIN)
        self.assertEqual((out.reason, out.px, out.ms), ("stop", 0.1490, T0 + 3 * MIN))


if __name__ == "__main__":
    unittest.main()
