import json
import subprocess
import unittest
from unittest.mock import patch

from listings import cli, core, engine
from listings.core import MIN
from listings.executors import PaperExecutor, client_id
from listings.market import Market
from listings.store import Store
from listings.whale import WhalePaperExecutor

from .fakes import T0, TEST_LIMITS, TEST_USD, PublicApi
from .test_engine import upbit_event

ENTRY = T0 + 2 * MIN
TIMEOUT = ENTRY + core.HOLD_MIN * MIN
STOP = 100 + core.STOP_PCT
QTY = str(TEST_USD / 100)
SYMBOL = "XUSDT"


def responses():
    return {
        "exchange_info": {"status": "ok", "filters": {"symbol": SYMBOL, "status": "TRADING",
                          "contractType": "PERPETUAL", "tickSize": "0.01", "marketStepSize": "0.001"}},
        "mark_price": {"status": "ok", "mark": {"symbol": SYMBOL, "markPrice": 101}},
        "set_margin_leverage": {"status": "paper_ok", "broadcast": False,
                                "plan": {"symbol": SYMBOL, "marginType": "ISOLATED", "leverage": 1}},
        "SELL": {"status": "paper_fill", "broadcast": False,
                 "fill": {"symbol": SYMBOL, "side": "SELL", "type": "MARKET", "quantity": QTY,
                          "fillPrice": "100", "reduceOnly": False, "newClientOrderId": client_id("1", "o")}},
        "algo_order": {"status": "paper_algo", "broadcast": False,
                       "algoOrder": {"symbol": SYMBOL, "side": "BUY", "type": "STOP_MARKET", "quantity": QTY,
                                     "triggerPrice": str(STOP), "workingType": "MARK_PRICE", "reduceOnly": True,
                                     "clientAlgoId": client_id("1", "s")}},
        "BUY": {"status": "paper_fill", "broadcast": False,
                "fill": {"symbol": SYMBOL, "side": "BUY", "type": "MARKET", "quantity": QTY,
                         "fillPrice": "95", "reduceOnly": True, "newClientOrderId": client_id("1", "c")}},
        "cancel_algo": {"status": "paper_cancel", "broadcast": False,
                        "cancel": {"symbol": SYMBOL, "clientAlgoId": client_id("1", "s")}},
    }


class WhaleReplay(unittest.TestCase):
    def setUp(self):
        self.store = self.listing()
        self.api = PublicApi(korean_trades=[T0], price=lambda t: (99, 100, 99, 99))
        self.calls = []
        self.replies = responses()
        transport = patch("listings.whale_mcp.subprocess.run", side_effect=self.stdio)
        transport.start()
        self.addCleanup(transport.stop)

    def listing(self):
        store = Store(":memory:")
        self.addCleanup(store.close)
        engine.ingest(store, upbit_event(), T0)
        return store

    def stdio(self, args, *, input, **kwargs):
        self.assertEqual(args, ["fake-whale"])
        request = json.loads(input.splitlines()[-1])
        self.assertEqual(request["params"]["name"], "binance_perp")
        params = request["params"]["arguments"]
        action = params["action"]
        self.assertEqual(params["symbol"], SYMBOL)
        if action not in ("exchange_info", "mark_price"):
            self.assertIn(action, ("set_margin_leverage", "order", "algo_order", "cancel_algo"))
            self.assertEqual(params["mode"], "paper")
        self.calls.append(params)
        key = params["side"] if action == "order" else action
        payload = {"kind": "binance_perp", "action": action, **self.replies[key]}
        result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
        init = {"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-03-26"}}
        reply = {"jsonrpc": "2.0", "id": request["id"], "result": result}
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(init) + "\n" + json.dumps(reply) + "\n")

    def ctx(self, now):
        market = Market(self.api)
        env = {"LISTINGS_WHALE_COMMAND": "fake-whale", "LISTINGS_HARD_MAX_USD_PER_TRADE": str(TEST_USD)}
        executors = cli.build_executors(market, "paper", env, self.store)
        return engine.Ctx(self.store, market, executors, "paper", now, limits=TEST_LIMITS)

    def test_whale_is_opt_in(self):
        default = cli.build_executors(Market(self.api), "paper", {}, self.store)
        self.assertIs(type(default["paper"]), PaperExecutor)
        self.assertIsInstance(self.ctx(ENTRY).executors["paper"], WhalePaperExecutor)

    def open_trade(self):
        engine.tick(self.ctx(ENTRY))
        row = self.store.get("1")
        self.assertEqual((row["state"], row["entry_ms"], row["entry_px"], row["qty"]), ("open", ENTRY, 100, float(QTY)))
        self.assertCountEqual([c["action"] for c in self.calls],
                              ["exchange_info", "mark_price", "set_margin_leverage", "order", "algo_order"])
        order, stop = self.calls[-2:]
        self.assertEqual((order["side"], order["type"], order["notionalUsd"]), ("SELL", "MARKET", TEST_USD))
        self.assertFalse(order.get("reduceOnly", False))
        self.assertEqual((stop["side"], stop["type"], stop["quantity"]), ("BUY", "STOP_MARKET", QTY))
        self.assertEqual(float(stop["triggerPrice"]), STOP)
        self.calls.clear()

    def test_stop_fires_locally_only_on_closed_mark_candle(self):
        self.open_trade()
        self.api.mark_price = lambda t: (100, STOP, 100, 100)
        engine.tick(self.ctx(ENTRY + MIN - 1))
        self.assertEqual(self.store.get("1")["state"], "open")
        engine.tick(self.ctx(ENTRY + MIN))
        row = self.store.get("1")
        self.assertEqual((row["state"], row["exit_reason"], row["exit_px"]), ("stopped", "stop", STOP))
        self.assertAlmostEqual(row["gross_pct"], -core.STOP_PCT)
        self.assertEqual(self.calls, [])

    def check_close(self, reason):
        row = self.store.get("1")
        self.assertEqual((row["state"], row["exit_reason"], row["exit_px"]), ("closed", reason, 95))
        self.assertAlmostEqual(row["net_pct"], 5 - core.COST_PCT)
        order, cancel = self.calls
        self.assertEqual((order["action"], order["side"], order["quantity"]), ("order", "BUY", QTY))
        self.assertIs(order["reduceOnly"], True)
        self.assertEqual((cancel["action"], cancel["clientAlgoId"]), ("cancel_algo", client_id("1", "s")))
        self.assertFalse(any("signature=" in url for url in self.api.calls))

    def test_timeout_closes_once_after_last_candle(self):
        self.open_trade()
        engine.tick(self.ctx(TIMEOUT))
        self.assertEqual(self.calls, [])
        engine.tick(self.ctx(TIMEOUT + MIN))
        engine.tick(self.ctx(TIMEOUT + MIN))
        self.check_close("time")
        self.assertEqual(self.store.get("1")["exit_ms"], TIMEOUT)

    def test_flatten(self):
        self.open_trade()
        engine.flatten_all(self.ctx(ENTRY + MIN))
        self.check_close("flatten")

    def test_restart_between_fire_and_open_recovers_local_fill(self):
        with patch.object(engine.Engine, "opened", side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                engine.tick(self.ctx(ENTRY))
        self.calls.clear()
        engine.tick(self.ctx(ENTRY + MIN))
        row = self.store.get("1")
        self.assertEqual((row["state"], row["entry_px"], row["qty"]), ("open", 100, float(QTY)))
        self.assertEqual(self.calls, [])

    def test_restart_without_confirmed_fill_skips_entry(self):
        with patch.object(WhalePaperExecutor, "fire", side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                engine.tick(self.ctx(ENTRY))
        self.calls.clear()
        engine.tick(self.ctx(ENTRY + MIN))
        row = self.store.get("1")
        self.assertEqual(row["state"], "skipped")
        self.assertIsNone(row["entry_px"])
        self.assertEqual(self.calls, [])

    def test_incomplete_close_keeps_trade_open(self):
        self.open_trade()
        self.replies["BUY"]["fill"]["quantity"] = "0"
        engine.tick(self.ctx(TIMEOUT + MIN))
        row = self.store.get("1")
        self.assertEqual(row["state"], "open")
        self.assertIsNone(row["exit_px"])
        self.assertEqual([call["action"] for call in self.calls], ["order"])

    def test_unusable_reply_never_books_a_fill(self):
        for action, change in [("set_margin_leverage", {"status": "skipped"}), ("SELL", {"status": "skipped"}),
                               ("SELL", {"broadcast": True}), ("SELL", {"fill": {}}),
                               ("algo_order", {"status": "skipped"})]:
            with self.subTest(action=action, change=change):
                self.store = self.listing()
                self.replies = responses()
                self.replies[action].update(change)
                engine.tick(self.ctx(ENTRY))
                row = self.store.get("1")
                self.assertEqual(row["state"], "skipped")
                self.assertIsNone(row["entry_px"])
                self.assertIsNone(row["qty"])
