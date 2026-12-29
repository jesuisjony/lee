"""A tiny Binance USDT-M futures account for tests and `bench`: FakeAccount answers the endpoints the
executor uses, and MockFapi serves it over loopback HTTP/1.1 keep-alive with a configurable delay.
No real exchange is ever contacted."""

from __future__ import annotations

import json
import re
import secrets
import threading
import time
import urllib.parse
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import net
from .executors import BinanceError

SYM = "BTWUSDT"
FILL_MS = 1_800_000_002_000
EXCHANGE_INFO = {"symbols": [{"symbol": SYM, "status": "TRADING", "contractType": "PERPETUAL", "filters": [
    {"filterType": "PRICE_FILTER", "tickSize": "0.0001", "minPrice": "0.0001", "maxPrice": "1000"},
    {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1", "maxQty": "10000000"},
    {"filterType": "MARKET_LOT_SIZE", "stepSize": "1", "minQty": "1", "maxQty": "500000"},
    {"filterType": "MIN_NOTIONAL", "notional": "5"}]}]}
UNKNOWN_ORDER = (400, {"code": -2013, "msg": "Order does not exist."})


class FakeAccount:
    """One-symbol account. Call it with {"method", "path", "params"}; it returns (status, body[, headers])."""

    def __init__(self, positions=None, mark="0.1234", dual=False, lose_order_response=False, ack_status="FILLED",
                 symbol=SYM):
        self.lose_order_response = lose_order_response
        self.ack_status = ack_status
        self.symbol = symbol
        self.positions = positions if positions is not None else []
        self.orders: dict[str, dict] = {}
        self.algo: list[dict] = []
        self.mark, self.dual = mark, dual
        self.fail_next: dict[str, list] = {}  # "METHOD /path" -> list of (status, body, headers)
        self.lock = threading.Lock()

    def __call__(self, req):
        with self.lock:
            return self._answer(req)

    def _answer(self, req):
        key = f"{req['method']} {req['path']}"
        if self.fail_next.get(key):
            return self.fail_next[key].pop(0)
        p = req["params"]
        if key == "GET /fapi/v1/time":
            return 200, {"serverTime": int(time.time() * 1000)}
        if key == "GET /fapi/v1/order":
            o = self.orders.get(p["origClientOrderId"])
            if not o:
                return UNKNOWN_ORDER
            return 200, {"clientOrderId": p["origClientOrderId"], "symbol": self.symbol, "side": "SELL",
                         "type": "MARKET", "reduceOnly": False, "orderId": 1, **o}
        if key == "GET /fapi/v1/openOrders":
            return 200, [o for o in self.orders.values() if o["status"] in ("NEW", "PARTIALLY_FILLED")]
        if key == "DELETE /fapi/v1/order":
            order = self.orders[p["origClientOrderId"]]
            order["status"] = "CANCELED"
            return 200, order
        if key == "GET /fapi/v1/positionSide/dual":
            return 200, {"dualSidePosition": self.dual}
        if key == "GET /fapi/v3/positionRisk":
            return 200, self.positions
        if key == "POST /fapi/v1/leverage":
            return 200, {"leverage": int(p["leverage"]), "symbol": p["symbol"]}
        if key == "POST /fapi/v1/marginType":
            return 400, {"code": -4046, "msg": "No need to change margin type."}
        if key == "GET /fapi/v1/premiumIndex":
            return 200, {"markPrice": self.mark}
        if key == "GET /fapi/v1/exchangeInfo":
            return 200, EXCHANGE_INFO
        if key == "POST /fapi/v1/order":
            partial = self.ack_status == "PARTIALLY_FILLED" and p["side"] == "SELL"
            qty = str(Decimal(p["quantity"]) // 2) if partial else p["quantity"]
            filled = {"clientOrderId": p["newClientOrderId"], "status": "PARTIALLY_FILLED" if partial else "FILLED",
                      "symbol": p["symbol"], "side": p["side"], "type": p["type"], "origQty": p["quantity"],
                      "orderId": len(self.orders) + 1, "reduceOnly": p.get("reduceOnly") == "true", "avgPrice": "0.12345",
                      "executedQty": qty, "updateTime": FILL_MS}
            self.orders[p["newClientOrderId"]] = filled
            amt = Decimal(qty) * (-1 if p["side"] == "SELL" else 1)
            self.positions = [{"symbol": self.symbol, "positionAmt": str(Decimal(self._amt()) + amt), "notional": "-24.9"}]
            if self.lose_order_response:
                self.lose_order_response = False
                return 503, {"code": -1001, "msg": "Internal error; unable to process your request."}
            if self.ack_status == "NEW":
                return 200, {**filled, "status": self.ack_status, "avgPrice": "0", "executedQty": "0"}
            return 200, filled
        if key == "GET /fapi/v1/openAlgoOrders":
            return 200, list(self.algo)
        if key == "POST /fapi/v1/algoOrder":
            self.algo.append({"clientAlgoId": p["clientAlgoId"], "algoStatus": "NEW", "triggerPrice": p["triggerPrice"],
                              "algoId": len(self.algo) + 1, "symbol": p["symbol"], "side": p["side"],
                              "orderType": p["type"], "workingType": p["workingType"],
                              "reduceOnly": p["reduceOnly"] == "true", "quantity": p["quantity"]})
            return 200, self.algo[-1]
        if key == "DELETE /fapi/v1/algoOrder":
            self.algo = [a for a in self.algo if a["clientAlgoId"] != p["clientAlgoId"]]
            return 200, {"clientAlgoId": p["clientAlgoId"], "code": "200"}
        if key == "GET /fapi/v1/userTrades":
            return 200, [{"side": "SELL", "price": "0.12345", "qty": "202", "time": FILL_MS - 2000},
                         {"side": "BUY", "price": "0.1490", "qty": "202", "time": FILL_MS + 178_000}]
        raise AssertionError(key)

    def _amt(self):
        return next((p["positionAmt"] for p in self.positions if p["symbol"] == self.symbol), "0")


class MockFapi:
    """Serve an account on 127.0.0.1 (ephemeral port) with delay_ms of simulated latency per request.
    Records every request as {"method", "path", "params", "query", "headers", "mono_ns"}."""

    def __init__(self, account=None, delay_ms: float = 0.0):
        self.account = account or FakeAccount()
        self.delay_s = delay_ms / 1000
        self.requests: list[dict] = []
        self.connections = 0
        mock = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True  # else headers and body wait on the client's delayed ACK

            def setup(self):
                super().setup()
                mock.connections += 1

            def _serve(self):
                u = urllib.parse.urlsplit(self.path)
                req = {"method": self.command, "path": u.path, "query": u.query, "headers": dict(self.headers),
                       "params": dict(urllib.parse.parse_qsl(u.query, keep_blank_values=True)),
                       "mono_ns": time.monotonic_ns()}
                mock.requests.append(req)
                if mock.delay_s:
                    time.sleep(mock.delay_s)
                out = mock.account(req)
                body = json.dumps(out[1]).encode()
                self.send_response(out[0])
                for k, v in (out[2] if len(out) > 2 else {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_DELETE = _serve

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> "MockFapi":
        self.thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()

    def paths(self) -> list[str]:
        return [f"{r['method']} {r['path']}" for r in self.requests]


def env_for(url: str) -> dict:
    if not re.fullmatch(r"http://127[.]0[.]0[.]1:[0-9]+", url):
        raise ValueError("mock env is for a loopback MockFapi only")
    caps = {"LISTINGS_HARD_MAX_USD_PER_TRADE": "20", "LISTINGS_HARD_MAX_USD_TOTAL": "50"}
    return dict(caps, BINANCE_FUTURES_BASE_URL=url, BINANCE_FUTURES_API_KEY=secrets.token_hex(),
                BINANCE_FUTURES_API_SECRET=secrets.token_hex(), LISTINGS_LIVE="true",
                LISTINGS_MAX_USD_PER_TRADE=caps["LISTINGS_HARD_MAX_USD_PER_TRADE"],
                LISTINGS_MAX_USD_TOTAL=caps["LISTINGS_HARD_MAX_USD_TOTAL"],
                LISTINGS_MAX_OPEN="2", LISTINGS_PAUSE_LOSS_STREAK="1", LISTINGS_PAUSE_DRAWDOWN_PTS="1",
                LISTINGS_PAUSE_DAILY_LOSS_USD="1", LISTINGS_PAUSE_WEEKLY_LOSS_USD="1")


class MockWhale:
    def __init__(self, transport=net.transport, url="http://127.0.0.1:0"):
        env_for(url)
        self.transport = transport
        self.url = url
        self.calls = []

    def _request(self, method, path, params):
        query = urllib.parse.urlencode({k: str(v).lower() if isinstance(v, bool) else v for k, v in params.items()})
        status, headers, body = self.transport(method, f"{self.url}/fapi/{path}?{query}", {})
        data = json.loads(body)
        if status >= 400:
            retry = headers.get("Retry-After")
            raise BinanceError(path, status, data.get("code"), "mock error", float(retry) if retry else None)
        return data

    def call(self, action, **params):
        self.calls.append(dict(action=action, **params))
        result = dict(kind="binance_perp", action=action, status="ok")
        if action == "position_mode":
            mode = self._request("GET", "v1/positionSide/dual", params)
            return dict(result, oneWay=not mode.get("dualSidePosition", False), **mode)
        if action == "exchange_info":
            info = self._request("GET", "v1/exchangeInfo", params)
            symbol = next(s for s in info["symbols"] if s["symbol"] == params["symbol"])
            filters = {f["filterType"]: f for f in symbol["filters"]}
            regular = filters["LOT_SIZE"]
            lot = filters["MARKET_LOT_SIZE"]
            return dict(result, filters=dict(symbol=symbol["symbol"], status="TRADING", contractType="PERPETUAL",
                                             stepSize=regular["stepSize"], minQty=regular["minQty"], maxQty=regular["maxQty"],
                                             tickSize=filters["PRICE_FILTER"]["tickSize"], marketStepSize=lot["stepSize"],
                                             marketMinQty=lot["minQty"], marketMaxQty=lot["maxQty"],
                                             minNotional=float(filters["MIN_NOTIONAL"]["notional"])))
        if action == "mark_price":
            mark = self._request("GET", "v1/premiumIndex", params)
            return dict(result, mark=dict(symbol=params["symbol"], markPrice=float(mark["markPrice"])))
        if action == "set_margin_leverage":
            leverage = self._request("POST", "v1/leverage", params)
            margin = dict(symbol=params["symbol"], marginType="ISOLATED")
            try:
                self._request("POST", "v1/marginType", margin)
            except BinanceError as exc:
                if exc.code != -4046:
                    raise
            return dict(result, status="sent", broadcast=True, margin=margin, leverage=leverage)
        method, path, field = {
            "position_risk": ("GET", "v3/positionRisk", "positions"),
            "open_orders": ("GET", "v1/openOrders", "orders"),
            "open_algo_orders": ("GET", "v1/openAlgoOrders", "orders"),
            "get_order": ("GET", "v1/order", "order"),
            "order": ("POST", "v1/order", "order"),
            "algo_order": ("POST", "v1/algoOrder", "algoOrder"),
            "cancel": ("DELETE", "v1/order", "cancel"),
            "cancel_algo": ("DELETE", "v1/algoOrder", "cancel"),
            "user_trades": ("GET", "v1/userTrades", "trades"),
        }[action]
        if action == "algo_order":
            params.update(algoType="CONDITIONAL", workingType="MARK_PRICE")
        try:
            data = self._request(method, path, params)
        except BinanceError as exc:
            if action == "get_order" and exc.code == -2013:
                return dict(result, order=None)
            if action not in ("order", "algo_order"):
                raise
            key = "newClientOrderId" if action == "order" else "clientAlgoId"
            return dict(result, status="unknown" if exc.retryable else "rejected", broadcast=exc.retryable,
                        **{key: params[key]})
        if method != "GET":
            result.update(status="sent", broadcast=True)
        result[field] = data
        return result
