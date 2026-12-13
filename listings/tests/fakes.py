"""Offline stand-ins for the public APIs and the Binance signed transport."""

from __future__ import annotations

import json
import urllib.parse
from datetime import datetime, timezone

from listings.core import MIN, Limits

TEST_LIMITS = Limits(max_open=2, pause_loss_streak=4, pause_drawdown_pts=30.0, gate_min_n=10,
                     gate_median_net_pct=5.0, gate_win_rate_pct=50.0, gate_max_best_share_pct=50.0)
TEST_USD = 20.0

T0 = 1_800_000_000_000  # a whole minute (2027-01-15 08:00 UTC)


def utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


class PublicApi:
    """get_json for listings.market.Market, routed by URL path."""

    def __init__(self, perps=None, korean_trades=None, price=None, funding=None, mark_last=(100.0, 100.05),
                 mark_price=None):
        self.perps = perps if perps is not None else {"XUSDT": "TRADING"}
        self.korean_trades = korean_trades or []  # minute timestamps with volume > 0
        self.price = price or (lambda t: (100.0, 100.0, 100.0, 100.0))  # t -> (o, h, l, c)
        self.funding = funding or []
        self.mark_last = mark_last
        self.mark_price = mark_price
        self.calls: list[str] = []

    def __call__(self, url: str):
        self.calls.append(url)
        u = urllib.parse.urlparse(url)
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        if u.path == "/fapi/v1/exchangeInfo":
            return {"symbols": [{"symbol": s, "status": st, "contractType": "PERPETUAL", "quoteAsset": "USDT"}
                                for s, st in self.perps.items()]}
        if u.path == "/v1/candles/minutes/1":
            # Korean APIs return trades only; zero-volume minutes are absent.
            return [{"candle_date_time_utc": utc(t), "opening_price": 1, "high_price": 1, "low_price": 1,
                     "trade_price": 1, "candle_acc_trade_volume": 5.0} for t in sorted(self.korean_trades, reverse=True)]
        if u.path in ("/fapi/v1/klines", "/fapi/v1/markPriceKlines"):
            price = self.price if u.path == "/fapi/v1/klines" else self.mark_price
            if price is None:
                return []
            start, end = int(q["startTime"]), int(q["endTime"])
            first = -(-start // MIN) * MIN
            return [[t, *map(str, price(t)), "1"] for t in range(first, end + 1, MIN)][:1500]
        if u.path == "/fapi/v1/fundingRate":
            start, end = int(q["startTime"]), int(q["endTime"])
            return [{"fundingTime": t, "fundingRate": str(r)} for t, r in self.funding if start <= t <= end]
        if u.path == "/fapi/v1/premiumIndex":
            return {"markPrice": str(self.mark_last[0])}
        if u.path == "/fapi/v1/ticker/price":
            return {"price": str(self.mark_last[1])}
        raise AssertionError(f"unexpected url {url}")


class Transport:
    """Binance transport: answers from a handler and records every request."""

    def __init__(self, handler):
        self.handler = handler
        self.requests: list[dict] = []

    def __call__(self, method: str, url: str, headers: dict):
        u = urllib.parse.urlparse(url)
        params = dict(urllib.parse.parse_qsl(u.query, keep_blank_values=True))
        req = {"method": method, "path": u.path, "params": params, "query": u.query, "headers": headers}
        self.requests.append(req)
        out = self.handler(req)
        status, body = out[0], out[1]
        hdrs = out[2] if len(out) > 2 else {}
        return status, hdrs, json.dumps(body).encode()

    def paths(self):
        return [f"{r['method']} {r['path']}" for r in self.requests]
