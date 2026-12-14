"""`python -m listings bench`: time the fire path against a loopback mock of Binance fapi.

Each run is one engine pass over a fresh Bithumb event whose entry minute is due. The pass arms
(leverage, margin, filters), prepares, decides, and fires, the same as `watch` does. Binance
requests go over a keep-alive HTTP connection to MockFapi on 127.0.0.1, which sleeps delay_ms per
request. Korean and public market data come from an in-process fake, so nothing leaves the machine.
"""

from __future__ import annotations

import tempfile
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

from . import engine, latency, net
from .core import MIN
from .executors import BinanceFuturesExecutor, PaperExecutor
from .market import Market
from .mock_fapi import FakeAccount, MockFapi, MockWhale, env_for
from .store import Store

T0 = 1_800_000_000_000  # a whole minute
ENTRY_MS = T0 + 2 * MIN  # Bithumb, first trade and alert in minute T0


def offline_public(url: str):
    """Public data for the bench event: BTWUSDT is a TRADING perp, KRW-BTW traded from T0."""
    u = urllib.parse.urlsplit(url)
    if u.path == "/fapi/v1/exchangeInfo":
        return {"symbols": [{"symbol": "BTWUSDT", "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}]}
    if u.path == "/v1/candles/minutes/1":
        t = datetime.fromtimestamp(T0 / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        return [{"candle_date_time_utc": t, "opening_price": 1, "high_price": 1, "low_price": 1, "trade_price": 1,
                 "candle_acc_trade_volume": 5.0}]
    if u.path == "/fapi/v1/klines":
        return [[ENTRY_MS, "0.1234", "0.1240", "0.1230", "0.1235", "1000"]]
    if u.path == "/fapi/v1/premiumIndex":
        return {"markPrice": "0.1234"}
    if u.path == "/fapi/v1/ticker/price":
        return {"price": "0.1235"}
    raise AssertionError(url)


def run(runs: int = 200, delay_ms: float = 2.0, executor: str = "binance") -> dict:
    market = Market(offline_public)
    with MockFapi(FakeAccount(), delay_ms) as mock, tempfile.TemporaryDirectory() as d:
        store = Store.open(Path(d))
        ex = (BinanceFuturesExecutor(env_for(mock.url), venue=MockWhale(url=mock.url)) if executor == "binance" else PaperExecutor(market))
        ctx = engine.Ctx(store, market, {executor: ex}, executor, ENTRY_MS)
        eng = engine.Engine(ctx)
        ex.refresh()  # the daemon's periodic exchangeInfo refresh
        for i in range(runs):
            tid = f"bench-{i}"
            engine.ingest_records(store, [{"id": tid, "event": "listing_live", "exchange": "Bithumb", "symbol": "BTW",
                                           "pairs": "KRW-BTW", "detected_ms": T0 + 1000, "recv_ms": T0 + 1000}])
            eng.advance(store.get(tid))
            if store.get(tid)["state"] != "open":
                raise RuntimeError(f"{tid} did not open: {ctx.notes[-3:]}")
            # Reset the ledger and account so the next run is not blocked by max-open or existing_position.
            store.db.execute("DELETE FROM trades WHERE id = ?", (tid,))
            store.db.commit()
            mock.account.positions = []
        orders = mock.paths().count("POST /fapi/v1/order")
        stops = mock.paths().count("POST /fapi/v1/algoOrder")
        stamps = store.stamps()
        store.close()
    net.close_all()
    rep = latency.report(stamps)
    s = rep["summary"]
    return {"runs": runs, "delay_ms": delay_ms, "executor": executor, "orders_received": orders,
            "stops_received": stops, "connections": mock.connections,
            "decision->order_sent": s["decision->order_sent"], "order_sent->ack": s["order_sent->ack"],
            "stop_sent->stop_ack": s["stop_sent->stop_ack"],
            "decision->stop_ack": latency.stats([latency.delta_ms(st["decision"], st["stop_ack"]) for st in stamps.values()])}


def format_result(r: dict) -> str:
    def row(name):
        s = r[name]
        return f"  {name:<22} p50 {s['p50']:8.3f}  p95 {s['p95']:8.3f}  max {s['max']:8.3f}  (n={s['n']})"
    return "\n".join([
        f"bench: {r['runs']} runs, executor {r['executor']}, mock fapi on 127.0.0.1 with {r['delay_ms']} ms per request",
        f"  mock received {r['orders_received']} entries and {r['stops_received']} stops over {r['connections']} connection(s)",
        "  ms:", row("decision->order_sent"), row("order_sent->ack"), row("stop_sent->stop_ack"), row("decision->stop_ack")])
