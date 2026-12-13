"""Public market data (no keys): Upbit/Bithumb 1m candles, Binance USDT-M perp data."""

from __future__ import annotations

import http.client
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Callable

from . import net
from .core import MIN, Candle

DEFAULT_UA = "listings-bot"
FAPI = "https://fapi.binance.com"
KOREAN_API = {"Upbit": "https://api.upbit.com", "Bithumb": "https://api.bithumb.com"}
KST = timezone(timedelta(hours=9))
PAGE = 200
# The daemon keeps one Market for days; perp listings and statuses change.
PERP_STATUS_TTL_S = 600


class Upstream(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def user_agent() -> str:
    return os.environ.get("LISTINGS_USER_AGENT", DEFAULT_UA)


def http_json(url: str, headers: dict | None = None):
    hdrs = {"User-Agent": user_agent(), "Accept": "application/json", **(headers or {})}
    safe = url.split("?")[0]
    try:
        status, _, raw = net.transport("GET", url, hdrs)
    except (OSError, http.client.HTTPException) as exc:
        raise Upstream(f"{safe}: {type(exc).__name__}") from None
    if status >= 400:
        raise Upstream(f"{safe}: HTTP {status}", status)
    try:
        return json.loads(raw)
    except ValueError:
        raise Upstream(f"{safe}: invalid JSON") from None


def _korean_to(exchange: str, ms: int) -> str:
    if exchange == "Upbit":
        return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return datetime.fromtimestamp(ms / 1000, KST).strftime("%Y-%m-%dT%H:%M:%S")


def _korean_candle(c: dict) -> Candle:
    t = int(datetime.fromisoformat(c["candle_date_time_utc"]).replace(tzinfo=timezone.utc).timestamp() * 1000)
    return Candle(t, float(c["opening_price"]), float(c["high_price"]), float(c["low_price"]),
                  float(c["trade_price"]), float(c.get("candle_acc_trade_volume") or 0))


def _kline(k: list) -> Candle:
    return Candle(int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]))


class Market:
    def __init__(self, get_json: Callable[[str], object] = http_json):
        self.get = get_json
        self._perp_status: dict[str, str] | None = None
        self._perp_status_at = 0.0

    def perp_status(self) -> dict[str, str]:
        if self._perp_status is None or time.monotonic() - self._perp_status_at > PERP_STATUS_TTL_S:
            info = self.get(f"{FAPI}/fapi/v1/exchangeInfo")
            self._perp_status = {s["symbol"]: s.get("status", "") for s in info["symbols"]
                                 if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"}
            self._perp_status_at = time.monotonic()
        return self._perp_status

    def korean_traded_since(self, exchange: str, market: str, floor_ms: int) -> bool:
        """One cheap request: does the newest 1m candle show a trade at or after floor_ms? Zero-volume
        minutes are absent from these APIs, so the newest candle is the newest traded minute. The
        daemon calls this about once a second per armed event, then scans with korean_candles once."""
        try:
            rows = self.get(f"{KOREAN_API[exchange]}/v1/candles/minutes/1?market={market}&count=1")
        except Upstream as exc:
            if exc.status in (400, 404):
                return False
            raise
        return any(c.t >= floor_ms and c.v > 0 for c in map(_korean_candle, (r for r in rows or [] if isinstance(r, dict))))

    def korean_candles(self, exchange: str, market: str, start_ms: int, now_ms: int) -> list[Candle]:
        """1m candles from start_ms on, one 200-minute page at a time, stopping at the first page
        with a traded candle. A market that doesn't exist yet reads as no candles."""
        out: list[Candle] = []
        page_start = start_ms
        while page_start <= now_ms:
            to = page_start + PAGE * MIN
            url = f"{KOREAN_API[exchange]}/v1/candles/minutes/1?market={market}&count={PAGE}&to={_korean_to(exchange, to)}"
            try:
                rows = self.get(url)
            except Upstream as exc:
                if exc.status in (400, 404):
                    return out
                raise
            page = [_korean_candle(c) for c in rows or [] if isinstance(c, dict)]
            out += [c for c in page if c.t >= start_ms]
            if any(c.v > 0 for c in out):
                break
            page_start = to
        return sorted(out, key=lambda c: c.t)

    def perp_klines(self, symbol: str, start_ms: int, end_ms: int, *, mark: bool = False) -> list[Candle]:
        endpoint = "markPriceKlines" if mark else "klines"
        out: list[Candle] = []
        s = start_ms
        while s <= end_ms:
            rows = self.get(f"{FAPI}/fapi/v1/{endpoint}?symbol={symbol}&interval=1m&startTime={s}&endTime={end_ms}&limit=1500")
            out += [_kline(k) for k in rows]
            if len(rows) < 1500:
                break
            s = int(rows[-1][0]) + MIN
        return out

    def perp_open_at(self, symbol: str, ms: int) -> float | None:
        rows = self.perp_klines(symbol, ms, ms)
        return next((c.o for c in rows if c.t == ms), None)

    def funding(self, symbol: str, start_ms: int, end_ms: int) -> list[tuple[int, float]]:
        rows = self.get(f"{FAPI}/fapi/v1/fundingRate?symbol={symbol}&startTime={start_ms}&endTime={end_ms}&limit=1000")
        return [(int(r["fundingTime"]), float(r["fundingRate"])) for r in rows]

    def mark_and_last(self, symbol: str) -> tuple[float, float]:
        mark = float(self.get(f"{FAPI}/fapi/v1/premiumIndex?symbol={symbol}")["markPrice"])
        last = float(self.get(f"{FAPI}/fapi/v1/ticker/price?symbol={symbol}")["price"])
        return mark, last
