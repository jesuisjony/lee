"""Executors behind one protocol: PaperExecutor (simulated fills from public prices) and
BinanceFuturesExecutor (signed USDT-M futures REST, off by default). The engine owns state.

Both run the same daemon path. `arm` when an event is armed, `prepare` a signed-ready order while the
entry minute approaches, `fire` at the entry minute (entry, then the stop), and `recover` a fire that
an earlier pass or process may have sent. PaperExecutor builds and signs the identical request and
hands it to a stub venue, so paper and live differ only in the network call.
"""

from __future__ import annotations

import hashlib
import http.client
import hmac
import json
import os
import random
import re
import time
import urllib.parse
from dataclasses import dataclass, field
from decimal import ROUND_DOWN, Decimal
from typing import Callable, Protocol

from . import net
from .authorization import ApprovalRefused, LiveApproval
from .core import HOLD_MIN, MIN, STOP_PCT, Exit, Fill, simulate_exit
from .market import Market, Upstream, user_agent

TESTNET_URL = "https://testnet.binancefuture.com"
# Hard ceilings come from the environment. The defaults are neutral placeholders, not production values.
# LISTINGS_MAX_USD_PER_TRADE and LISTINGS_MAX_USD_TOTAL can lower the live caps below the ceilings, never raise them.
DEFAULT_HARD_MAX_USD_PER_TRADE = 1.0
DEFAULT_HARD_MAX_USD_TOTAL = 2.0
MAX_RETRY_WAIT_S = 60.0
RECV_WINDOW = 5000
# Paper: the perp candle at the entry minute should be published within this long.
PERP_PRICE_WAIT_MS = 10 * MIN


def hard_caps(env=None) -> tuple[float, float]:
    env = os.environ if env is None else env

    def read(name: str, default: float) -> float:
        raw = env.get(name)
        return default if raw in (None, "") else float(raw)

    return (read("LISTINGS_HARD_MAX_USD_PER_TRADE", DEFAULT_HARD_MAX_USD_PER_TRADE),
            read("LISTINGS_HARD_MAX_USD_TOTAL", DEFAULT_HARD_MAX_USD_TOTAL))


class SkipEntry(Exception):
    """The entry must not happen. The message is the skip reason stored on the trade."""


class LiveRefused(Exception):
    """Live trading is not configured or not allowed. Never contains keys."""


class StopFailed(Exception):
    """The entry filled but the exchange stop could not be placed, so the position was closed."""

    def __init__(self, fill: Fill, exit_: Exit, cause: Exception):
        super().__init__(f"stop placement failed ({cause}); position closed reduce-only")
        self.fill, self.exit = fill, exit_


Mark = Callable[[str], None]


@dataclass(frozen=True)
class Prepared:
    """A signed-ready entry: everything but timestamp and signature is built before the entry minute."""
    symbol: str
    qty: Decimal
    mark: float  # mark price when prepared; the stop's base if the entry ack carries no fill price
    order: str  # urlencoded entry params, recvWindow included
    stop: str  # urlencoded stop params without quantity and triggerPrice


class Executor(Protocol):
    name: str

    def now_ms(self) -> int: ...

    def sync_clock(self) -> None: ...

    def refresh(self) -> None: ...

    def arm(self, trade: dict) -> None: ...

    def prepare(self, trade: dict) -> Prepared: ...

    def fire(self, trade: dict, prep: Prepared, now_ms: int, mark: Mark) -> Fill: ...

    def recover(self, trade: dict, now_ms: int) -> Fill | None: ...

    def poll_exit(self, trade: dict, now_ms: int) -> Exit | None: ...

    def close(self, trade: dict, now_ms: int, reason: str) -> Exit: ...


def perp_symbol(trade: dict) -> str:
    return f"{trade['symbol']}USDT"


def client_id(trade_id: str, leg: str) -> str:
    """Deterministic id per event and leg (o=open, s=stop, c=close); matches ^[.A-Z:/a-z0-9_-]{1,36}$."""
    return f"lst{hashlib.sha256(trade_id.encode()).hexdigest()[:24]}{leg}"


def sign(secret: str, query: str) -> str:
    return hmac.new(secret.encode(), query.encode(), hashlib.sha256).hexdigest()


def signed(base: str, ts: int, mac: "hmac.HMAC") -> str:
    """base + timestamp + signature. mac holds the precomputed key schedule; copying it is cheap."""
    q = f"{base}&timestamp={ts}"
    m = mac.copy()
    m.update(q.encode())
    return f"{q}&signature={m.hexdigest()}"


def fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


def prepared(trade: dict, qty: Decimal, mark: float) -> Prepared:
    sym = perp_symbol(trade)
    order = urllib.parse.urlencode([
        ("symbol", sym), ("side", "SELL"), ("type", "MARKET"), ("quantity", fmt(qty)),
        ("newClientOrderId", client_id(trade["id"], "o")), ("newOrderRespType", "RESULT"), ("recvWindow", RECV_WINDOW)])
    stop = urllib.parse.urlencode([
        ("algoType", "CONDITIONAL"), ("symbol", sym), ("side", "BUY"), ("type", "STOP_MARKET"),
        ("workingType", "MARK_PRICE"), ("reduceOnly", "true"), ("clientAlgoId", client_id(trade["id"], "s")),
        ("recvWindow", RECV_WINDOW)])
    return Prepared(sym, qty, mark, order, stop)


def stop_query(prep: Prepared, qty: Decimal, trigger: Decimal) -> str:
    return f"{prep.stop}&quantity={fmt(qty)}&triggerPrice={fmt(trigger)}"


PAPER_MAC = hmac.new(b"paper", digestmod=hashlib.sha256)


class PaperExecutor:
    name = "paper"

    def __init__(self, market: Market, usd: float | None = None,
                 clock_ms: Callable[[], int] = lambda: int(time.time() * 1000)):
        self.market = market
        self.usd = hard_caps()[0] if usd is None else usd
        self.now_ms = clock_ms
        self.sent: list[str] = []  # every signed request the stub venue received

    def sync_clock(self) -> None:
        pass

    def refresh(self) -> None:
        pass

    def arm(self, trade: dict) -> None:
        pass  # a simulated account has no leverage or margin mode to preset

    def prepare(self, trade: dict) -> Prepared:
        mark, _ = self.market.mark_and_last(perp_symbol(trade))
        return prepared(trade, Decimal(str(self.usd / mark)), mark)

    def fire(self, trade: dict, prep: Prepared, now_ms: int, mark: Mark) -> Fill:
        q = signed(prep.order, self.now_ms(), PAPER_MAC)
        mark("order_sent")
        self.sent.append(q)
        mark("ack")
        fill = self.recover(trade, now_ms)
        mark("fill")
        mark("stop_sent")
        self.sent.append(signed(stop_query(prep, Decimal(str(fill.qty)), stop_price(fill.px, None)), self.now_ms(), PAPER_MAC))
        mark("stop_ack")  # the stop itself is simulated on closed candles in poll_exit
        return fill

    def recover(self, trade: dict, now_ms: int) -> Fill:
        """The study's fill: the perp 1m open at the entry minute."""
        entry_ms = trade["entry_ms"]
        ref = self.market.perp_open_at(perp_symbol(trade), entry_ms)
        if ref is None:
            if now_ms > entry_ms + PERP_PRICE_WAIT_MS:
                raise SkipEntry("no_perp_price")
            raise Upstream(f"{perp_symbol(trade)} 1m candle at the entry minute is not published yet")
        return Fill(entry_ms, ref, self.usd / ref)

    def poll_exit(self, trade: dict, now_ms: int) -> Exit | None:
        symbol, start = perp_symbol(trade), trade["entry_ms"]
        end = min(now_ms - MIN, start + HOLD_MIN * MIN)
        if end < start:
            return None
        candles = self.market.perp_klines(symbol, start, end)
        try:
            marks = self.market.perp_klines(symbol, start, end, mark=True)
        except Upstream:
            marks = []
        return simulate_exit(candles, start, trade["entry_px"], now_ms, mark_highs={c.t: c.h for c in marks})

    def close(self, trade: dict, now_ms: int, reason: str) -> Exit:
        symbol = perp_symbol(trade)
        _, last = self.market.mark_and_last(symbol)
        try:
            candles = self.market.perp_klines(symbol, trade["entry_ms"], now_ms)
        except Upstream:
            return Exit(now_ms, last, reason)
        return Exit.paper(now_ms, last, reason, trade["entry_px"], candles)


# ---- live ------------------------------------------------------------------------------------

@dataclass(frozen=True)
class LiveConfig:
    base_url: str
    api_key: str = field(repr=False)
    api_secret: str = field(repr=False)
    max_usd_per_trade: float
    max_usd_total: float


def _cap(env, name: str, hard: float) -> float:
    raw = env.get(name)
    value = hard if raw in (None, "") else float(raw)
    if not 0 < value <= hard:
        raise LiveRefused(f"{name}={raw} must be > 0 and <= {hard:g} (the ceiling is LISTINGS_HARD_MAX_USD_*)")
    return value


def live_config(env) -> LiveConfig:
    base = (env.get("BINANCE_FUTURES_BASE_URL") or TESTNET_URL).rstrip("/")
    if base != TESTNET_URL and env.get("LISTINGS_LIVE") != "true":
        raise LiveRefused(f"refusing {base}: only {TESTNET_URL} is allowed unless LISTINGS_LIVE=true")
    key, secret = env.get("BINANCE_FUTURES_API_KEY"), env.get("BINANCE_FUTURES_API_SECRET")
    if not key or not secret:
        raise LiveRefused("BINANCE_FUTURES_API_KEY and BINANCE_FUTURES_API_SECRET must both be set")
    hard_per_trade, hard_total = hard_caps(env)
    return LiveConfig(base, key, secret,
                      _cap(env, "LISTINGS_MAX_USD_PER_TRADE", hard_per_trade),
                      _cap(env, "LISTINGS_MAX_USD_TOTAL", hard_total))


class BinanceError(Exception):
    def __init__(self, path: str, status: int | None, code: int | None, msg: str, retry_after: float | None = None):
        super().__init__(f"{path}: HTTP {status} code {code}: {msg}")
        self.status, self.code, self.retry_after = status, code, retry_after

    @property
    def retryable(self) -> bool:
        return self.status is None or self.status in (418, 429) or self.status >= 500


@dataclass(frozen=True)
class Filters:
    step: Decimal
    min_qty: Decimal
    max_qty: Decimal
    tick: Decimal
    min_notional: Decimal


def parse_filters(exchange_info: dict, symbol: str) -> Filters:
    return symbol_filters(next(x for x in exchange_info["symbols"] if x["symbol"] == symbol))


def symbol_filters(s: dict) -> Filters:
    f = {x["filterType"]: x for x in s["filters"]}
    lot, mkt = f["LOT_SIZE"], f.get("MARKET_LOT_SIZE") or f["LOT_SIZE"]
    step = max(Decimal(lot["stepSize"]), Decimal(mkt["stepSize"]))
    return Filters(step=step,
                   min_qty=max(Decimal(lot["minQty"]), Decimal(mkt["minQty"])),
                   max_qty=min(Decimal(lot["maxQty"]), Decimal(mkt["maxQty"])),
                   tick=Decimal(f["PRICE_FILTER"]["tickSize"]),
                   min_notional=Decimal(f.get("MIN_NOTIONAL", {}).get("notional", "0")))


def _floor(x: Decimal, step: Decimal) -> Decimal:
    return (x / step).to_integral_value(ROUND_DOWN) * step


def order_qty(usd: float, px: float, f: Filters) -> Decimal:
    qty = min(_floor(Decimal(str(usd)) / Decimal(str(px)), f.step), _floor(f.max_qty, f.step))
    if qty < f.min_qty or qty * Decimal(str(px)) < f.min_notional:
        raise SkipEntry("order_too_small")
    return qty


def stop_price(entry_px: float, tick: Decimal | None) -> Decimal:
    """Rounded down to the tick, so the stop is never wider than +20%."""
    level = Decimal(str(entry_px)) * (1 + Decimal(str(STOP_PCT)) / 100)
    return level if tick is None else _floor(level, tick)


Transport = Callable[[str, str, dict], "tuple[int, dict, bytes]"]


class BinanceFuturesExecutor:
    name = "binance"

    def __init__(self, env, transport: Transport = net.transport, sleep=time.sleep,
                 clock_ms=lambda: int(time.time() * 1000), rng: random.Random | None = None, retries: int = 4):
        self.cfg = live_config(env)
        base = self.cfg.base_url
        mock = (re.fullmatch(r"http://127[.]0[.]0[.]1:[0-9]+", base)
                and self.cfg.api_key == "mock-key" and self.cfg.api_secret == "mock-secret")
        self.approval = None if base == TESTNET_URL or mock else LiveApproval(env, base)
        self.transport, self.sleep, self.clock_ms = transport, sleep, clock_ms
        self.rng = rng or random.Random()
        self.retries = retries
        self.offset_ms = 0  # Binance server time minus local time, from sync_clock
        self._mac = hmac.new(self.cfg.api_secret.encode(), digestmod=hashlib.sha256)
        self._headers = {"User-Agent": user_agent(), "X-MBX-APIKEY": self.cfg.api_key}
        self._filters: dict[str, Filters] = {}

    def now_ms(self) -> int:
        return self.clock_ms() + self.offset_ms

    # transport ---------------------------------------------------------------------------------

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        delay = min(30.0, 2.0 ** attempt) * (0.5 + self.rng.random() / 2)
        return max(delay, retry_after or 0.0)

    def _send(self, method: str, path: str, query: str, signed_: bool = True):
        """One request. Raises BinanceError on a network error or HTTP >= 400."""
        if self.approval is not None and method != "GET":
            try:
                self.approval.authorize(method, path, query)
            except ApprovalRefused:
                raise LiveRefused("live action requires a matching unused approval") from None
        if signed_:
            query = signed(query, self.now_ms(), self._mac)
        try:
            status, hdrs, body = self.transport(method, f"{self.cfg.base_url}{path}?{query}", self._headers)
        except (OSError, http.client.HTTPException) as exc:
            raise BinanceError(path, None, None, f"network error {type(exc).__name__}") from None
        try:
            data = json.loads(body or b"null")
        except ValueError:
            data = None
        if status < 400:
            return data
        d = data if isinstance(data, dict) else {}
        ra = {k.lower(): v for k, v in (hdrs or {}).items()}.get("retry-after")
        raise BinanceError(path, status, d.get("code"), str(d.get("msg", ""))[:200], float(ra) if ra else None)

    def _request(self, method: str, path: str, params: list | None = None, signed_: bool = True,
                 retries: int | None = None):
        retries = self.retries if retries is None else retries
        for attempt in range(retries + 1):
            base = urllib.parse.urlencode(list(params or []) + ([("recvWindow", RECV_WINDOW)] if signed_ else []))
            try:
                return self._send(method, path, base, signed_)
            except BinanceError as err:
                if not err.retryable or attempt == retries:
                    raise
                delay = self._backoff(attempt, err.retry_after)
                if delay > MAX_RETRY_WAIT_S:
                    raise
                self.sleep(delay)

    def _place(self, path: str, params: list, lookup: Callable[[], dict | None]) -> dict:
        """Submit a non-idempotent order. Before every attempt, look it up by client id, so a
        retry after an ambiguous failure never doubles the order."""
        for attempt in range(self.retries + 1):
            found = lookup()
            if found:
                return found
            try:
                return self._request("POST", path, params, retries=0)
            except BinanceError as err:
                if not err.retryable or attempt == self.retries:
                    raise
                delay = self._backoff(attempt, err.retry_after)
                if delay > MAX_RETRY_WAIT_S:
                    raise
                self.sleep(delay)

    # prewarm -----------------------------------------------------------------------------------

    def sync_clock(self) -> None:
        """Offset to Binance server time, from the midpoint of one round trip. It also keeps the
        keep-alive connection warm, which is why the engine calls it just before an entry."""
        t0 = self.clock_ms()
        server = int(self._request("GET", "/fapi/v1/time", signed_=False, retries=0)["serverTime"])
        self.offset_ms = server - (t0 + self.clock_ms()) // 2

    def refresh(self) -> None:
        info = self._request("GET", "/fapi/v1/exchangeInfo", signed_=False)
        out = {}
        for s in info["symbols"]:
            try:
                out[s["symbol"]] = symbol_filters(s)
            except (KeyError, StopIteration):
                continue
        self._filters = out

    def filters(self, symbol: str) -> Filters:
        if symbol not in self._filters:
            self.refresh()
        if symbol not in self._filters:
            raise BinanceError("/fapi/v1/exchangeInfo", None, None, f"no filters for {symbol}")
        return self._filters[symbol]

    def arm(self, trade: dict) -> None:
        """Account presets, done when the event is armed so the entry is a single request."""
        sym = perp_symbol(trade)
        self.require_one_way()
        self._request("POST", "/fapi/v1/leverage", [("symbol", sym), ("leverage", 1)])
        try:
            self._request("POST", "/fapi/v1/marginType", [("symbol", sym), ("marginType", "ISOLATED")])
        except BinanceError as err:
            if err.code != -4046:  # No need to change margin type.
                raise
        self.filters(sym)

    def prepare(self, trade: dict) -> Prepared:
        """Size and cap-check the entry against the current mark and account, and prebuild both
        requests. The engine re-runs this every couple of seconds until the entry minute."""
        sym = perp_symbol(trade)
        positions = self.positions()
        if self.position_amt(positions, sym) != 0:
            raise SkipEntry("existing_position")
        mark = self.mark_price(sym)
        qty = order_qty(self.cfg.max_usd_per_trade, mark, self.filters(sym))
        notional = float(qty) * mark
        if notional > self.cfg.max_usd_per_trade:
            raise SkipEntry("per_trade_cap")
        if sum(abs(float(p.get("notional", 0))) for p in positions) + notional > self.cfg.max_usd_total:
            raise SkipEntry("total_cap")
        return prepared(trade, qty, mark)

    # queries -----------------------------------------------------------------------------------

    def mark_price(self, symbol: str) -> float:
        return float(self._request("GET", "/fapi/v1/premiumIndex", [("symbol", symbol)], signed_=False)["markPrice"])

    def positions(self) -> list[dict]:
        return self._request("GET", "/fapi/v3/positionRisk")

    @staticmethod
    def position_amt(positions: list[dict], symbol: str) -> Decimal:
        return sum((Decimal(p["positionAmt"]) for p in positions if p["symbol"] == symbol), Decimal(0))

    def query_order(self, symbol: str, cid: str) -> dict | None:
        try:
            return self._request("GET", "/fapi/v1/order", [("symbol", symbol), ("origClientOrderId", cid)])
        except BinanceError as err:
            if err.code == -2013:  # Order does not exist.
                return None
            raise

    def open_stop(self, symbol: str, cid: str) -> dict | None:
        rows = self._request("GET", "/fapi/v1/openAlgoOrders", [("symbol", symbol)])
        return next((o for o in rows or [] if o.get("clientAlgoId") == cid), None)

    def require_one_way(self) -> None:
        if self._request("GET", "/fapi/v1/positionSide/dual").get("dualSidePosition"):
            raise LiveRefused("account is in hedge mode; switch Binance futures to one-way mode")

    # orders ------------------------------------------------------------------------------------

    def fire(self, trade: dict, prep: Prepared, now_ms: int, mark: Mark) -> Fill:
        """Entry, then the exchange stop, back to back. Only timestamp and signature are computed here.

        The stop's trigger is +20% of the entry's average fill price from the RESULT ack. If the ack
        is not FILLED, it falls back to the mark price read when the order was prepared. If the stop
        cannot be placed, the position is closed reduce-only at once and StopFailed is raised."""
        sym, cid = prep.symbol, client_id(trade["id"], "o")
        for attempt in (0, 1):
            if attempt == 0:
                mark("order_sent")
            try:
                order = self._send("POST", "/fapi/v1/order", prep.order)
                break
            except BinanceError as err:
                if not err.retryable or attempt:
                    raise
                order = self.query_order(sym, cid)  # did the lost request reach the book?
                if order:
                    break
        mark("ack")
        filled = order.get("status") == "FILLED"
        if filled:
            mark("fill")
        px = float(order["avgPrice"]) if filled else prep.mark
        qty = Decimal(order["executedQty"]) if filled else prep.qty
        mark("stop_sent")
        try:
            self._send("POST", "/fapi/v1/algoOrder",
                       stop_query(prep, qty, stop_price(px, self.filters(sym).tick)))
        except BinanceError as err:
            entry_ms = int(order.get("updateTime") or now_ms)
            exit_ = self.close({**trade, "entry_ms": entry_ms}, self.now_ms(), "stop_failed")
            raise StopFailed(Fill(entry_ms, px, float(qty)), exit_, err) from None
        mark("stop_ack")
        if not filled:
            order = self.query_order(sym, cid) or {}
            if order.get("status") != "FILLED":
                raise BinanceError("/fapi/v1/order", None, None, f"entry {cid} is {order.get('status')}, not FILLED")
            mark("fill")
        return Fill(int(order["updateTime"]), float(order["avgPrice"]), float(order["executedQty"]))

    def recover(self, trade: dict, now_ms: int) -> Fill | None:
        """The entry an earlier fire sent, with its stop ensured, or None if it never reached the book."""
        sym, cid = perp_symbol(trade), client_id(trade["id"], "o")
        order = self.query_order(sym, cid)
        if order is None:
            return None
        if order.get("status") != "FILLED":
            raise BinanceError("/fapi/v1/order", None, None, f"entry {cid} is {order.get('status')}, not FILLED")
        fill = Fill(int(order["updateTime"]), float(order["avgPrice"]), float(order["executedQty"]))
        self.ensure_stop(trade, fill.px, fill.qty)
        return fill

    def ensure_stop(self, trade: dict, entry_px: float, qty: float) -> dict:
        sym, cid = perp_symbol(trade), client_id(trade["id"], "s")
        return self._place("/fapi/v1/algoOrder", [
            ("algoType", "CONDITIONAL"), ("symbol", sym), ("side", "BUY"), ("type", "STOP_MARKET"),
            ("quantity", fmt(Decimal(str(qty)))), ("triggerPrice", fmt(stop_price(entry_px, self.filters(sym).tick))),
            ("workingType", "MARK_PRICE"), ("reduceOnly", "true"), ("clientAlgoId", cid)],
            lambda: self.open_stop(sym, cid))

    def cancel_stop(self, trade: dict) -> None:
        sym, cid = perp_symbol(trade), client_id(trade["id"], "s")
        if self.open_stop(sym, cid):
            self._request("DELETE", "/fapi/v1/algoOrder", [("symbol", sym), ("clientAlgoId", cid)])

    def _flat_exit(self, trade: dict, reason: str) -> Exit:
        """The position is already flat: the exchange stop (or a manual close) filled it."""
        rows = self._request("GET", "/fapi/v1/userTrades", [("symbol", perp_symbol(trade)), ("startTime", trade["entry_ms"])])
        buys = [r for r in rows or [] if r.get("side") == "BUY"]
        if not buys:
            raise BinanceError("/fapi/v1/userTrades", None, None, "position is flat but no BUY fills were found")
        qty = sum(float(r["qty"]) for r in buys)
        return Exit(max(int(r["time"]) for r in buys), sum(float(r["price"]) * float(r["qty"]) for r in buys) / qty, reason)

    def poll_exit(self, trade: dict, now_ms: int) -> Exit | None:
        if now_ms >= trade["entry_ms"] + HOLD_MIN * MIN:
            return self.close(trade, now_ms, "time")
        if self.position_amt(self.positions(), perp_symbol(trade)) == 0:
            return self._flat_exit(trade, "stop")
        self.ensure_stop(trade, trade["entry_px"], trade["qty"])
        return None

    def close(self, trade: dict, now_ms: int, reason: str) -> Exit:
        sym, cid = perp_symbol(trade), client_id(trade["id"], "c")
        order = self.query_order(sym, cid)
        if order is None:
            amt = self.position_amt(self.positions(), sym)
            if amt == 0:
                self.cancel_stop(trade)
                return self._flat_exit(trade, "stop")
            order = self._place("/fapi/v1/order", [
                ("symbol", sym), ("side", "BUY"), ("type", "MARKET"), ("quantity", fmt(abs(amt))),
                ("reduceOnly", "true"), ("newClientOrderId", cid), ("newOrderRespType", "RESULT")],
                lambda: self.query_order(sym, cid))
        self.cancel_stop(trade)
        return Exit(int(order["updateTime"]), float(order["avgPrice"]), reason)
