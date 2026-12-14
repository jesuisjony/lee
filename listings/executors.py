from __future__ import annotations

import hashlib
import json
import os
import random
import time
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from typing import Callable, Protocol

from .authorization import ApprovalRefused, LiveApproval
from .core import HOLD_MIN, MIN, STOP_PCT, Exit, Fill, simulate_exit
from .market import Market, Upstream

TESTNET_URL = "https://testnet.binancefuture.com"
# Hard ceilings come from the environment. The defaults are neutral placeholders, not production values.
# LISTINGS_MAX_USD_PER_TRADE and LISTINGS_MAX_USD_TOTAL can lower the live caps below the ceilings, never raise them.
DEFAULT_HARD_MAX_USD_PER_TRADE = 1.0
DEFAULT_HARD_MAX_USD_TOTAL = 2.0
MAX_RETRY_WAIT_S = 60.0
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
    symbol: str
    qty: Decimal
    mark: float
    order: dict
    stop: dict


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


def fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


def prepared(trade: dict, qty: Decimal, mark: float) -> Prepared:
    sym = perp_symbol(trade)
    order = dict(symbol=sym, side="SELL", type="MARKET", quantity=fmt(qty), reduceOnly=False,
                 leverage=1, newClientOrderId=client_id(trade["id"], "o"))
    return Prepared(sym, qty, mark, order, protection(trade))


def protection(trade: dict) -> dict:
    return dict(symbol=perp_symbol(trade), side="BUY", type="STOP_MARKET", reduceOnly=True,
                clientAlgoId=client_id(trade["id"], "s"))


class PaperExecutor:
    name = "paper"

    def __init__(self, market: Market, usd: float | None = None,
                 clock_ms: Callable[[], int] = lambda: int(time.time() * 1000)):
        self.market = market
        self.usd = hard_caps()[0] if usd is None else usd
        self.now_ms = clock_ms
        self.sent: list[dict] = []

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
        mark("order_sent")
        self.sent.append(prep.order)
        mark("ack")
        fill = self.recover(trade, now_ms)
        mark("fill")
        mark("stop_sent")
        self.sent.append(dict(prep.stop, quantity=fmt(Decimal(str(fill.qty))), triggerPrice=fmt(stop_price(fill.px, None))))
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
        raise LiveRefused("live venue requires LISTINGS_LIVE=true")
    hard_per_trade, hard_total = hard_caps(env)
    return LiveConfig(base,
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


def parse_filters(f: dict) -> Filters:
    return Filters(max(Decimal(f["stepSize"]), Decimal(f["marketStepSize"])),
                   max(Decimal(f["minQty"]), Decimal(f["marketMinQty"])),
                   min(Decimal(f["maxQty"]), Decimal(f["marketMaxQty"])),
                   Decimal(f["tickSize"]), Decimal(str(f["minNotional"])))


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


class BinanceFuturesExecutor:
    name = "binance"

    def __init__(self, env, venue=None, sleep=time.sleep, clock_ms=lambda: int(time.time() * 1000),
                 rng: random.Random | None = None, retries: int = 4):
        from .whale_mcp import LiveWhaleMCP

        self.cfg = live_config(env)
        self.approval = None
        if venue is None or isinstance(venue, LiveWhaleMCP):
            command = env.get("LISTINGS_WHALE_LIVE_COMMAND", "").strip()
            if env.get("LISTINGS_LIVE") != "true" or not command:
                raise LiveRefused("requires LISTINGS_LIVE=true and LISTINGS_WHALE_LIVE_COMMAND")
            venue = LiveWhaleMCP(command, self.cfg.base_url)
        if env.get("LISTINGS_LIVE") == "true":
            self.approval = LiveApproval(env, self.cfg.base_url)
        self.venue = venue
        self.sleep, self.now_ms = sleep, clock_ms
        self.rng = rng or random.Random()
        self.retries = retries
        self._filters: dict[str, Filters] = {}

    def sync_clock(self) -> None:
        pass

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        delay = min(30.0, 2.0 ** attempt) * (0.5 + self.rng.random() / 2)
        return max(delay, retry_after or 0.0)

    def _call(self, action, **params):
        write = action in {"order", "algo_order", "cancel", "cancel_algo", "set_margin_leverage"}
        if write and self.approval:
            try:
                self.approval.authorize("POST", "/binance_perp/" + action, json.dumps(params, sort_keys=True))
            except ApprovalRefused:
                raise LiveRefused("live action requires a matching unused approval") from None
        for attempt in range(self.retries + 1):
            try:
                result = self.venue.call(action, **params)
                break
            except SkipEntry:
                raise BinanceError(action, None, None, "whale request failed") from None
            except BinanceError as exc:
                if write or not exc.retryable or attempt == self.retries:
                    raise
                delay = self._backoff(attempt, exc.retry_after)
                if delay > MAX_RETRY_WAIT_S:
                    raise
                self.sleep(delay)
        if not isinstance(result, dict) or result.get("action") != action or result.get("kind") != "binance_perp":
            raise BinanceError(action, None, None, "unexpected whale action")
        if result.get("status") == ("sent" if write else "ok") and result.get("broadcast", False) is write:
            return result
        if action == "order" and not params["reduceOnly"] and result.get("status") in ("skipped", "rejected"):
            raise SkipEntry("entry rejected")
        raise BinanceError(action, None, None, "unconfirmed whale response")

    def refresh(self) -> None:
        self._filters.clear()

    def filters(self, symbol: str) -> Filters:
        if symbol not in self._filters:
            f = self._call("exchange_info", symbol=symbol)["filters"]
            if f["symbol"] != symbol or f["status"] != "TRADING" or f["contractType"] != "PERPETUAL":
                raise BinanceError("exchange_info", None, None, "perpetual unavailable")
            self._filters[symbol] = parse_filters(f)
        return self._filters[symbol]

    def arm(self, trade: dict) -> None:
        sym = perp_symbol(trade)
        self.require_one_way()
        self._call("set_margin_leverage", symbol=sym, leverage=1)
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
        return float(self._call("mark_price", symbol=symbol)["mark"]["markPrice"])

    def positions(self) -> list[dict]:
        return self._call("position_risk")["positions"]

    @staticmethod
    def position_amt(positions: list[dict], symbol: str) -> Decimal:
        return sum((Decimal(p["positionAmt"]) for p in positions if p["symbol"] == symbol), Decimal(0))

    def require_one_way(self) -> None:
        if self._call("position_mode").get("oneWay") is not True:
            raise LiveRefused("one-way position mode required")

    def query_order(self, symbol: str, cid: str) -> dict:
        order = self._call("get_order", symbol=symbol, origClientOrderId=cid).get("order")
        if not isinstance(order, dict) or order.get("clientOrderId") != cid or order.get("symbol") != symbol:
            raise BinanceError("get_order", None, None, "order unresolved")
        return order

    def _order(self, params: dict) -> dict:
        cid, symbol = params["newClientOrderId"], params["symbol"]
        try:
            order = self._call("order", **params).get("order") or {}
        except BinanceError:
            order = {}
        if (not isinstance(order, dict) or order.get("clientOrderId") != cid or order.get("symbol") != symbol
                or order.get("status") == "NEW"):
            order = self.query_order(symbol, cid)
        if order.get("side") != params["side"] or order.get("reduceOnly") is not params["reduceOnly"]:
            raise BinanceError("order", None, None, "unexpected order")
        return order

    def _entry_fill(self, trade: dict, order: dict) -> Fill:
        symbol, cid = perp_symbol(trade), client_id(trade["id"], "o")
        if order["status"] in ("NEW", "PARTIALLY_FILLED"):
            outstanding = self._call("open_orders", symbol=symbol)["orders"]
            if any(o["clientOrderId"] == cid for o in outstanding):
                try:
                    self._call("cancel", symbol=symbol, origClientOrderId=cid)
                except BinanceError:
                    pass
            order = self.query_order(symbol, cid)
        if (order.get("status") not in ("FILLED", "CANCELED", "EXPIRED")
                or order.get("side") != "SELL" or order.get("reduceOnly") is not False):
            raise BinanceError("order", None, None, "entry unresolved")
        try:
            fill = Fill(int(order["updateTime"]), float(order["avgPrice"]), float(order["executedQty"]))
        except (TypeError, KeyError, ValueError, OverflowError):
            raise BinanceError("order", None, None, "invalid entry fill") from None
        if fill.qty == 0 and order["status"] != "FILLED":
            raise SkipEntry("entry unfilled")
        if not (0 < fill.px < float("inf") and 0 < fill.qty < float("inf") and fill.ms > 0):
            raise BinanceError("order", None, None, "invalid entry fill")
        return fill

    def fire(self, trade: dict, prep: Prepared, now_ms: int, mark: Mark) -> Fill:
        mark("order_sent")
        order = self._order(prep.order)
        mark("ack")
        fill = self._entry_fill(trade, order)
        mark("fill")
        mark("stop_sent")
        qty = Decimal(order["executedQty"]) if order["status"] == "FILLED" else None
        self._protect(trade, fill, prep.stop, qty)
        mark("stop_ack")
        return fill

    def recover(self, trade: dict, now_ms: int) -> Fill:
        order = self.query_order(perp_symbol(trade), client_id(trade["id"], "o"))
        fill = self._entry_fill(trade, order)
        self._protect(trade, fill, protection(trade))
        return fill

    def open_stop(self, symbol: str, cid: str) -> dict | None:
        rows = self._call("open_algo_orders", symbol=symbol)["orders"]
        return next((r for r in rows if r["clientAlgoId"] == cid), None)

    def _protect(self, trade: dict, fill: Fill, params: dict, qty: Decimal | None = None) -> None:
        sym, cid = params["symbol"], params["clientAlgoId"]
        try:
            if qty is None:
                qty = -self.position_amt(self.positions(), sym)
                if qty <= 0:
                    return
                stop = self.open_stop(sym, cid)
            else:
                stop = None
            trigger = stop_price(fill.px, self.filters(sym).tick)
            if not stop:
                try:
                    stop = self._call("algo_order", **params, quantity=fmt(qty), triggerPrice=fmt(trigger)).get("algoOrder")
                except BinanceError:
                    stop = self.open_stop(sym, cid)
                    qty = -self.position_amt(self.positions(), sym)
            if (not isinstance(stop, dict) or stop.get("algoStatus") != "NEW" or stop.get("clientAlgoId") != cid
                    or stop.get("symbol") != sym or stop.get("reduceOnly") is not True or stop.get("side") != "BUY"
                    or stop.get("orderType") != "STOP_MARKET" or stop.get("workingType") != "MARK_PRICE"
                    or Decimal(stop["quantity"]) != qty or Decimal(stop["triggerPrice"]) != trigger):
                raise BinanceError("algo_order", None, None, "protection unconfirmed")
        except (BinanceError, LiveRefused, InvalidOperation, KeyError, TypeError) as exc:
            exit_ = self.close({**trade, "entry_ms": fill.ms}, self.now_ms(), "stop_failed")
            cause = exc if isinstance(exc, (BinanceError, LiveRefused)) else ValueError("invalid protection")
            raise StopFailed(fill, exit_, cause) from None

    def cancel_stop(self, trade: dict) -> None:
        sym, cid = perp_symbol(trade), client_id(trade["id"], "s")
        if self.open_stop(sym, cid):
            self._call("cancel_algo", symbol=sym, clientAlgoId=cid)

    def _flat_exit(self, trade: dict, reason: str) -> Exit:
        """The position is already flat: the exchange stop (or a manual close) filled it."""
        rows = self._call("user_trades", symbol=perp_symbol(trade), startTime=trade["entry_ms"])["trades"]
        buys = [r for r in rows or [] if r.get("side") == "BUY"]
        if not buys:
            raise BinanceError("user_trades", None, None, "position is flat but no BUY fills were found")
        qty = sum(float(r["qty"]) for r in buys)
        return Exit(max(int(r["time"]) for r in buys), sum(float(r["price"]) * float(r["qty"]) for r in buys) / qty, reason)

    def poll_exit(self, trade: dict, now_ms: int) -> Exit | None:
        if now_ms >= trade["entry_ms"] + HOLD_MIN * MIN:
            return self.close(trade, now_ms, "time")
        if self.position_amt(self.positions(), perp_symbol(trade)) == 0:
            self.cancel_stop(trade)
            return self._flat_exit(trade, "stop")
        try:
            self._protect(trade, Fill(trade["entry_ms"], trade["entry_px"], trade["qty"]), protection(trade))
        except StopFailed as exc:
            return exc.exit
        return None

    def close(self, trade: dict, now_ms: int, reason: str) -> Exit:
        sym, cid = perp_symbol(trade), client_id(trade["id"], "c")
        amt = self.position_amt(self.positions(), sym)
        if amt == 0:
            self.cancel_stop(trade)
            return self._flat_exit(trade, "stop")
        if amt > 0:
            raise BinanceError("position_risk", None, None, "unexpected long position")
        order = self._order(dict(symbol=sym, side="BUY", type="MARKET", quantity=fmt(-amt),
                                 reduceOnly=True, newClientOrderId=cid))
        if self.position_amt(self.positions(), sym) != 0:
            raise BinanceError("order", None, None, "close unresolved")
        self.cancel_stop(trade)
        if order["status"] != "FILLED" or Decimal(order["executedQty"]) != -amt:
            return self._flat_exit(trade, reason)
        return Exit(int(order["updateTime"]), float(order["avgPrice"]), reason)
