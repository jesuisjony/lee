from __future__ import annotations

import math
import time
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Callable

from .core import Exit, Fill
from .executors import Mark, PaperExecutor, Prepared, SkipEntry, client_id, fmt, perp_symbol, stop_price
from .market import Market, Upstream
from .store import Store
from .whale_mcp import WhaleMCP


@dataclass(frozen=True)
class WhalePrepared(Prepared):
    tick: Decimal


def _positive(value) -> Decimal:
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise SkipEntry("invalid whale number") from None
    if not number.is_finite() or not 0 < float(number) < math.inf:
        raise SkipEntry("invalid whale number")
    return number


class WhalePaperExecutor(PaperExecutor):
    def __init__(self, market: Market, command: str, usd: float | None = None,
                 clock_ms: Callable[[], int] = lambda: int(time.time() * 1000), store: Store | None = None):
        super().__init__(market, usd, clock_ms)
        self.mcp = WhaleMCP(command)
        self.store = store

    def _call(self, action: str, status: str, field: str, symbol: str, **params) -> dict:
        result = self.mcp.call(action, symbol=symbol, **params)
        data = result.get(field)
        if (result.get("status") != status or result.get("broadcast", False) is not False
                or status != "ok" and "broadcast" not in result
                or not isinstance(data, dict) or data.get("symbol") != symbol):
            raise SkipEntry(f"whale rejected {action}")
        return data

    def prepare(self, trade: dict) -> WhalePrepared:
        if self.store is not None and self.store.has_stage(trade["id"], "decision"):
            raise SkipEntry("whale entry already attempted")
        symbol = perp_symbol(trade)
        filters = self._call("exchange_info", "ok", "filters", symbol)
        if filters.get("status") != "TRADING" or filters.get("contractType") != "PERPETUAL":
            raise SkipEntry("whale perp unavailable")
        tick = _positive(filters.get("tickSize"))
        mark = _positive(self._call("mark_price", "ok", "mark", symbol).get("markPrice"))
        plan = self._call("set_margin_leverage", "paper_ok", "plan", symbol, leverage=1)
        if plan.get("marginType") != "ISOLATED" or plan.get("leverage") != 1:
            raise SkipEntry("invalid whale margin plan")
        return WhalePrepared(symbol, _positive(self.usd) / mark, float(mark), "", "", tick)

    def _order(self, trade: dict, closing: bool) -> tuple[float, Decimal]:
        side = "BUY" if closing else "SELL"
        order_id = client_id(trade["id"], "c" if closing else "o")
        size = {"quantity": fmt(_positive(trade["qty"]))} if closing else {"notionalUsd": self.usd}
        fill = self._call("order", "paper_fill", "fill", perp_symbol(trade), side=side, type="MARKET",
                          reduceOnly=closing, newClientOrderId=order_id, **size)
        qty = _positive(fill.get("quantity"))
        if (fill.get("side") != side or fill.get("type") != "MARKET" or fill.get("reduceOnly") is not closing
                or fill.get("newClientOrderId") != order_id or closing and qty != Decimal(size["quantity"])):
            raise SkipEntry("invalid whale fill")
        return float(_positive(fill.get("fillPrice"))), qty

    def fire(self, trade: dict, prep: Prepared, now_ms: int, mark: Mark) -> Fill:
        if not isinstance(prep, WhalePrepared) or prep.symbol != perp_symbol(trade):
            raise SkipEntry("invalid whale preparation")
        mark("order_sent")
        px, qty = self._order(trade, closing=False)
        mark("ack")
        fill = Fill(trade["entry_ms"], px, float(qty))
        mark("fill")
        trigger = stop_price(px, prep.tick)
        stop_id = client_id(trade["id"], "s")
        mark("stop_sent")
        algo = self._call("algo_order", "paper_algo", "algoOrder", prep.symbol, side="BUY", type="STOP_MARKET",
                          quantity=fmt(qty), triggerPrice=fmt(trigger), reduceOnly=True, clientAlgoId=stop_id)
        if (algo.get("side") != "BUY" or algo.get("type") != "STOP_MARKET" or algo.get("reduceOnly") is not True
                or algo.get("workingType") != "MARK_PRICE" or algo.get("clientAlgoId") != stop_id
                or _positive(algo.get("quantity")) != qty or _positive(algo.get("triggerPrice")) != trigger):
            raise SkipEntry("invalid whale protection")
        mark("stop_ack")
        if self.store is not None:
            self.store.update(trade["id"], now_ms, entry_px=fill.px, qty=fill.qty)
        return fill

    def recover(self, trade: dict, now_ms: int) -> Fill:
        return Fill(trade["entry_ms"], float(_positive(trade.get("entry_px"))), float(_positive(trade.get("qty"))))

    def _close_price(self, trade: dict) -> float:
        try:
            px, _ = self._order(trade, closing=True)
            stop_id = client_id(trade["id"], "s")
            cancel = self._call("cancel_algo", "paper_cancel", "cancel", perp_symbol(trade), clientAlgoId=stop_id)
            if cancel.get("clientAlgoId") != stop_id:
                raise SkipEntry("invalid whale cancellation")
            return px
        except SkipEntry as exc:
            raise Upstream(str(exc)) from exc

    def poll_exit(self, trade: dict, now_ms: int) -> Exit | None:
        exit_ = super().poll_exit(trade, now_ms)
        if exit_ and exit_.reason == "time":
            return replace(exit_, px=self._close_price(trade))
        return exit_

    def close(self, trade: dict, now_ms: int, reason: str) -> Exit:
        px = self._close_price(trade)
        try:
            candles = self.market.perp_klines(perp_symbol(trade), trade["entry_ms"], now_ms)
        except Upstream:
            candles = []
        return Exit.paper(now_ms, px, reason, trade["entry_px"], candles)
