"""Pure strategy logic: event parsing, entry anchor, short exit, P&L, pause rule, go-live gates.

Every rule here mirrors the study playbook (see research/) so that replay reproduces it:
  anchor and entry   11_run.py cands()/work()
  exit               pb_lib.short_sim()
  funding            pb_lib.fund_sum()
  net                15_final_numbers.py (gross - 0.6 + funding)
"""

from __future__ import annotations

import json
import math
import re
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import NamedTuple
from zoneinfo import ZoneInfo

ART = ZoneInfo("America/Argentina/Buenos_Aires")

MIN = 60_000
HOUR = 60 * MIN
COST_PCT = 0.6
STOP_PCT = 20.0
HOLD_MIN = 1440
FIRST_TRADE_TIMEOUT_MS = 6 * HOUR
# 11_run.py looks for the first 1m candle at or after detected - 10m - 1m.
FIRST_TRADE_LOOKBACK_MS = 11 * MIN
# Use the last closed candle as the time exit if the candle at +24h never prints.
MISSING_EXIT_CANDLE_GRACE_MS = HOUR
KOREAN = ("Upbit", "Bithumb")


def _num(env, name: str, cast, default):
    raw = env.get(name)
    return default if raw in (None, "") else cast(raw)


@dataclass(frozen=True)
class Limits:
    """Risk limits and go-live gates. Nothing here is a production value: the defaults are neutral
    placeholders, and a deployment sets its own through LISTINGS_* env vars. A go-live gate that is
    not configured never passes."""

    max_open: int = 1
    pause_loss_streak: int = 3
    pause_drawdown_pts: float = 10.0
    pause_daily_loss_usd: float | None = None
    pause_weekly_loss_usd: float | None = None
    gate_min_n: int | None = None
    gate_median_net_pct: float | None = None
    gate_win_rate_pct: float | None = None
    gate_max_best_share_pct: float | None = None
    relisting_lookback_min: int = HOLD_MIN

    @classmethod
    def from_env(cls, env, *, strict: bool = False) -> "Limits":
        def risk(name, cast, default=None):
            try:
                value = cast(env.get(name, ""))
                if value > 0 and math.isfinite(value):
                    return value
            except (TypeError, ValueError, OverflowError):
                pass
            if strict:
                raise ValueError(f"{name} must be a positive finite {cast.__name__}")
            return default

        d = cls()
        return cls(
            relisting_lookback_min=_num(env, "LISTINGS_RELISTING_LOOKBACK_MIN", int, d.relisting_lookback_min),
            max_open=risk("LISTINGS_MAX_OPEN", int, d.max_open),
            pause_loss_streak=risk("LISTINGS_PAUSE_LOSS_STREAK", int, d.pause_loss_streak),
            pause_drawdown_pts=risk("LISTINGS_PAUSE_DRAWDOWN_PTS", float, d.pause_drawdown_pts),
            pause_daily_loss_usd=risk("LISTINGS_PAUSE_DAILY_LOSS_USD", float),
            pause_weekly_loss_usd=risk("LISTINGS_PAUSE_WEEKLY_LOSS_USD", float),
            gate_min_n=_num(env, "LISTINGS_GATE_MIN_N", int, d.gate_min_n),
            gate_median_net_pct=_num(env, "LISTINGS_GATE_MEDIAN_NET_PCT", float, d.gate_median_net_pct),
            gate_win_rate_pct=_num(env, "LISTINGS_GATE_WIN_RATE_PCT", float, d.gate_win_rate_pct),
            gate_max_best_share_pct=_num(env, "LISTINGS_GATE_MAX_BEST_SHARE_PCT", float, d.gate_max_best_share_pct),
        )


class Candle(NamedTuple):
    t: int
    o: float
    h: float
    l: float  # noqa: E741
    c: float
    v: float


@dataclass(frozen=True)
class Event:
    id: str
    exchange: str | None
    event: str | None
    symbol: str | None
    pairs: tuple[str, ...]
    detected_ms: int
    recv_ms: int


@dataclass(frozen=True)
class Fill:
    ms: int
    px: float
    qty: float


@dataclass(frozen=True)
class Exit:
    ms: int
    px: float
    reason: str  # time | stop | flatten
    mfe_pct: float | None = None
    mae_pct: float | None = None

    @classmethod
    def paper(cls, ms: int, px: float, reason: str, entry_px: float, candles: list[Candle]) -> "Exit":
        if not candles:
            return cls(ms, px, reason)
        low = high = entry_px
        for candle in candles:
            if candle.t <= ms:
                low = min(low, candle.l)
                high = max(high, candle.h)
        return cls(ms, px, reason, short_gross_pct(entry_px, low), -short_gross_pct(entry_px, high))


def _body(obj: dict) -> dict | None:
    body = obj.get("body")
    if isinstance(body, str):
        try:
            body = json.loads(body or "{}")
        except ValueError:
            body = {}
    return body if isinstance(body, dict) else None


def notice_reason(raw: dict) -> str | None:
    body = _body(raw) or {}
    fields = ("event", "title", "notice", "noticeTitle", "notice_title", "announcement", "description",
              "message", "type", "marketType", "market_type", "category")
    for source in (raw, body, body.get("listing") or {}):
        if any(source.get(k) is True for k in ("tokenSwap", "token_swap", "isTokenSwap", "rebranding", "isRebranding")):
            return "token_swap"
        for field in fields:
            value = source.get(field)
            if isinstance(value, dict):
                value = value.get("title")
            if not isinstance(value, str):
                continue
            text = re.sub(r"[_-]+", " ", value.lower())
            if re.search(r"\b(?:token|ticker|coin)\s*swap\b|\brebrand(?:ing|ed)?\b|토큰\s*스왑|리브랜딩", text):
                return "token_swap"
            if re.search(r"\binvestment\s+caution\b|\bdelist(?:ing|ed)?\b|투자\s*유의|거래\s*지원\s*종료", text):
                return "non_listing_event"
            if re.search(r"\b(?:futures|perpetual)\b|선물", text) and not re.search(r"\bspot\b|현물", text):
                return "non_listing_event"
            if re.search(r"\b(?:btc|usdt)\s*(?:only|market|마켓)", text) and not re.search(r"\bkrw\b|원화", text):
                return "no_krw_pair"
    return None


def parse_event(obj: dict) -> Event:
    """Accept a Worker /read record ({id, recv_ms, body: json}) or a flat CoinSentry row."""
    if not isinstance(obj, dict) or obj.get("id") in (None, ""):
        raise ValueError("event needs an id")
    body = _body(obj)
    if body is not None:
        listing = body.get("listing") or {}
        flat = {
            "event": body.get("event"),
            "exchange": listing.get("exchange"),
            "symbol": listing.get("baseAssetSymbol"),
            "pairs": listing.get("pairSymbols") or [],
            "detected_ms": listing.get("detectedAtMs"),
        }
    else:
        flat = obj
    recv = obj.get("recv_ms") or obj.get("received_ms")
    if recv in (None, ""):
        raise ValueError("event needs recv_ms")
    pairs = flat.get("pairs") or []
    if isinstance(pairs, str):
        pairs = [p for p in pairs.split("|") if p]
    detected = flat.get("detected_ms") or flat.get("detectedAtMs")
    return Event(
        id=str(obj["id"]),
        exchange=flat.get("exchange") or None,
        event=flat.get("event") or None,
        symbol=(flat.get("symbol") or "").upper() or None,
        pairs=tuple(pairs),
        detected_ms=int(float(detected)) if detected not in (None, "") else int(float(recv)),
        recv_ms=int(float(recv)),
    )


def krw_market(ev: Event) -> str | None:
    if ev.exchange == "Bithumb" and not ev.pairs:
        return f"KRW-{ev.symbol}"
    if ev.exchange in KOREAN and f"KRW-{ev.symbol}" in ev.pairs:
        return f"KRW-{ev.symbol}"
    return None


def screen(ev: Event) -> str | None:
    """Skip reason decidable from the event alone, or None if it may trade."""
    if ev.event != "listing_live" or not ev.symbol:
        return "non_listing_event"
    if ev.exchange not in KOREAN:
        return "not_korean_exchange"
    if ev.symbol.endswith("_OLD"):
        return "relisting"
    if krw_market(ev) is None:
        return "no_krw_pair"
    return None


def perp_skip(perp_status: dict[str, str], symbol: str) -> str | None:
    status = perp_status.get(f"{symbol}USDT")
    if status is None:
        return "no_perp"
    if status != "TRADING":
        return "not_trading"
    return None


def first_trade_ms(candles: list[Candle], detected_ms: int) -> int | None:
    floor = detected_ms - FIRST_TRADE_LOOKBACK_MS
    traded = [c.t for c in candles if c.t >= floor and c.v > 0]
    return min(traded) if traded else None


def anchor_ms(exchange: str, first_trade: int, recv_ms: int) -> int:
    """Upbit alerts fire before the open, so the open is the first trade (never earlier than a
    minute before the alert). Bithumb alerts fire at the open."""
    if exchange == "Upbit":
        return max(first_trade, recv_ms - MIN)
    return min(first_trade, recv_ms)


def entry_minute(anchor: int) -> int:
    """Open of the 2nd minute after the anchor minute."""
    return anchor // MIN * MIN + 2 * MIN


def simulate_exit(candles: list[Candle], entry_ms: int, entry_px: float, now_ms: int,
                  stop_pct: float = STOP_PCT, hold_min: int = HOLD_MIN,
                  mark_highs: dict[int, float] | None = None) -> Exit | None:
    tend = entry_ms + hold_min * MIN
    closed = sorted((c for c in candles if entry_ms <= c.t <= tend and c.t + MIN <= now_ms), key=lambda c: c.t)
    level = entry_px * (1 + stop_pct / 100)
    highs = mark_highs or {}
    for c in closed:
        if highs.get(c.t, c.h) >= level:
            return Exit.paper(c.t, max(level, c.c), "stop", entry_px, closed)
    if closed and (closed[-1].t == tend or now_ms >= tend + MIN + MISSING_EXIT_CANDLE_GRACE_MS):
        return Exit.paper(closed[-1].t, closed[-1].c, "time", entry_px, closed)
    return None


def short_gross_pct(entry_px: float, exit_px: float) -> float:
    return -(exit_px / entry_px - 1) * 100


def funding_pct(rates: list[tuple[int, float]], start_ms: int, end_ms: int) -> float:
    """Funding a short receives, in % of notional. A positive rate means longs pay shorts."""
    return sum(r for t, r in rates if start_ms < t <= end_ms) * 100


def net_pct(gross: float, funding: float, cost: float = COST_PCT) -> float:
    return gross - cost + funding


def pause_reason(nets_by_exit: list[float], limits: Limits = Limits()) -> str | None:
    """nets_by_exit: net % of closed trades in exit order."""
    streak = limits.pause_loss_streak
    tail = nets_by_exit[-streak:] if streak > 0 else []
    if streak > 0 and len(tail) == streak and all(n < 0 for n in tail):
        return "paused_loss_streak"
    if nets_by_exit and sum(nets_by_exit) <= -abs(limits.pause_drawdown_pts):
        return "paused_drawdown"
    return None


def realized_loss_pause(done_by_exit: list[dict], as_of_ms: int, limits: Limits) -> str | None:
    if limits.pause_daily_loss_usd is None and limits.pause_weekly_loss_usd is None:
        return None
    today = datetime.fromtimestamp(as_of_ms / 1000, ART).date()
    start = today - timedelta(days=today.weekday()) if limits.pause_weekly_loss_usd else today
    daily_floor = -Decimal(str(limits.pause_daily_loss_usd)) if limits.pause_daily_loss_usd else None
    weekly_floor = -Decimal(str(limits.pause_weekly_loss_usd)) if limits.pause_weekly_loss_usd else None
    daily = weekly = Decimal(0)
    for trade in done_by_exit:
        day = datetime.fromtimestamp(trade["exit_ms"] / 1000, ART).date()
        if day < start or trade["exit_ms"] > as_of_ms:
            continue
        notional = Decimal(str(trade["qty"])) * Decimal(str(trade["entry_px"]))
        pnl = notional * Decimal(str(trade["net_pct"])) / 100
        weekly += pnl
        if weekly_floor is not None and weekly <= weekly_floor:
            return "paused_weekly_loss"
        if day == today:
            daily += pnl
            if daily_floor is not None and daily <= daily_floor:
                return "paused_daily_loss"
    return None


@dataclass(frozen=True)
class Gate:
    name: str
    value: float | None
    rule: str
    passed: bool


def summarize(nets: list[float]) -> dict:
    n = len(nets)
    ordered = sorted(nets)
    total = sum(nets)
    return {
        "n": n,
        "wins": sum(1 for x in nets if x > 0),
        "win_rate_pct": 100 * sum(1 for x in nets if x > 0) / n if n else None,
        "median_net_pct": statistics.median(nets) if n else None,
        "mean_net_pct": statistics.mean(nets) if n else None,
        "median_ex_best_pct": statistics.median(ordered[:-1]) if n > 1 else None,
        "total_net_pts": total,
        "best_share_pct": 100 * ordered[-1] / total if n and total > 0 else None,
        "worst_pct": ordered[0] if n else None,
    }


def gates(nets: list[float], limits: Limits = Limits()) -> list[Gate]:
    s = summarize(nets)

    def check(name, value, rule, threshold, test):
        if threshold is None:
            return Gate(name, value, "unset", False)
        return Gate(name, value, rule.format(threshold), value is not None and test(value, threshold))

    return [
        check("n", s["n"], ">= {:g}", limits.gate_min_n, lambda v, t: v >= t),
        check("median_net", s["median_net_pct"], ">= {:g}%", limits.gate_median_net_pct, lambda v, t: v >= t),
        check("win_rate", s["win_rate_pct"], ">= {:g}%", limits.gate_win_rate_pct, lambda v, t: v >= t),
        Gate("median_ex_best", s["median_ex_best_pct"], "> 0",
             s["median_ex_best_pct"] is not None and s["median_ex_best_pct"] > 0),
        check("best_share_of_total", s["best_share_pct"], "<= {:g}% of total net", limits.gate_max_best_share_pct,
              lambda v, t: v <= t),
    ]
