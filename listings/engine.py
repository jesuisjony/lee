"""The trade loop. `Engine.run_once` is one pass over every active trade; `tick` runs one pass and
`watch` runs it continuously, so both use the same code.

Each step is re-derived from the stored row and public data, so a second pass, or a pass after a
crash at any point, converges to the same ledger. The `decision` stamp is committed before an
order goes out: a trade still waiting with that stamp is recovered by client id, never re-fired blind.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Callable

from . import core, latency
from .core import HOLD_MIN, MIN, Event, Exit, Fill
from .executors import BinanceError, Executor, LiveRefused, Prepared, SkipEntry, StopFailed, perp_symbol
from .market import Market, Upstream
from .store import ACTIVE, DONE, Store

# Mark vs last is only a slippage proxy if it is read close to the entry minute.
SLIPPAGE_PROXY_MAX_LAG_MS = 10 * MIN
POLL_MS = 1000  # first-KRW-trade probe, per armed event
PREP_REFRESH_MS = 2000  # re-price the prepared order while the entry minute approaches
PREP_MAX_AGE_S = 10.0  # an older prepared order is rebuilt at fire time, off the fast path
EXIT_POLL_MS = 30_000  # open positions; the live time exit is also scheduled at entry + 24 h
RETRY_MS = 5000  # after an upstream error on one trade
QUIET_MS = 1500  # this close to an entry, the loop does nothing else
WARM_MS = 3000  # this long before an entry, sync the clock, which also warms the connection
CLOCK_SYNC_MS = 60_000
CHECKPOINT_MS = 60_000  # SQLite WAL, kept off the commit that marks a decision
REFRESH_MS = 600_000  # exchangeInfo filters
KOREAN_BACKOFF_MS = 10_000  # pause probes to an exchange after its 429 or 418


@dataclass
class Ctx:
    store: Store
    market: Market
    executors: dict[str, Executor]
    entry_executor: str
    now_ms: int
    kill: bool = False
    max_entry_lag_ms: int | None = None
    limits: core.Limits = core.Limits()
    notes: list[str] = field(default_factory=list)
    clock: Callable[[], int] | None = None  # set by watch; tick and tests pin now_ms


def records(payload) -> list[dict]:
    """One record, a list, or {"records": [...]}."""
    if isinstance(payload, dict) and "records" in payload:
        return payload["records"]
    return payload if isinstance(payload, list) else [payload]


def ingest(store: Store, obj: dict, now_ms: int) -> tuple[Event, bool]:
    ev = core.parse_event(obj)
    return ev, store.insert_event(ev, obj, now_ms)


def ingest_records(store: Store, recs: list[dict], received: tuple[float, int] | None = None,
                   min_recv_ms: int = 0) -> dict:
    """Store records and stamp alert_received (the first receipt wins). Idempotent by event id."""
    wall, mono = received or latency.now()
    out = {"new": [], "duplicate": [], "invalid": 0}
    for r in recs:
        try:
            if int(float(r.get("recv_ms") or 0)) < min_recv_ms:
                continue
            ev, new = ingest(store, r, int(wall))
        except (ValueError, TypeError, AttributeError):
            out["invalid"] += 1
            continue
        store.stamp(ev.id, "alert_received", wall, mono)
        out["new" if new else "duplicate"].append(ev.id)
    return out


def _event(t: dict) -> Event:
    return Event(t["id"], t["exchange"], t["event"], t["symbol"], tuple(filter(None, (t["pairs"] or "").split("|"))),
                 t["detected_ms"], t["recv_ms"])


def ledger_pause(done: list[dict], as_of_ms: int, limits: core.Limits) -> str | None:
    return (core.pause_reason([r["net_pct"] for r in done], limits)
            or core.realized_loss_pause(done, as_of_ms, limits))


def entry_block(ctx: Ctx, t: dict, entry_ms: int) -> str | None:
    if ctx.kill:
        return "kill_switch"
    if ctx.max_entry_lag_ms is not None and ctx.now_ms - entry_ms > ctx.max_entry_lag_ms:
        return "entry_window_missed"
    as_of = ctx.now_ms if ctx.entry_executor == "binance" else entry_ms
    done = sorted((r for r in ctx.store.rows(DONE) if r["exit_ms"] <= as_of), key=lambda r: r["exit_ms"])
    paused = ledger_pause(done, as_of, ctx.limits)
    if paused:
        return paused
    open_then = [r for r in ctx.store.rows(("open",) + DONE)
                 if r["id"] != t["id"] and r["entry_ms"] <= as_of and (r["exit_ms"] is None or r["exit_ms"] > as_of)]
    if any(r["symbol"] == t["symbol"] for r in open_then):
        return "duplicate_symbol"
    if len(open_then) >= ctx.limits.max_open:
        return "max_open"
    return None


def finish(ctx: Ctx, t: dict, exit_: Exit) -> dict:
    rates = ctx.market.funding(f"{t['symbol']}USDT", t["entry_ms"], exit_.ms)
    funding = core.funding_pct(rates, t["entry_ms"], exit_.ms)
    gross = core.short_gross_pct(t["entry_px"], exit_.px)
    return ctx.store.update(
        t["id"], ctx.now_ms, state="stopped" if exit_.reason == "stop" else "closed", exit_ms=exit_.ms,
        exit_px=exit_.px, exit_reason=exit_.reason, gross_pct=gross, funding_pct=funding,
        mfe_pct=exit_.mfe_pct, mae_pct=exit_.mae_pct, net_pct=core.net_pct(gross, funding))


class Engine:
    def __init__(self, ctx: Ctx):
        self.ctx = ctx
        self.armed: set[str] = set()
        self.prepared: dict[str, tuple[Prepared, float]] = {}  # trade id -> (order, monotonic s when built)
        self.entries: dict[str, int] = {}  # trade id -> entry minute, for trades that will fire
        self.warmed: set[str] = set()
        self.due: dict[str, int] = {}  # trade id -> next pass that should step it
        self.backoff: dict[str, int] = {}  # Korean exchange -> no probes until
        self.next_sync = self.next_refresh = self.next_checkpoint = 0

    @property
    def ex(self) -> Executor:
        return self.ctx.executors[self.ctx.entry_executor]

    def now(self) -> int:
        if self.ctx.clock:
            self.ctx.now_ms = self.ctx.clock()
        return self.ctx.now_ms

    def stamp(self, tid: str, stage: str) -> None:
        self.ctx.store.stamp(tid, stage, *latency.now())

    def note(self, t: dict, msg: str) -> None:
        self.ctx.notes.append(f"{t['id']} {t['symbol']}: {msg}")

    # the loop ----------------------------------------------------------------------------------

    def run_once(self) -> list[str]:
        self.fire_due()
        if not self.quiet():
            self.housekeeping()
        for t in self.ctx.store.rows(ACTIVE):
            self.fire_due()
            if self.quiet() or self.due.get(t["id"], 0) > self.now():
                continue
            self.advance(self.ctx.store.get(t["id"]))
        self.fire_due()
        return self.ctx.notes

    def next_wake_ms(self) -> int:
        now = self.now()
        soon = [e for e in self.entries.values() if 0 < e - now <= QUIET_MS]
        if soon:  # nothing else runs in the quiet window, so nothing else may wake the loop
            return min(soon)
        times = list(self.due.values()) + [self.next_sync, self.next_refresh, self.next_checkpoint]
        for tid, entry in self.entries.items():
            times.append(entry if tid in self.warmed else entry - WARM_MS)
        return min(times)

    def quiet(self) -> bool:
        now = self.now()
        return any(0 < e - now <= QUIET_MS for e in self.entries.values())

    def housekeeping(self) -> None:
        now = self.now()
        for attr, every, fn in (("next_sync", CLOCK_SYNC_MS, self.ex.sync_clock),
                                ("next_refresh", REFRESH_MS, self.ex.refresh),
                                ("next_checkpoint", CHECKPOINT_MS, self.ctx.store.checkpoint)):
            if now >= getattr(self, attr):
                setattr(self, attr, now + every)
                try:
                    fn()
                except (Upstream, BinanceError) as exc:
                    self.ctx.notes.append(f"{fn.__name__}: {exc}")

    def fire_due(self) -> None:
        for tid, entry in sorted(self.entries.items(), key=lambda kv: kv[1]):
            if tid not in self.warmed and self.now() >= entry - WARM_MS:
                self.warmed.add(tid)
                try:
                    self.ex.sync_clock()
                except (Upstream, BinanceError) as exc:
                    self.ctx.notes.append(f"sync_clock: {exc}")
            if self.now() >= entry:
                del self.entries[tid]
                self.advance(self.ctx.store.get(tid))

    def advance(self, t: dict) -> dict:
        tid = t["id"]
        try:
            while t["state"] in STEPS:
                new = STEPS[t["state"]](self, t)
                if new["state"] == t["state"]:
                    break
                self.note(new, f"{t['state']} -> {new['state']}" + (f" ({new['reason']})" if new["reason"] else ""))
                t = new
            self.due[tid] = self.schedule(t)
        except (Upstream, BinanceError, LiveRefused) as exc:
            self.note(t, f"{exc} (state kept: {t['state']})")
            self.due[tid] = self.now() + RETRY_MS
        if t["state"] not in ACTIVE:
            for d in (self.due, self.entries, self.prepared):
                d.pop(tid, None)
        return t

    def schedule(self, t: dict) -> int:
        now = self.now()
        if t["state"] == "open":
            return min(now + EXIT_POLL_MS, max(now + 1, t["entry_ms"] + HOLD_MIN * MIN))
        if t["state"] == "waiting_first_krw_trade" and t["entry_ms"] is not None:
            return now + PREP_REFRESH_MS
        return now + POLL_MS

    # steps -------------------------------------------------------------------------------------

    def skip(self, t: dict, reason: str) -> dict:
        return self.ctx.store.update(t["id"], self.ctx.now_ms, state="skipped", reason=reason)

    def listing_block(self, t: dict) -> str | None:
        ev = _event(t)
        reason = core.notice_reason(json.loads(t["raw"] or "{}")) or core.screen(ev)
        if reason:
            return reason
        if self.ctx.store.recent_old_symbol(ev.symbol, ev.recv_ms, self.ctx.limits.relisting_lookback_min * MIN):
            return "relisting"
        for other in self.ctx.store.rows(ACTIVE):
            if other["symbol"] != ev.symbol or other["id"] == ev.id:
                continue
            if other["state"] == "open" or self.ctx.store.has_stage(other["id"], "decision"):
                return "duplicate_symbol"
            if other["state"] == t["state"] and (other["recv_ms"], other["id"]) < (ev.recv_ms, ev.id):
                return "duplicate_symbol"
            if t["state"] == "pending" and other["state"] == "waiting_first_krw_trade":
                return "duplicate_symbol"
        return None

    def step_pending(self, t: dict) -> dict:
        ev = _event(t)
        reason = self.listing_block(t) or core.perp_skip(self.ctx.market.perp_status(), ev.symbol)
        if reason:
            return self.skip(t, reason)
        return self.ctx.store.update(t["id"], self.ctx.now_ms, state="waiting_first_krw_trade", market=core.krw_market(ev))

    def prepare(self, t: dict) -> None:
        """Build the order arguments ahead of time. A skip found here is only a forecast: the
        entry decides with a fresh prepare if this one is missing or stale."""
        try:
            self.prepared[t["id"]] = (self.ex.prepare(t), time.monotonic())
        except (SkipEntry, Upstream, BinanceError) as exc:
            self.prepared.pop(t["id"], None)
            if not isinstance(exc, SkipEntry):
                self.note(t, f"prepare: {exc}")

    def step_waiting(self, t: dict) -> dict:
        ctx, now, tid = self.ctx, self.now(), t["id"]
        if tid not in self.armed:
            if not ctx.store.has_stage(tid, "decision"):
                reason = self.listing_block(t)
                if reason:
                    return self.skip(t, reason)
            self.ex.arm(t)
            self.armed.add(tid)
            self.stamp(tid, "armed")
            self.prepare(t)
        if t["entry_ms"] is None:
            t = self.find_first_trade(t)
            if t["state"] != "waiting_first_krw_trade" or t["entry_ms"] is None:
                return t
        entry_ms = t["entry_ms"]
        if now < entry_ms:
            self.entries[tid] = entry_ms
            built = self.prepared.get(tid)
            if built is None or time.monotonic() - built[1] >= PREP_REFRESH_MS / 1000:
                self.prepare(t)
            return t
        self.entries.pop(tid, None)
        if ctx.store.has_stage(tid, "decision"):
            try:
                fill = self.ex.recover(t, now)
            except StopFailed as exc:
                self.note(t, str(exc))
                return finish(ctx, self.opened(t, exc.fill, proxy=False), exc.exit)
            except SkipEntry as exc:
                return self.skip(t, str(exc))
            if fill:
                return self.opened(t, fill)
        blocked = entry_block(ctx, t, entry_ms)
        if blocked:
            return self.skip(t, blocked)
        built = self.prepared.pop(tid, None)
        try:
            prep = built[0] if built and time.monotonic() - built[1] <= PREP_MAX_AGE_S else self.ex.prepare(t)
        except SkipEntry as exc:
            return self.skip(t, str(exc))
        return self.fire(t, prep)

    def find_first_trade(self, t: dict) -> dict:
        now, exch = self.now(), t["exchange"]
        deadline = t["recv_ms"] + core.FIRST_TRADE_TIMEOUT_MS
        floor = t["detected_ms"] - core.FIRST_TRADE_LOOKBACK_MS
        if self.backoff.get(exch, 0) > now:
            return t
        try:
            traded = self.ctx.market.korean_traded_since(exch, t["market"], floor)
        except Upstream as exc:
            if exc.status in (418, 429):
                self.backoff[exch] = now + KOREAN_BACKOFF_MS
            raise
        if not traded:
            return self.skip(t, "first_krw_trade_timeout") if now > deadline else t
        self.stamp(t["id"], "first_krw_trade_seen")
        candles = self.ctx.market.korean_candles(exch, t["market"], floor, min(now, deadline))
        first = core.first_trade_ms(candles, t["detected_ms"])
        if first is None or first > deadline:
            return self.skip(t, "first_krw_trade_timeout") if first is not None or now > deadline else t
        anchor = core.anchor_ms(exch, first, t["recv_ms"])
        return self.ctx.store.update(t["id"], now, first_trade_ms=first, anchor_ms=anchor,
                                     entry_ms=core.entry_minute(anchor))

    def fire(self, t: dict, prep: Prepared) -> dict:
        rec = latency.Recorder()
        rec("decision")
        self.ctx.store.stamp(t["id"], *rec.stamps[0])  # the crash marker: committed before the order
        try:
            fill = self.ex.fire(t, prep, self.ctx.now_ms, rec)
        except StopFailed as exc:
            self.note(t, str(exc))
            return finish(self.ctx, self.opened(t, exc.fill, proxy=False), exc.exit)
        except SkipEntry as exc:
            return self.skip(t, str(exc))
        finally:
            for s in rec.stamps[1:]:
                self.ctx.store.stamp(t["id"], *s)
        return self.opened(t, fill)

    def opened(self, t: dict, fill: Fill, proxy: bool = True) -> dict:
        now = self.now()
        lag = now - t["entry_ms"]
        mark = last = None
        if proxy and lag <= SLIPPAGE_PROXY_MAX_LAG_MS:
            try:
                mark, last = self.ctx.market.mark_and_last(perp_symbol(t))
            except Upstream:
                pass
        return self.ctx.store.update(
            t["id"], now, state="open", executor=self.ctx.entry_executor, entry_ms=fill.ms, entry_px=fill.px,
            qty=fill.qty, mark_px=mark, last_px=last, slippage_proxy_pct=(last / mark - 1) * 100 if mark else None,
            entry_lag_s=lag / 1000)

    def step_open(self, t: dict) -> dict:
        ex = self.ctx.executors.get(t["executor"])
        if ex is None:
            self.note(t, f"open on '{t['executor']}', not managed by this process "
                         f"(run with --executor {t['executor']}); its exchange-side stop stays in place")
            return t
        exit_ = ex.poll_exit(t, self.now())
        return finish(self.ctx, t, exit_) if exit_ else t


STEPS = {"pending": Engine.step_pending, "waiting_first_krw_trade": Engine.step_waiting, "open": Engine.step_open}


def tick(ctx: Ctx) -> list[str]:
    """One pass of the watch loop."""
    return Engine(ctx).run_once()


def flatten_all(ctx: Ctx) -> list[str]:
    for t in ctx.store.rows(("open",)):
        ex = ctx.executors.get(t["executor"])
        if ex is None:
            ctx.notes.append(f"{t['id']} {t['symbol']}: open on '{t['executor']}', rerun with --executor {t['executor']}")
            continue
        finish(ctx, t, ex.close(t, ctx.now_ms, "flatten"))
        ctx.notes.append(f"{t['id']} {t['symbol']}: flattened")
    return ctx.notes


def report(store: Store, executor: str | None = None, limits: core.Limits = core.Limits()) -> dict:
    done = sorted((r for r in store.rows(DONE) if executor in (None, r["executor"])), key=lambda r: r["exit_ms"])
    nets = [r["net_pct"] for r in done]
    counts: dict[str, int] = {}
    for r in store.rows():
        key = r["state"] if r["state"] != "skipped" else f"skipped:{r['reason']}"
        counts[key] = counts.get(key, 0) + 1
    return {
        "summary": core.summarize(nets),
        "gates": [g.__dict__ for g in core.gates(nets, limits)],
        "paused": ledger_pause(done, time.time_ns() // 1_000_000, limits),
        "counts": counts,
        "trades": done,
        "open": store.rows(("open",)),
    }
