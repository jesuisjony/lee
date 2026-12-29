"""python3 -m listings {watch,ingest,backfill,tick,flatten-all,report,latency,bench}

Exit codes: 0 ok, 1 bad input or refused config, 2 upstream unavailable.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import queue
import signal
import sys
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from . import bench, core, daemon, engine, latency
from .core import MIN
from .engine import ingest_records, records
from .executors import BinanceError, BinanceFuturesExecutor, LiveRefused, PaperExecutor, hard_caps
from .market import Market, Upstream, http_json
from .store import Store, state_dir
from .whale import WhalePaperExecutor

EXIT_OK, EXIT_INPUT, EXIT_UPSTREAM = 0, 1, 2
BACKFILL_PAGE = 1000


def kill_switch(env, directory) -> bool:
    return env.get("LISTINGS_KILL") == "1" or (directory / "KILL").exists()


@contextmanager
def loop_lock(directory: Path):
    """One trading loop per state dir: watch, tick and flatten-all exclude each other."""
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / "loop.lock", "w") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise LiveRefused(f"another watch, tick or flatten-all holds {directory / 'loop.lock'}") from None
        yield


def parse_since(value: str) -> tuple[int, int]:
    """'123' means records after id 123. A date means every record received on or after it."""
    if value.isdigit():
        return int(value), 0
    day = datetime.fromisoformat(value)
    day = day if day.tzinfo else day.replace(tzinfo=timezone.utc)
    return 0, int(day.timestamp() * 1000)


def backfill(store: Store, since: str, env) -> dict:
    base, token_file = env.get("LISTINGS_WORKER_URL"), env.get("LISTINGS_WORKER_TOKEN_FILE")
    if not base or not token_file:
        raise LiveRefused("set LISTINGS_WORKER_URL and LISTINGS_WORKER_TOKEN_FILE")
    with open(token_file) as fh:
        token = fh.read().strip()
    cursor, min_recv = parse_since(since)
    totals = {"new": 0, "duplicate": 0, "invalid": 0}
    while True:
        try:
            page = records(http_json(f"{base.rstrip('/')}/read?since={cursor}&limit={BACKFILL_PAGE}",
                                     headers={"Authorization": f"Bearer {token}"}))
        except Upstream as exc:
            raise Upstream(f"worker /read failed (HTTP {exc.status})", exc.status) from None
        res = ingest_records(store, page, min_recv_ms=min_recv)
        totals["new"] += len(res["new"])
        totals["duplicate"] += len(res["duplicate"])
        totals["invalid"] += res["invalid"]
        if len(page) < BACKFILL_PAGE:
            return totals
        cursor = max(int(r["id"]) for r in page)


def build_executors(market: Market, choice: str, env, store: Store | None = None) -> dict:
    """Paper is always present, so paper positions keep being managed next to a live run."""
    command = env.get("LISTINGS_WHALE_COMMAND", "").strip()
    live = BinanceFuturesExecutor(env) if choice == "binance" else None
    usd = hard_caps(env)[0]
    paper = WhalePaperExecutor(market, command, usd=usd, store=store) if command else PaperExecutor(market, usd=usd)
    executors = {"paper": paper}
    if live is not None:
        executors["binance"] = live
    return executors


def _fmt(v, nd=2):
    return "-" if v is None else f"{v:.{nd}f}"


def _utc(ms):
    return "-" if ms is None else datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")


def format_report(rep: dict) -> str:
    lines = ["id     exchange sym     exec    entry(UTC)        entry_px     exit_px      exit     gross"
             "    MFE%    MAE%  funding%    net  slip_proxy"]
    for t in rep["trades"]:
        lines.append(f"{t['id']:<6} {t['exchange']:<8} {t['symbol']:<7} {t['executor']:<7} {_utc(t['entry_ms']):<17} "
                     f"{t['entry_px']:<12.6g} {t['exit_px']:<12.6g} {t['exit_reason']:<6} {_fmt(t['gross_pct']):>7} "
                     f"{_fmt(t['mfe_pct']):>7} {_fmt(t['mae_pct']):>7} {_fmt(t['funding_pct'], 3):>9} "
                     f"{_fmt(t['net_pct']):>6} {_fmt(t['slippage_proxy_pct'], 3):>11}")
    for t in rep["open"]:
        lines.append(f"{t['id']:<6} {t['exchange']:<8} {t['symbol']:<7} {t['executor']:<7} {_utc(t['entry_ms']):<17} "
                     f"{t['entry_px']:<12.6g} OPEN")
    s = rep["summary"]
    lines += ["", f"n={s['n']} wins={s['wins']} win_rate={_fmt(s['win_rate_pct'], 1)}% median_net={_fmt(s['median_net_pct'])}% "
                  f"mean_net={_fmt(s['mean_net_pct'])}% total={_fmt(s['total_net_pts'])} pts "
                  f"(net = gross - 0.6 + funding)", "", "Go-live gates:"]
    for g in rep["gates"]:
        lines.append(f"  {'PASS' if g['passed'] else 'FAIL'}  {g['name']:<20} {_fmt(g['value'])}  (rule {g['rule']})")
    lines += ["", f"paused: {rep['paused'] or 'no'}", "states: " + ", ".join(f"{k}={v}" for k, v in sorted(rep["counts"].items()))]
    return "\n".join(lines)


def build_ctx(store: Store, choice: str, env, directory: Path) -> engine.Ctx:
    market = Market()
    executors = build_executors(market, choice, env, store)
    return engine.Ctx(store, market, executors, choice, executors[choice].now_ms(), kill=kill_switch(env, directory),
                      limits=core.Limits.from_env(env),
                      max_entry_lag_ms=int(float(env.get("LISTINGS_MAX_ENTRY_LAG_MIN", 10)) * MIN)
                      if choice == "binance" else None)


def watch(store: Store, args, env, directory: Path) -> None:
    ctx = build_ctx(store, args.executor, env, directory)
    ctx.clock = ctx.executors[args.executor].now_ms
    inbox: queue.Queue = queue.Queue()
    drop = args.drop_dir or env.get("LISTINGS_DROP_DIR")
    drop_dir = Path(drop) if drop else None
    if drop_dir:
        drop_dir.mkdir(parents=True, exist_ok=True)
    server = None
    if args.port != 0:
        server = daemon.ingest_server(inbox, args.port, env.get("LISTINGS_INGEST_SECRET") or None)
        threading.Thread(target=server.serve_forever, daemon=True).start()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    daemon.log_line(f"watch: executor={args.executor} ingest={'http://127.0.0.1:%d/ingest' % args.port if server else 'off'}"
                    f" secret={'on' if env.get('LISTINGS_INGEST_SECRET') else 'off'} drop_dir={drop_dir or 'off'}"
                    f" state={directory}")
    try:
        daemon.Watcher(engine.Engine(ctx), inbox, drop_dir, kill=lambda: kill_switch(env, directory)).run(stop)
    finally:
        if server:
            server.shutdown()
        daemon.log_line("watch: stopped")


def main(argv=None, env=None) -> int:
    env = os.environ if env is None else env
    ap = argparse.ArgumentParser(prog="python3 -m listings", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("watch", help="run the trade loop: ingest, first-trade polling, entries, stops, exits")
    p.add_argument("--executor", choices=("paper", "binance"), default="paper")
    p.add_argument("--port", type=int, default=int(env.get("LISTINGS_INGEST_PORT") or daemon.DEFAULT_PORT),
                   help="loopback ingest port; 0 turns HTTP ingest off")
    p.add_argument("--drop-dir", help="directory of *.json events (default $LISTINGS_DROP_DIR)")
    p = sub.add_parser("ingest", help="store CoinSentry/Worker event JSON (stdin or --file); idempotent by id")
    p.add_argument("--file")
    p = sub.add_parser("backfill", help="pull Worker /read records since an id or a date")
    p.add_argument("--since", required=True)
    for name in ("tick", "flatten-all"):
        p = sub.add_parser(name, help="one pass of the watch loop" if name == "tick" else "close every open position now")
        p.add_argument("--executor", choices=("paper", "binance"), default="paper")
    p = sub.add_parser("report", help="per-event ledger and go-live gates")
    p.add_argument("--json", action="store_true")
    p.add_argument("--executor", choices=("paper", "binance"))
    p = sub.add_parser("latency", help="per-event stage timings and p50/p95/max")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("bench", help="time decision->order_sent against a loopback mock of Binance fapi")
    p.add_argument("--runs", type=int, default=200)
    p.add_argument("--delay-ms", type=float, default=2.0)
    p.add_argument("--executor", choices=("paper", "binance"), default="binance")
    args = ap.parse_args(argv)

    if args.cmd == "bench":
        print(bench.format_result(bench.run(args.runs, args.delay_ms, args.executor)))
        return EXIT_OK
    directory = state_dir(env)
    store = Store.open(directory)
    try:
        if args.cmd == "ingest":
            fh = open(args.file) if args.file else sys.stdin
            with fh:
                payload = json.load(fh)
            print(json.dumps(ingest_records(store, records(payload))))
        elif args.cmd == "backfill":
            print(json.dumps(backfill(store, args.since, env)))
        elif args.cmd == "watch":
            with loop_lock(directory):
                watch(store, args, env, directory)
        elif args.cmd in ("tick", "flatten-all"):
            with loop_lock(directory):
                ctx = build_ctx(store, args.executor, env, directory)
                notes = engine.tick(ctx) if args.cmd == "tick" else engine.flatten_all(ctx)
            for n in notes:
                print(n)
            counts = engine.report(store)["counts"]
            print(json.dumps({"kill_switch": ctx.kill, "executor": args.executor, "states": counts}))
        elif args.cmd == "latency":
            rep = latency.report(store.stamps())
            print(json.dumps(rep, indent=1) if args.json else latency.format_report(rep))
        else:
            rep = engine.report(store, args.executor, core.Limits.from_env(env))
            print(json.dumps(rep, default=str, indent=1) if args.json else format_report(rep))
    except (LiveRefused, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_INPUT
    except (Upstream, BinanceError) as exc:
        print(f"upstream: {exc}", file=sys.stderr)
        return EXIT_UPSTREAM
    finally:
        store.close()
    return EXIT_OK
