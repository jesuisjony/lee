"""SQLite ledger: one row per CoinSentry event carrying its trade state, plus per-stage latency stamps.

Only the daemon's loop thread writes while `watch` runs. CLI `ingest` and `report` may run next to it:
WAL mode lets them read and write without blocking the loop for long."""

from __future__ import annotations

import json
import math
import os
import sqlite3
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

from . import core, latency
from .core import Event

STATES = ("pending", "waiting_first_krw_trade", "open", "closed", "stopped", "skipped")
ACTIVE = ("pending", "waiting_first_krw_trade", "open")
DONE = ("closed", "stopped")

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS trades (
  id TEXT PRIMARY KEY,
  exchange TEXT, event TEXT, symbol TEXT, pairs TEXT,
  detected_ms INTEGER NOT NULL, recv_ms INTEGER NOT NULL, raw TEXT, ingested_ms INTEGER,
  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ({",".join(repr(s) for s in STATES)})),
  reason TEXT,
  market TEXT, first_trade_ms INTEGER, anchor_ms INTEGER, entry_ms INTEGER,
  executor TEXT, entry_px REAL, qty REAL,
  mark_px REAL, last_px REAL, slippage_proxy_pct REAL, entry_lag_s REAL,
  exit_ms INTEGER, exit_px REAL, exit_reason TEXT,
  gross_pct REAL, funding_pct REAL, net_pct REAL,
  updated_ms INTEGER, mfe_pct REAL, mae_pct REAL
);
CREATE TABLE IF NOT EXISTS latency (
  trade_id TEXT NOT NULL, stage TEXT NOT NULL, wall_ms REAL NOT NULL, mono_ns INTEGER NOT NULL, run TEXT NOT NULL,
  PRIMARY KEY (trade_id, stage)
);
"""


def state_dir(env=os.environ) -> Path:
    return Path(env.get("LISTINGS_STATE_DIR") or "./state")


class Store:
    def __init__(self, path: Path | str):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), timeout=5)
        self.db.row_factory = sqlite3.Row
        # WAL with synchronous=NORMAL survives a process crash and keeps a commit off fsync, which
        # matters because the decision stamp is committed between the decision and the order.
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        # An automatic checkpoint runs inside whichever commit crosses the page limit, which can be
        # the decision stamp (measured: 4 to 21 ms). The engine checkpoints between entries instead;
        # SQLite also checkpoints when the last connection closes.
        self.db.execute("PRAGMA wal_autocheckpoint=0")
        self.db.executescript(SCHEMA)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in self.db.execute("PRAGMA table_info(trades)")}
            for column in ("mfe_pct", "mae_pct", "funding_pct"):
                if column not in columns:
                    self.db.execute(f"ALTER TABLE trades ADD COLUMN {column} REAL")

    @classmethod
    def open(cls, directory: Path) -> "Store":
        return cls(directory / "listings.sqlite3")

    def insert_event(self, ev: Event, raw: dict, now_ms: int) -> bool:
        cur = self.db.execute(
            "INSERT OR IGNORE INTO trades (id, exchange, event, symbol, pairs, detected_ms, recv_ms, raw, ingested_ms, updated_ms)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (ev.id, ev.exchange, ev.event, ev.symbol, "|".join(ev.pairs), ev.detected_ms, ev.recv_ms,
             json.dumps(raw, sort_keys=True), now_ms, now_ms))
        self.db.commit()
        return cur.rowcount == 1

    def rows(self, states: tuple[str, ...] = STATES) -> list[dict]:
        q = f"SELECT * FROM trades WHERE state IN ({','.join('?' * len(states))}) ORDER BY recv_ms, id"
        return [dict(r) for r in self.db.execute(q, states)]

    def readiness_report(self, candidate: str, start: date, expected_ids: list[str], blocked_id: str,
                         recovered_id: str, *, as_of: date, limits: core.Limits = core.Limits()) -> dict:
        day_ms = 24 * core.HOUR
        epoch = date(1970, 1, 1)
        first_ms = (start - epoch).days * day_ms
        cutoff_ms = (as_of - epoch).days * day_ms
        end_ms = first_ms + 7 * day_ms
        counts = Counter(expected_ids)
        duplicates = {tid for tid, count in counts.items() if count > 1}
        query = ("SELECT id, symbol, state, reason, executor, entry_ms, entry_px, qty, exit_ms, net_pct, updated_ms"
                 " FROM trades WHERE id IN (SELECT value FROM json_each(?))")
        rows = {r["id"]: r for r in self.db.execute(query, (json.dumps([*counts, blocked_id]),))}
        gaps = []
        entries = set()
        days = set()
        nets = []
        recovered_ms = None
        for tid in counts:
            row = rows.get(tid)
            if not row or row["executor"] != "paper" or row["state"] not in DONE:
                gaps.append(tid)
                continue
            entry, exit_ms, net = row["entry_ms"], row["exit_ms"], row["net_pct"]
            if (not isinstance(entry, int) or not first_ms <= entry < end_ms
                    or not isinstance(exit_ms, int) or not entry <= exit_ms < cutoff_ms
                    or not isinstance(net, (float, int)) or not math.isfinite(net)):
                gaps.append(tid)
                continue
            key = row["symbol"], entry
            if key in entries:
                duplicates.add(tid)
                continue
            entries.add(key)
            days.add((entry - first_ms) // day_ms)
            nets.append(net)
            if tid == recovered_id:
                recovered_ms = entry

        blocked = rows.get(blocked_id)
        rehearsed = (blocked is not None and blocked["state"] == "skipped" and blocked["reason"] == "kill_switch"
                     and blocked["executor"] in (None, "paper") and blocked["entry_px"] is None and blocked["qty"] is None
                     and isinstance(blocked["updated_ms"], int) and recovered_ms is not None
                     and first_ms <= blocked["updated_ms"] < recovered_ms)
        gates = {gate.name: gate.passed for gate in core.gates(nets, limits)}
        missing = [(start + timedelta(days=i)).isoformat() for i in range(7) if i not in days]
        return {
            "candidate": candidate,
            "expected_ids": list(expected_ids),
            "start": start.isoformat(),
            "as_of": as_of.isoformat(),
            "missing_days": missing,
            "gaps": gaps,
            "duplicates": sorted(duplicates),
            "summary": core.summarize(nets),
            "gates": gates,
            "rehearsal": {"blocked_id": blocked_id, "recovered_id": recovered_id, "passed": rehearsed},
            "can_request_approval": bool(candidate.strip()) and end_ms <= cutoff_ms and rehearsed
                                    and not (missing or gaps or duplicates) and all(gates.values()),
        }

    def recent_old_symbol(self, symbol: str, recv_ms: int, lookback_ms: int) -> bool:
        return self.db.execute(
            "SELECT 1 FROM trades WHERE symbol = ? AND recv_ms BETWEEN ? AND ? LIMIT 1",
            (f"{symbol}_OLD", recv_ms - lookback_ms, recv_ms)).fetchone() is not None

    def get(self, trade_id: str) -> dict:
        return dict(self.db.execute("SELECT * FROM trades WHERE id = ?", (trade_id,)).fetchone())

    def stamp(self, trade_id: str, stage: str, wall_ms: float, mono_ns: int, run: str = latency.RUN) -> None:
        verb = "INSERT OR IGNORE" if stage in latency.FIRST_WINS else "INSERT OR REPLACE"
        self.db.execute(f"{verb} INTO latency (trade_id, stage, wall_ms, mono_ns, run) VALUES (?,?,?,?,?)",
                        (trade_id, stage, wall_ms, mono_ns, run))
        self.db.commit()

    def checkpoint(self) -> None:
        self.db.execute("PRAGMA wal_checkpoint(PASSIVE)")

    def has_stage(self, trade_id: str, stage: str) -> bool:
        return self.db.execute("SELECT 1 FROM latency WHERE trade_id = ? AND stage = ?", (trade_id, stage)).fetchone() is not None

    def stamps(self) -> dict[str, dict[str, dict]]:
        out: dict[str, dict[str, dict]] = {}
        for r in self.db.execute("SELECT l.* FROM latency l LEFT JOIN trades t ON t.id = l.trade_id"
                                 " ORDER BY t.recv_ms, l.trade_id, l.wall_ms"):
            out.setdefault(r["trade_id"], {})[r["stage"]] = dict(r)
        return out

    def close(self) -> None:
        self.db.close()

    def update(self, trade_id: str, now_ms: int, **fields) -> dict:
        fields["updated_ms"] = now_ms
        cols = ", ".join(f"{k} = ?" for k in fields)
        self.db.execute(f"UPDATE trades SET {cols} WHERE id = ?", (*fields.values(), trade_id))
        self.db.commit()
        return self.get(trade_id)
