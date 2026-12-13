import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from listings import cli, engine
from listings.store import Store


class PaperMigrationTest(unittest.TestCase):
    def test_reopening_preserves_trades_and_reports_missing_and_recorded_excursions(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "listings.sqlite3"
            with closing(sqlite3.connect(path)) as db:
                db.row_factory = sqlite3.Row
                db.execute(
                    "CREATE TABLE trades (id TEXT PRIMARY KEY, exchange TEXT, symbol TEXT, executor TEXT, "
                    "recv_ms INTEGER, detected_ms INTEGER, state TEXT, entry_ms INTEGER, entry_px REAL, "
                    "exit_ms INTEGER, exit_px REAL, exit_reason TEXT, gross_pct REAL, funding_pct REAL, "
                    "net_pct REAL, slippage_proxy_pct REAL, updated_ms INTEGER)")
                db.executemany(
                    "INSERT INTO trades (id, exchange, symbol, executor, recv_ms, detected_ms, state, "
                    "entry_ms, entry_px, exit_ms, exit_px, exit_reason, gross_pct, funding_pct, net_pct) "
                    "VALUES (?, 'Upbit', 'X', 'paper', 0, 0, ?, 0, 1, ?, 1, ?, 0, ?, 0)",
                    [("first", "closed", 1, "time", None), ("second", "stopped", 2, "stop", -0.125)])
                db.commit()
                before = [dict(row) for row in db.execute("SELECT * FROM trades ORDER BY exit_ms")]

            with closing(Store(path)) as store:
                self.assertEqual(engine.report(store)["trades"],
                                 [dict(row, mfe_pct=None, mae_pct=None) for row in before])
                store.update("second", 3, mfe_pct=1.25, mae_pct=2.75)
                version = store.db.execute("PRAGMA schema_version").fetchone()[0]

            with closing(Store(path)) as store:
                self.assertEqual(store.db.execute("PRAGMA schema_version").fetchone()[0], version)
                report = engine.report(store)
                self.assertEqual([row["id"] for row in report["trades"]], ["first", "second"])
                header, first, second = cli.format_report(report).splitlines()[:3]
                self.assertEqual(header.split()[-5:-2], ["MFE%", "MAE%", "funding%"])
                self.assertEqual(first.split()[-5:-2], ["-", "-", "-"])
                self.assertEqual(second.split()[-5:-2], ["1.25", "2.75", "-0.125"])
