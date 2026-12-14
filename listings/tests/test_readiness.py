import unittest
from datetime import date, timedelta

from listings import core, engine
from listings.core import HOUR, MIN

from .fakes import T0, PublicApi
from .test_engine import Harness, upbit_event


class Readiness(unittest.TestCase):
    start = date(2027, 1, 15)
    end = start + timedelta(days=7)

    def setUp(self):
        api = PublicApi(korean_trades=[T0 + 5 * MIN])
        h = Harness(self, api)
        self.store = h.store
        engine.ingest(self.store, upbit_event("blocked"), T0)
        h.tick(T0 + HOUR, kill=True)
        self.assertEqual(h.row("blocked")["reason"], "kill_switch")
        self.assertIsNone(h.row("blocked")["entry_px"])

        api.korean_trades = [T0 + 2 * HOUR + 5 * MIN]
        engine.ingest(self.store, upbit_event("recovered", recv=T0 + 2 * HOUR), T0 + 2 * HOUR)
        h.tick(T0 + 3 * HOUR, kill=False)
        self.assertEqual(h.row("recovered")["state"], "open")
        h.tick(T0 + 28 * HOUR)
        self.assertEqual(h.row("recovered")["state"], "closed")
        self.ids = ["recovered"]
        for day in range(1, 7):
            self.add_result(str(day), day)
        week = core.summarize([h.row(tid)["net_pct"] for tid in self.ids])
        self.limits = core.Limits(gate_min_n=week["n"], gate_median_net_pct=week["median_net_pct"],
                                  gate_win_rate_pct=week["win_rate_pct"], gate_max_best_share_pct=week["best_share_pct"])

    def add_result(self, event_id, day):
        entry = T0 + day * 24 * HOUR
        engine.ingest(self.store, upbit_event(event_id, recv=entry), entry)
        self.store.update(event_id, entry + HOUR, state="closed", executor="paper",
                          entry_ms=entry, exit_ms=entry + HOUR, net_pct=1, entry_px=100, exit_px=98)
        self.ids.append(event_id)

    def report(self, blocked="blocked", as_of=end):
        return self.store.readiness_report("candidate", self.start, self.ids, blocked, "recovered", as_of=as_of,
                                           limits=self.limits)

    def test_unset_gates_block_a_complete_week(self):
        self.limits = core.Limits()
        report = self.report()
        self.assertFalse(report["gates"]["n"])
        self.assertFalse(report["can_request_approval"])

    def test_losing_week_cannot_request_approval(self):
        for tid in self.ids[1:]:
            self.store.update(tid, T0, state="stopped", net_pct=-1, exit_px=101)
        report = self.report()
        self.assertFalse(report["gates"]["median_net"])
        self.assertFalse(report["can_request_approval"])

    def test_rehearsed_week_only_allows_requesting_approval(self):
        self.store.db.execute("PRAGMA query_only=ON")
        report = self.report()
        self.assertTrue(report["rehearsal"]["passed"])
        self.assertTrue(report["can_request_approval"])
        self.assertEqual(report["summary"]["n"], 7)
        self.assertFalse(self.report(blocked="unknown")["can_request_approval"])
        self.assertFalse(self.report(as_of=self.end - timedelta(days=1))["can_request_approval"])

    def test_previous_week_stop_does_not_count(self):
        self.store.update("blocked", T0 - 24 * HOUR)
        report = self.report()
        self.assertFalse(report["rehearsal"]["passed"])
        self.assertFalse(report["can_request_approval"])

    def test_gaps_even_when_every_day_has_a_result(self):
        self.ids.append("absent")
        report = self.report()
        self.assertEqual(report["missing_days"], [])
        self.assertIn("absent", report["gaps"])
        self.assertFalse(report["can_request_approval"])

    def test_nonpaper_and_unresolved_rows_cannot_cover_days(self):
        self.store.update("1", T0, executor="binance")
        self.store.update("2", T0, state="open")
        report = self.report()
        self.assertEqual(report["missing_days"], ["2027-01-16", "2027-01-17"])
        self.assertCountEqual(report["gaps"], ["1", "2"])
        self.assertFalse(report["can_request_approval"])

    def test_repeated_id_and_replayed_entry_do_not_inflate_results(self):
        self.ids.append("1")
        self.add_result("replay", 2)
        report = self.report()
        self.assertCountEqual(report["duplicates"], ["1", "replay"])
        self.assertEqual(report["summary"]["n"], 7)
        self.assertFalse(report["can_request_approval"])
