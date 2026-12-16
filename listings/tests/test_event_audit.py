import unittest

from listings.event_audit import concentration


class ConcentrationTests(unittest.TestCase):
    def test_group_removal(self):
        result = concentration([("A", 1), (" a ", 3), ("B", -1)])
        self.assertEqual(result["symbols"], 2)
        self.assertEqual(result["equal_symbol_mean"], .5)
        self.assertEqual(result["leave_one_out_min"], -1)
        self.assertEqual(result["leave_one_out_max"], 2)

    def test_invalid_samples(self):
        for rows in ([], [("A", 0)], [("A", 0), ("B", float("nan"))]):
            with self.assertRaises(ValueError):
                concentration(rows)


class ProspectiveTests(unittest.TestCase):
    def test_open_events_are_visible_without_fabricating_returns(self):
        from listings.event_audit import prospective_cohort

        rows = [("a", "X", 1, 2, 3, 0), ("b", " x ", 2, 3, 4, -1),
                ("c", "Y", 3, 4, None, None)]
        self.assertEqual(prospective_cohort(rows, 0, 4), {
            "entered": 3, "open": 1, "completed": 2, "symbols": 1, "mean_net": -.5})
        self.assertIsNone(prospective_cohort(rows[2:], 0, 4)["mean_net"])

    def test_reject_late_and_ambiguous_observations(self):
        from listings.event_audit import prospective_cohort

        row = ("a", "X", 1, 2, 3, 0)
        for other in [row, ("b", "X", 0, 2, 3, 0), ("b", "X", 2, 2, 3, 0),
                      ("b", "X", 1, 2, 5, 0), ("b", "X", 1, 2, None, 0)]:
            with self.assertRaises(ValueError):
                prospective_cohort([row, other], 0, 4)
