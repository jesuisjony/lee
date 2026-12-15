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
