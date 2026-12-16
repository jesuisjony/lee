import unittest

from listings.paper_report import break_even_costs, performance, study_returns


class PaperReport(unittest.TestCase):
    def test_completed_events(self):
        results = list(study_returns())
        self.assertEqual(len(results), 8)
        win, drawdown, pnl = performance(results)
        self.assertEqual(win, .875)
        self.assertAlmostEqual(drawdown, .2057, places=4)
        self.assertAlmostEqual(pnl, .8815, places=4)

    def test_recovery_does_not_erase_drawdown(self):
        self.assertEqual(performance([-50, 100]), (.5, .5, 0))

    def test_no_completed_events(self):
        with self.assertRaises(ValueError):
            performance([])

    def test_omit_all_events_for_each_symbol(self):
        from listings.paper_report import symbol_sensitivity

        self.assertEqual(symbol_sensitivity(iter([("A", 100), ("B", -50), ("A", 50)])),
                         (2, -.5, 2.))
        with self.assertRaises(ValueError):
            symbol_sensitivity([("A", 0), ("A", 1)])

    def test_symbol_bootstrap_weights_each_symbol_once(self):
        from listings.paper_report import equal_symbol_bootstrap

        rows = [("A", 2), ("B", -1), ("A", 4)]
        self.assertEqual(equal_symbol_bootstrap(reversed(rows)), (1, -1, 3))
        for invalid in ([], rows[:1], rows + [("B", float("nan"))],
                        [(str(i), 0) for i in range(8)]):
            with self.assertRaises(ValueError):
                equal_symbol_bootstrap(invalid)

    def test_total_cost_includes_base_and_groups_repeated_listings(self):
        costs = break_even_costs(iter([("A", 1), (" a ", 3), ("B", -1), ("C", 0)]))
        for actual, expected in zip(costs, (.6 + 1 / 3, .6 - .5, .6 + 4 / 3)):
            self.assertAlmostEqual(actual, expected)

    def test_break_even_cost_can_be_negative(self):
        self.assertEqual(break_even_costs([("A", -1), ("B", -1)]), (-.4, -.4, -.4))
        with self.assertRaises(ValueError):
            break_even_costs([("A", 1), ("B", float("inf"))])
