import unittest

from listings.core import HOLD_MIN, MIN, STOP_PCT
from listings.executors import PaperExecutor
from listings.market import Market, Upstream

from .fakes import T0, TEST_USD, PublicApi

TRADE = {"symbol": "X", "entry_ms": T0, "entry_px": 100.0}
LEVEL = TRADE["entry_px"] * (1 + STOP_PCT / 100)


def spike(t):
    return (100, LEVEL, 99, 100)


class PaperExit(unittest.TestCase):
    def test_mark_trigger_waits_for_close_and_ignores_later_excursions(self):
        def price(t):
            return (100, 102, 96, 101) if t == T0 else (100, 110, 80, 95)

        executor = PaperExecutor(Market(PublicApi(price=price, mark_price=spike)), usd=TEST_USD)
        self.assertIsNone(executor.poll_exit(TRADE, T0 + MIN - 1))
        out = executor.poll_exit(TRADE, T0 + 2 * MIN)
        self.assertEqual((out.ms, out.reason, out.px), (T0, "stop", LEVEL))
        self.assertAlmostEqual(out.mfe_pct, 4)
        self.assertAlmostEqual(out.mae_pct, 2)

    def test_trade_spike_alone_does_not_stop_or_change_time_fill(self):
        api = PublicApi(price=spike, mark_price=lambda t: (100, 100, 97, 98))
        executor = PaperExecutor(Market(api), usd=TEST_USD)
        out = executor.poll_exit(TRADE, T0 + (HOLD_MIN + 1) * MIN)
        self.assertEqual((out.reason, out.px), ("time", 100))
        self.assertAlmostEqual(out.mae_pct, STOP_PCT)
        self.assertAlmostEqual(out.mfe_pct, 1)

    def test_missing_mark_minute_falls_back_only_for_that_minute(self):
        api = PublicApi(price=spike, mark_price=lambda t: (100, 100, 100, 100))

        def get(url):
            rows = api(url)
            return rows[:1] if "/markPriceKlines?" in url else rows

        out = PaperExecutor(Market(get), usd=TEST_USD).poll_exit(TRADE, T0 + 2 * MIN)
        self.assertEqual((out.reason, out.ms), ("stop", T0 + MIN))

    def test_unavailable_marks_use_trade_high_and_trade_close(self):
        def unavailable(t):
            raise Upstream("unavailable")

        api = PublicApi(price=lambda t: (100, LEVEL + 2, 99, LEVEL + 1), mark_price=unavailable)
        out = PaperExecutor(Market(api), usd=TEST_USD).poll_exit(TRADE, T0 + MIN)
        self.assertEqual((out.reason, out.px), ("stop", LEVEL + 1))

    def test_flatten_records_excursions(self):
        api = PublicApi(price=lambda t: (100, 103, 95, 99))
        out = PaperExecutor(Market(api), usd=TEST_USD).close(TRADE, T0 + MIN, "flatten")
        self.assertEqual(out.px, api.mark_last[1])
        self.assertAlmostEqual(out.mfe_pct, 5)
        self.assertAlmostEqual(out.mae_pct, 3)
