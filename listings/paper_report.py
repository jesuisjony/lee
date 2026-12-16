"""Replay completed study events in fixture order without an executor."""

import csv
from pathlib import Path
from math import isfinite

from .core import COST_PCT, net_pct
from .event_audit import concentration


def study_events():
    source = Path(__file__).parent / "tests/fixtures/krw_perp_short_events.csv"
    with source.open(encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            if row["sh1440_s_gross"]:
                yield row["sym"], net_pct(float(row["sh1440_s_gross"]), float(row["sh1440_s_fund"]))


def study_returns():
    for _, value in study_events():
        yield value


def symbol_sensitivity(events):
    """Return the range of compounded returns after omitting each symbol in turn."""
    rows = list(events)
    symbols = {symbol for symbol, _ in rows}
    if len(symbols) < 2 or any(not symbol.strip() for symbol in symbols):
        raise ValueError("Expected multiple identified symbols")
    paths = [performance(value for key, value in rows if key != symbol)[2]
             for symbol in symbols]
    return len(symbols), min(paths), max(paths)


def break_even_costs(events):
    """Total flat round-trip cost (%) that zeros each arithmetic mean."""
    groups = concentration(events)
    return tuple(COST_PCT + groups[key] for key in (
        "equal_symbol_mean", "leave_one_out_min", "leave_one_out_max"
    ))


def performance(returns):
    equity = peak = 1.
    count = wins = 0
    drawdown = 0.
    for pct in returns:
        if not isfinite(pct) or pct <= -100:
            raise ValueError("Invalid or exhausted return path")
        wins += pct > 0
        count += 1
        equity *= 1 + pct / 100
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
    if not count:
        raise ValueError("No completed events")
    return wins / count, drawdown, equity - 1


def equal_symbol_bootstrap(events):
    """Exact empirical bootstrap of the equal-symbol mean for a small fixture."""
    from collections import defaultdict
    from itertools import product
    from statistics import fmean

    groups = defaultdict(list)
    for symbol, value in events:
        if not symbol.strip() or not isfinite(value):
            raise ValueError("Invalid event")
        groups[symbol].append(value)
    n = len(groups)
    if not 2 <= n <= 7:
        raise ValueError("Exact enumeration requires two through seven symbols")
    means = [fmean(groups[key]) for key in sorted(groups)]
    samples = sorted(fmean(draw) for draw in product(means, repeat=n))
    edge = len(samples) // 40
    return fmean(means), samples[edge], samples[-1-edge]


if __name__ == "__main__":
    print("Win rate {:.2%}, max drawdown {:.2%}, PnL {:+.2%}".format(*performance(study_returns())))
    print("Distinct symbols {}, omission range {:+.2%} to {:+.2%}".format(
        *symbol_sensitivity(study_events())))
    print("Equal-symbol mean {:+.2f}%, empirical interval {:+.2f}% to {:+.2f}%".format(
        *equal_symbol_bootstrap(study_events())))
    print("Break-even round-trip cost (equal-symbol mean) {:+.2f}%, "
          "event mean omitting one symbol {:+.2f}% to {:+.2f}%".format(
              *break_even_costs(study_events())))
    print("Retrospective only. The fixture lacks timestamps for chronological validation.")
