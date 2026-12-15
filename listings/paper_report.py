"""Replay completed study events in fixture order without an executor."""

import csv
from pathlib import Path
from math import isfinite

from .core import net_pct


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


if __name__ == "__main__":
    print("Win rate {:.2%}, max drawdown {:.2%}, PnL {:+.2%}".format(*performance(study_returns())))
    print("Distinct symbols {}, omission range {:+.2%} to {:+.2%}".format(
        *symbol_sensitivity(study_events())))
