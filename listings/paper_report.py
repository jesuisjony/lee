"""Replay completed study events in fixture order without an executor."""

import csv
from pathlib import Path
from math import isfinite

from .core import net_pct


def study_returns():
    source = Path(__file__).parent / "tests/fixtures/krw_perp_short_events.csv"
    with source.open(encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            if row["sh1440_s_gross"]:
                yield net_pct(float(row["sh1440_s_gross"]), float(row["sh1440_s_fund"]))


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
