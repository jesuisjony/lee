"""Offline sensitivity to repeated listing symbols."""

from collections import defaultdict
from math import isfinite
from statistics import fmean


def concentration(events):
    """Summarize completed event returns without exposing symbol names."""
    groups = defaultdict(list)
    for symbol, value in events:
        key = symbol.strip().upper()
        if not key or not isfinite(value):
            raise ValueError("Invalid completed event")
        groups[key].append(value)
    if len(groups) < 2:
        raise ValueError("Need multiple independent symbol groups")
    omitted = [
        fmean(value for key, values in groups.items() if key != target for value in values)
        for target in groups
    ]
    return {
        "symbols": len(groups),
        "equal_symbol_mean": fmean(map(fmean, groups.values())),
        "leave_one_out_min": min(omitted),
        "leave_one_out_max": max(omitted),
    }
