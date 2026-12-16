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


def prospective_cohort(events, cutoff, as_of):
    """Audit UTC epoch observations frozen before entry, including open events.

    Rows contain event ID, symbol, first observation, entry, exit and net return.
    An unfinished event must have neither exit nor return. No IDs are emitted.
    """
    if not all(isfinite(t) for t in (cutoff, as_of)) or cutoff >= as_of:
        raise ValueError("Invalid review window")
    ids = set()
    closed = []
    for event_id, symbol, observed, entry, exit_time, net in events:
        key = event_id.strip()
        if not key or key in ids or not symbol.strip():
            raise ValueError("Missing or repeated event identity")
        ids.add(key)
        if not cutoff < observed < entry <= as_of:
            raise ValueError("Observation must precede entry inside the new window")
        if exit_time is None and net is None:
            continue
        if exit_time is None or net is None or not entry < exit_time <= as_of or not isfinite(net):
            raise ValueError("Invalid completion")
        closed.append((symbol.strip().upper(), net))
    return {
        "entered": len(ids),
        "open": len(ids) - len(closed),
        "completed": len(closed),
        "symbols": len({symbol for symbol, _ in closed}),
        "mean_net": fmean(value for _, value in closed) if closed else None,
    }
