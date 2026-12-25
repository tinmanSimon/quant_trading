"""Causal data eligibility on the native feed clocks and the execution clock."""

from base64 import b64encode
from bisect import bisect_left
from operator import attrgetter, is_

import numpy as np


# Regular XNYS sessions begin and end on the same UTC date.
_DAY = 86400


def is_bar_suffix(grid, bars, offset):
    """Preflight slices reuse the same immutable bar objects, even for late starts."""
    return (type(grid) is tuple and type(bars) is tuple and offset >= 0
            and len(bars) == len(grid) - offset and all(map(is_, bars, grid[offset:])))


class CloseTimes:
    """Convert the longest calendar once. Keep independent clocks for other grids."""

    def __init__(self, calendars):
        self.grid = max(calendars, key=len, default=())
        self.cache = {}

    def __call__(self, bars):
        key = id(bars)
        if key not in self.cache:
            offset = len(self.grid) - len(bars)
            if bars is not self.grid and is_bar_suffix(self.grid, bars, offset):
                full, _ = self(self.grid)
                self.cache[key] = full[offset:], offset
            else:
                values = np.fromiter((b.close.timestamp() for b in bars), dtype=np.int64, count=len(bars))
                values.setflags(write=False)
                self.cache[key] = values, 0 if bars is self.grid else None
        return self.cache[key]


def _indices(closes, decisions, daily, at_close):
    """Align an input at its consumer's actual close, never its bar label.

    Daily screens for intraday entries stay fixed throughout the session.
    A scheduled rebalance decided at the session close for tomorrow's open
    can use the newly completed daily observation.
    """
    if daily and not at_close:
        return np.searchsorted(closes, decisions - decisions % _DAY) - 1
    idx = np.searchsorted(closes, decisions, side="right") - 1
    if daily:
        return idx
    if np.isscalar(decisions):
        return idx if idx >= 0 and closes[idx] // _DAY == decisions // _DAY else -1
    return np.where(closes[idx] // _DAY == decisions // _DAY, idx, -1)


def ready_mask(feed, symbol, n):
    """Require a real decision close and n consecutive usable observations.

    A confirmed single-slot bridge can be part of a later window, but cannot
    generate a signal itself. Other absent slots reset the window entirely.
    """
    if not getattr(feed, "availability", None):
        return None
    valid = feed.availability[symbol]
    ready = np.zeros(len(valid), dtype=bool)
    missing = np.concatenate(([0], np.cumsum(~valid)))
    ready[n - 1:] = (missing[n:] == missing[:-n]) & feed.observed[symbol][n - 1:]
    return ready


def execution_readiness(feeds, lookbacks, execution_tf, *, portfolio=False):
    """Map all required native windows onto each completed decision bar."""
    primary = feeds[execution_tf]
    if not getattr(primary, "availability", None):
        return {}
    if getattr(primary, "entry_readiness", None):
        return primary.entry_readiness
    projections, result = {}, {}
    clocks = {tf: CloseTimes(feed.bars.values()) for tf, feed in feeds.items()}

    for symbol, bars in primary.bars.items():
        if not all(symbol in feed.bars for feed in feeds.values()):
            continue
        ready = ready_mask(primary, symbol, lookbacks[execution_tf])
        for tf, feed in feeds.items():
            if tf == execution_tf:
                continue
            native = feed.bars[symbol]
            key = (tf, id(bars), id(native))
            if key not in projections:
                source, _ = clocks[tf](native)
                target, _ = clocks[execution_tf](bars)
                projections[key] = _indices(source, target, tf == "1d", portfolio)
            idx = projections[key]
            ready &= (idx >= 0) & ready_mask(feed, symbol, lookbacks[tf])[idx]
        result[symbol] = ready
    return result


def gap_record(feed, symbol, kind, timestamps):
    """Keep short lists readable and bound saved coverage to one bit per slot."""
    if len(timestamps) <= 64 or not feed.availability:
        return timestamps
    valid = feed.availability[symbol]
    mask = ~valid if kind == "unavailable_bars" else valid & ~feed.observed[symbol]
    return _packed_slots(feed.bars[symbol], mask)


def resampled_record(bars, labels):
    """Keep actual partial aggregates distinct from fills and gaps."""
    if len(labels) <= 64:
        return [t.isoformat() for t in sorted(labels)]
    return _packed_slots(bars, np.fromiter((b.timestamp in labels for b in bars), dtype=bool, count=len(bars)))


def _packed_slots(bars, mask):
    return {"first_label": bars[0].timestamp.isoformat(), "slots": len(mask),
            "count": int(mask.sum()), "packed_bits_big_endian_base64": b64encode(np.packbits(mask)).decode("ascii")}


def entry_windows(primary, strategy):
    """Retrospective coverage for display only. Never filter the simulation by this count.

    An execution bar's final volume is unknown when ordering, and a ticker can
    contribute to an earlier daily ranking even if it never has a tradable open.
    """
    adjacent_only = (strategy.mode == "signals" and strategy.execution_timeframe != "1d"
                     and getattr(strategy, "same_session_entries", True))
    counts, adjacent = {}, {}
    for symbol, ready in primary.entry_readiness.items():
        bars = primary.bars[symbol]
        first = bisect_left(bars, primary.effective_starts[symbol], key=attrgetter("timestamp"))
        eligible = ready[first - 1:-1] & (primary.frames[symbol]["volume"].to_numpy()[first:] > 0)
        if adjacent_only:
            if id(bars) not in adjacent:
                adjacent[id(bars)] = np.fromiter((a.close == b.open for a, b in zip(bars, bars[1:])),
                                                 dtype=bool, count=len(bars) - 1)
            eligible &= adjacent[id(bars)][first - 1:]
        counts[symbol] = int(eligible.sum())
    return counts
