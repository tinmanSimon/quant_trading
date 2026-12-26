"""Numerically stable trailing windows for long split-adjusted price histories."""

import numpy as np


WINDOW_POLICY = "direct-trailing-windows-v1"


def trailing_windows(prices, period, *, prefix=0, peak=0.0):
    """Return only the suffix that needs fresh sums and its continuation state.

    After repeated reverse splits a price leaving the rolling sum can exceed
    the entire current window by many orders of magnitude. Subtraction then
    leaves a permanent rounding error. Switch when a drop costs 12 bits of
    precision in the running sum (24 in the second moment). Preserve normal
    TA-Lib rounding before that point, including at exact crossover levels.

    The switch uses the running peak through each observation. None means it
    already fired. A streaming call prepends up to period-1 previous closes
    for window support, and must not emit those observations again.
    """
    fresh = prices[prefix:]
    if not len(fresh):
        return None, peak
    start = 0
    if peak is not None:
        magnitude = np.abs(fresh)
        high = max(peak, float(magnitude.max()))
        if magnitude.min() >= high / 4096:
            return None, high
        peaks = np.maximum.accumulate(magnitude)
        np.maximum(peaks, peak, out=peaks)
        crossed = magnitude < peaks / 4096
        if not crossed.any():
            return None, high
        start = int(crossed.argmax())
    if len(prices) < period:
        return None, None
    first = max(0, prefix + start + 1 - period)
    return np.lib.stride_tricks.sliding_window_view(prices[first:], period), None


def repair_average(prices, period, values, *, weighted=False, prefix=0, peak=0.0):
    windows, peak = trailing_windows(prices, period, prefix=prefix, peak=peak)
    if windows is not None:
        if weighted:
            weights = np.arange(1, period + 1, dtype=float)
            means = np.einsum("ij,j->i", windows, weights / weights.sum())
        else:
            means = windows.mean(axis=1)
        values[-len(means):] = means
    return peak


def repair_bands(prices, period, upper, middle, lower, up, down):
    windows, _ = trailing_windows(prices, period)
    if windows is None:
        return
    # Bound temporary storage for the centered variance even for long periods.
    block = max(1, 1_000_000 // period)
    for start in range(0, len(windows), block):
        part = windows[start:start + block]
        first = len(middle) - len(windows) + start
        rows = slice(first, first + len(part))
        mean = part.mean(axis=1)
        std = part.std(axis=1)
        middle[rows] = mean
        upper[rows] = mean + up * std
        lower[rows] = mean - down * std
