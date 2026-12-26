"""Screen split factors against observed prices without changing the saved recipe."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import lru_cache
from itertools import groupby, pairwise

import polars as pl

from ..regular_hours import _regular_sessions
from ..resampling import TradingSession
from .factors import FactorSchedule
from .validation import EXCHANGE_ZONE, action_date


# A large overnight move can be real. Only warn when the no-split gap is
# modest and the split makes its absolute size materially worse.
_MAX_BASELINE_GAP = 0.20
_MIN_GAP_INCREASE = 0.20


@lru_cache(maxsize=32)
def _session_pairs(year: int) -> dict[date, tuple[TradingSession, TradingSession]]:
    # Include December for the new year's first session.
    sessions = _regular_sessions(date(year, 1, 1) - timedelta(days=21), date(year, 12, 31))
    return {current.label: (previous, current) for previous, current in pairwise(sessions)}


def _boundary_bars(stamps: pl.Series, day: date, duration: timedelta | None) -> tuple[int, int] | None:
    """Find adjacent XNYS sessions, allowing up to one missing intraday bar per edge."""
    pair = _session_pairs(day.year).get(day)
    if pair is None:
        return None
    previous, current = pair
    if duration is None:
        before = datetime.combine(previous.label, time.min, UTC)
        after = datetime.combine(current.label, time.min, UTC)
        i = stamps.search_sorted(before)
        j = stamps.search_sorted(after)
        if i < j < len(stamps) and stamps[i] == before and stamps[j] == after:
            return i, j
    else:
        # Ignore pre/post-market prints and bars straddling a session edge.
        i = stamps.search_sorted(previous.close - duration, side="right") - 1
        j = stamps.search_sorted(current.open)
        if (i >= 0 and j < len(stamps)
                and stamps[i] >= max(previous.open, previous.close - 2 * duration)
                and stamps[j] <= min(current.close - duration, current.open + duration)):
            return i, j
    return None


@dataclass(frozen=True, slots=True)
class SplitContinuity:
    day: date
    share_ratio: float
    cash_factor: float
    previous_bar: datetime
    opening_bar: datetime
    previous_close: float
    opening_price: float

    @property
    def without_split(self) -> float:
        return self.opening_price / self.previous_close / self.cash_factor - 1

    @property
    def with_split(self) -> float:
        return self.opening_price / self.previous_close / self.cash_factor * self.share_ratio - 1

    @property
    def suspicious(self) -> bool:
        baseline = abs(self.without_split)
        return (baseline <= _MAX_BASELINE_GAP + 1e-12
                and abs(self.with_split) - baseline >= _MIN_GAP_INCREASE - 1e-12)

    def message(self, symbol: str, timeframe: str) -> str:
        def label(stamp):
            if timeframe == "1d":
                return str(stamp.date())
            return stamp.astimezone(EXCHANGE_ZONE).strftime("%Y-%m-%d %H:%M ET")

        cash = f"Both gaps include the cash dividend factor {self.cash_factor:g}. " if self.cash_factor != 1 else ""
        return (
            f"{symbol} split continuity warning on {self.day} ({timeframe}, share ratio {self.share_ratio:g}). "
            f"Close {self.previous_close:g} (bar {label(self.previous_bar)}) to open "
            f"{self.opening_price:g} (bar {label(self.opening_bar)}). Gap without split {self.without_split:+.2%}, "
            f"with split {self.with_split:+.2%}. {cash}Adjustment retained. Verify the event before using these prices."
        )


def split_continuity(frame: pl.DataFrame, schedule: FactorSchedule,
                     duration: timedelta | None) -> Iterator[SplitContinuity]:
    """Compare one symbol's observed gaps, keeping any same-day cash factors in both cases."""
    if not schedule.terms:
        return
    stamps = frame["timestamp"]
    last = stamps[-1]
    for boundary, terms in groupby(schedule.terms, key=lambda term: term[0]):
        if boundary > last:
            break  # Later events still adjust earlier bars but have no opening price here.
        share_ratio = cash_factor = 1.
        # Only splits and stock dividends change share volume.
        for _, price, volume in terms:
            if volume == 1.:
                cash_factor *= price
            else:
                share_ratio *= volume
        if share_ratio == 1.:
            continue
        day = action_date(boundary, "session_date" if duration is None else "bar_start", overnight=True)
        indices = _boundary_bars(stamps, day, duration)
        if indices is not None:
            i, j = indices
            yield SplitContinuity(day, share_ratio, cash_factor, stamps[i], stamps[j],
                                  frame["close"][i], frame["open"][j])
