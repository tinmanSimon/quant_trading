"""Translate storage labels into actual instants for the simulated US equity clock."""

from bisect import bisect_right
from datetime import UTC, date, datetime, time, timedelta
from functools import lru_cache
from math import lcm
import re
from zoneinfo import ZoneInfo

import exchange_calendars as xcals

from research.analysis.core.input import bar_available_at


_NEW_YORK = ZoneInfo("America/New_York")


@lru_cache(maxsize=64)
def interval_size(timeframe):
    count, unit = re.fullmatch(r"(\d+)(m|h|d|wk|mo)", timeframe).groups()
    return timedelta(minutes=int(count) * {"m": 1, "h": 60, "d": 1440, "wk": 10080, "mo": 43200}[unit])


@lru_cache(maxsize=128)
def _sessions(year):
    schedule = xcals.get_calendar("XNYS", start=f"{year}-01-01", end=f"{year}-12-31").schedule
    return {day.date(): (opened.to_pydatetime().astimezone(UTC), closed.to_pydatetime().astimezone(UTC))
            for day, opened, closed in zip(schedule.index, schedule["open"], schedule["close"])}


@lru_cache(maxsize=8192)
def _period_bounds(stamp, timeframe):
    """Date labels can be holidays. The first US session supplies the opening price."""
    closed = bar_available_at(stamp, timeframe=timeframe)
    day, end = stamp.date(), closed.astimezone(_NEW_YORK).date()
    while day < end:
        session = _sessions(day.year).get(day)
        if session:
            return session[0], closed
        day += timedelta(days=1)
    # A non-session label with no exchange information uses its entire local day.
    return datetime.combine(stamp.date(), time.min, _NEW_YORK).astimezone(UTC), closed


def completed_end(cutoff, timeframes, *, trading_period="regular"):
    """Exclusive query end on a common completed regular-session grid."""
    session = _sessions(cutoff.year).get(cutoff.date())
    if not session or cutoff >= session[1]:
        return cutoff
    opened = session[0]
    if trading_period == "09:00-15:00":
        opened -= timedelta(minutes=30)
    if cutoff <= opened or any(tf.endswith(("d", "wk", "mo")) for tf in timeframes):
        return datetime.combine(cutoff.date(), time.min, UTC)
    step = timedelta(seconds=lcm(*(int(interval_size(tf).total_seconds()) for tf in timeframes)))
    return opened + (cutoff - opened) // step * step


class BarClock:
    """Use a resampler's exact schedule when one was recorded in the recipe."""

    def __init__(self, timeframe, sessions=()):
        self.timeframe = timeframe
        self.intraday = timeframe.endswith(("m", "h"))
        self.duration = interval_size(timeframe)
        self.sessions = {
            date.fromisoformat(s["label"]): (datetime.fromisoformat(s["open"]), datetime.fromisoformat(s["close"]))
            for s in sessions
        }
        self.intervals = sorted(self.sessions.values())

    def completed(self, stamp, cutoff):
        # A first label can be decades behind the clock. Avoid constructing
        # exchange calendars for every vintage in a large ticker menu.
        if self.intraday and stamp + self.duration <= cutoff:
            return True
        if self.timeframe == "1d" and not self.sessions and (cutoff - stamp).days >= 2:
            return True
        if not self.intraday and self.timeframe != "1d":
            return bar_available_at(stamp, timeframe=self.timeframe) <= cutoff
        return self.bounds(stamp)[1] <= cutoff

    def bounds(self, stamp):
        if self.intraday:
            closed = stamp + self.duration
            if self.intervals:
                i = bisect_right(self.intervals, stamp, key=lambda span: span[0]) - 1
                if i >= 0 and stamp < self.intervals[i][1]:
                    closed = min(closed, self.intervals[i][1])
            elif self.duration > timedelta(minutes=30):
                # Short final bar on the exchange-open grid. Extended-hours
                # feeds on a different grid retain their nominal intervals.
                session = _sessions(stamp.year).get(stamp.date())
                if (session and session[0] <= stamp < session[1] < closed
                        and not (stamp - session[0]) % self.duration):
                    closed = session[1]
            return stamp, closed
        if self.timeframe == "1d":
            session = self.sessions.get(stamp.date()) or _sessions(stamp.year).get(stamp.date())
            if session:
                return session
        return _period_bounds(stamp, self.timeframe)

    def prefix(self, timestamps, cutoff, *, opening=False):
        """Number of observations whose open (or close by default) has arrived."""
        if opening:
            return bisect_right(timestamps, cutoff, key=lambda stamp: self.bounds(stamp)[0])
        return bisect_right(timestamps, False, key=lambda stamp: not self.completed(stamp, cutoff))
