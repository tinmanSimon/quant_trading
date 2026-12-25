"""Explicit instrument calendars and completed bar intervals."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, time
from functools import lru_cache
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import pandas as pd

from .errors import ResearchError
from .timeframes import bar_duration, normalize_timeframe


@dataclass(frozen=True)
class Instrument:
    symbol: str
    calendar: str = "XNYS"
    currency: str = "USD"

    def __post_init__(self):
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ResearchError("An instrument requires a symbol.")
        if not isinstance(self.calendar, str) or not self.calendar:
            raise ResearchError("An explicit exchange calendar is required.")
        if self.currency != "USD":
            raise ResearchError("The initial research engine uses USD accounts; currency conversion is not implemented.")


@dataclass(frozen=True)
class ExpectedBar:
    timestamp: datetime
    open: datetime
    close: datetime


@lru_cache(maxsize=16)
def xnys_schedule(year):
    """Read-only exchange hours shared with the historic simulation clock."""
    return xcals.get_calendar("XNYS", start=f"{year}-01-01", end=f"{year}-12-31").schedule


def expected_bars(instrument: Instrument, *, start: datetime, end: datetime,
                  timeframe: str, lookback: int = 0, trading_period: str = "regular") -> tuple[ExpectedBar, ...]:
    """Return preceding warm-up bars followed by every requested bar.

    Daily keys are session dates at UTC midnight. Intraday keys represent real
    instants, anchored to the session open; early-close final bars can be short.
    """
    timeframe = normalize_timeframe(timeframe)
    if trading_period not in {"regular", "09:00-15:00"}:
        raise ResearchError("Unsupported trading period.")
    if trading_period != "regular" and (timeframe != "1h" or instrument.calendar != "XNYS"):
        raise ResearchError("09:00-15:00 trading requires 1h bars on the XNYS calendar.")
    is_daily = timeframe == "1d"
    duration = bar_duration(timeframe)
    if type(lookback) is not int or lookback < 0:
        raise ResearchError("lookback must be a nonnegative integer.")
    requested, previous = [], []
    remaining = lookback
    # The calendar API needs date bounds. Read older history in fixed chunks,
    # keeping collected bars instead of expanding and rescanning the same dates.
    history_chunk = timedelta(days=14)
    schedule_start = start.date()
    while not requested or remaining > 0:
        try:
            schedule_end = schedule_start - timedelta(days=1) if requested else end.date() + timedelta(days=2)
            schedule_start -= history_chunk
            if not lookback and instrument.calendar == "XNYS" and schedule_start.year == schedule_end.year:
                # Reuse the same public schedule when resolving a screen's
                # decision and checking a daily label against the pinned clock.
                annual = xnys_schedule(schedule_start.year)
                schedule = annual.loc[str(schedule_start):str(schedule_end)]
            else:
                calendar = xcals.get_calendar(instrument.calendar, start=str(schedule_start), end=str(schedule_end))
                schedule = calendar.schedule
            sessions = schedule.iloc[::-1].iterrows()
        except xcals.errors.NoSessionsError:
            sessions = ()  # A closure can span a whole chunk; keep looking back.
        except (OverflowError, ValueError) as error:
            raise ResearchError(f"Cannot construct the required trading/warm-up calendar: {error}") from error
        # Walk backward so generating warm-up stops at exactly the needed bar.
        for label, session in sessions:
            opened = session["open"].to_pydatetime().astimezone(UTC)
            closed = session["close"].to_pydatetime().astimezone(UTC)
            if trading_period == "09:00-15:00":
                local = opened.astimezone(ZoneInfo("America/New_York"))
                opened = datetime.combine(local.date(), time(9), local.tzinfo).astimezone(UTC)
            if is_daily:
                key = datetime.combine(label.date(), datetime.min.time(), UTC)
            else:
                key = opened
            if key >= end:
                continue
            if not is_daily and pd.notna(session.get("break_start")):
                raise ResearchError("Intraday backtests require a continuous session calendar without a lunch break.")
            count = 1 if is_daily else (closed - opened + duration - timedelta(microseconds=1)) // duration
            for index in range(count - 1, -1, -1):
                stamp = key if is_daily else opened + index * duration
                if stamp >= end:
                    continue

                if is_daily:
                    bar = ExpectedBar(stamp, opened, closed)
                else:
                    bar = ExpectedBar(stamp, stamp, min(stamp + duration, closed))

                if stamp < start:
                    if not requested:
                        raise ResearchError("The requested interval contains no scheduled trading bars.")
                    if remaining > 0:
                        previous.append(bar)
                        remaining -= 1
                    if remaining == 0:
                        return tuple(reversed(previous)) + tuple(reversed(requested))
                else:
                    requested.append(bar)

        if not requested:
            raise ResearchError("The requested interval contains no scheduled trading bars.")
    return tuple(reversed(previous)) + tuple(reversed(requested))
