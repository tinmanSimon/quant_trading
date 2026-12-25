"""Compare two successful screen decisions within one active session."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from .engine import ScreenResult


@dataclass(frozen=True)
class ScreenSnapshot:
    current: ScreenResult
    previous: ScreenResult | None
    changes: pl.DataFrame
    revised: bool = False


def _change(ticker, matched, prior):
    if matched is None:
        return "unavailable"
    if ticker not in prior:
        return "baseline"
    if prior[ticker] is None:
        return "newly_evaluable"
    if prior[ticker]:
        return "still_matched" if matched else "exited"
    return "entered" if matched else "still_unmatched"


def track(snapshot: ScreenSnapshot | None, current: ScreenResult) -> ScreenSnapshot:
    """Keep the last two distinct decisions, ignoring refreshes within one bar.

    Start with None when the workspace, market settings or explicit selection
    changes. A changing discovered universe is compared by ticker. A correction
    at the same close establishes a new baseline, never a timeline transition.
    """
    previous = snapshot.current if snapshot else None
    revised = False
    if previous:
        if (previous.screen_id != current.screen_id or previous.definition != current.definition
                or previous.simulation_id != current.simulation_id or current.as_of < previous.as_of
                or previous.closed_at is None or current.closed_at is None
                or current.closed_at < previous.closed_at):
            previous = None
        elif current.closed_at == previous.closed_at:
            if (previous.feed_closes == current.feed_closes and previous.frame.equals(current.frame)
                    and previous.details == current.details):
                return replace(snapshot, current=current)
            revised = True
            previous = None

    prior = dict(previous.frame.select("ticker", "matched").iter_rows()) if previous else {}
    tickers = current.frame["ticker"]
    changes = [_change(t, m, prior) for t, m in zip(tickers, current.frame["matched"], strict=True)]
    frame = pl.DataFrame({"ticker": tickers, "change": pl.Series(changes, dtype=pl.String)})
    return ScreenSnapshot(current, previous, frame, revised)
