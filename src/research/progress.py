"""Read-only notifications for long-running backtests; never part of results."""

from dataclasses import dataclass
from datetime import date
from typing import Callable


@dataclass(frozen=True)
class BacktestProgress:
    stage: str
    completed: int = 0
    total: int | None = None
    current_date: date | None = None
    strategy: str = ""
    symbol: str = ""
    unit: str = "items"
    reused: int = 0


ProgressCallback = Callable[[BacktestProgress], None]


def report_progress(callback, stage, **kwargs):
    if callback is not None:
        callback(BacktestProgress(stage, **kwargs))
