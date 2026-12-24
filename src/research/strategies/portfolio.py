"""Trusted extensions that own a shared account's decisions and execution."""

from __future__ import annotations

from abc import abstractmethod
from typing import TYPE_CHECKING

from .base import Strategy

if TYPE_CHECKING:
    from research.backtesting.models import BacktestResult


class PortfolioStrategy(Strategy):
    """Run one account across all preflight-validated ticker histories.

    Implementations receive full frames, including warm-up, and explicit
    calendar boundaries. They are responsible for causal decisions, sizing,
    execution, and honoring settings and effective starts. This is trusted
    Python code, just like other strategy extensions; the engine does not
    sandbox it or enforce causality inside the implementation.

    Return a ``BacktestResult`` for ``PORTFOLIO`` using the normal result
    schemas, this strategy's specification, and the supplied settings.
    Optional ``metadata['allocation_summary']`` describes sizing in the UI.
    """

    supported_timeframes: tuple[str, ...] | None = None

    def report_progress(self, event):
        """Notify the caller, if attached; existing extensions need no changes."""
        callback = getattr(self, "_progress_callback", None)
        if callback is not None:
            callback(event)

    @abstractmethod
    def run_backtest(self, frames, *, start, end, settings, bar_times,
                     effective_starts) -> BacktestResult:
        """Simulate the full shared account, without saving files or live orders."""
