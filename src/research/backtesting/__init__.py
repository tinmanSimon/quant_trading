"""Backtest engine with isolated strategy state and explicit execution rules."""

from .compare import compare_results
from .models import BacktestResult, ExecutionSettings
from .portfolio import run_portfolio_backtest

__all__ = ["ExecutionSettings", "BacktestResult", "run_portfolio_backtest", "compare_results"]
