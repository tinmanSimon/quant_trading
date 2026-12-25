"""Accounting and reporting expectations independent of either execution loop."""

from decimal import Decimal, localcontext

import polars as pl
import pytest

from research.backtesting import ExecutionSettings
from research.backtesting.metrics import TradeTotals, calculate_metrics
from test_mtf_portfolio import signals, simulate


@pytest.mark.parametrize("values", [
    ["10", "10", "11", "11", "12"],
    ["10", "8", "10", "7", "12", "11"],
    ["10", "8", "11", "10", "12", "0", "-4"],
    ["1." + "0" * 798 + "1", "0.91", "3.14", "3.13", "3.09"],
    ["1", "-0.1", "1.5", "-0.2", "2", "-0.1"],
])
def test_max_drawdown_matches_division_at_every_close(values):
    with localcontext() as context:
        context.prec = 800
        peak = Decimal(values[0])
        worst = Decimal(0)
        for value in map(Decimal, values):
            peak = max(peak, value)
            worst = max(worst, (peak - value) / peak)
    equity = pl.DataFrame({"equity_exact": values, "holdings": [0] * len(values)})
    assert calculate_metrics(equity, TradeTotals())["max_drawdown"] == float(worst)


@pytest.mark.parametrize("engine", ["auto", "python"])
def test_repeating_budget_keeps_original_scale_on_rejection_entry_and_exit(engine):
    result = simulate(
        {"A": signals(buy=[0, 1], sell=[2])}, allocation_mode="holding_slots",
        initial_available_holdings=3, execution_engine=engine,
        settings=ExecutionSettings(initial_cash=100, fractional_shares=True),
        values={"prices": [10] * 5, "volume": [1, 0, 1, 1, 1]},
    )
    budget = "33." + "3" * 798
    assert result.orders["status"].to_list() == ["rejected", "filled", "filled"]
    assert result.orders["entry_budget_exact"].to_list() == [budget] * 3
    assert result.orders["fees_exact"].to_list() == ["0", "0E-8", "0E-8"]
    assert result.orders["cash_exact"].to_list() == [
        "100." + "0" * 797, "66.6666667" + "0" * 791, "100." + "0" * 797,
    ]
    assert result.trades["entry_budget_exact"].to_list() == [budget] * 2
    assert result.completed_trades["entry_budget_exact"].to_list() == [budget]
    assert result.completed_trades["entry_fees_exact"][0] == "0E-8"
    assert result.completed_trades["exit_fees_exact"][0] == "0E-8"
