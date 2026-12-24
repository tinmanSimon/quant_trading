"""Flat, zero-volume bars can mark a position but cannot supply a fill."""

import pytest

from research import FactorRegistry, Strategy
from research.backtesting import run_portfolio_backtest
from research.datasets import DatasetSnapshot
from research.factors import ComponentSpec
from research.instruments import ExpectedBar
from research.portfolio import TargetPortfolio
from research.strategies.rules import prepare_signals
from test_factor_engine import custom_policy, simulate, spec
from test_mtf_portfolio import MONDAY, STEP, bars


@pytest.mark.parametrize("short", [False, True])
def test_file_strategy_rejects_both_sides_on_zero_volume(short):
    strategy = Strategy("test", "Enter when flat and exit when held", "15m", enable_shorts=short)
    enter = strategy.short if short else strategy.buy
    leave = strategy.cover if short else strategy.sell

    @enter()
    def entry(ctx):
        return True

    @leave()
    def exit_position(ctx):
        return True

    worker = strategy.compile({}, FactorRegistry())
    stamps = [MONDAY + i * STEP for i in range(5)]
    data = DatasetSnapshot(
        {"A": bars(stamps, "A", prices=[100, 100, 100, 100, 105], volume=[100, 0, 100, 0, 100])},
        {"A": tuple(ExpectedBar(t, t, t + STEP) for t in stamps)},
        {}, effective_starts={"A": stamps[1]},
    )
    result = run_portfolio_backtest(
        data.frames, worker, signals=prepare_signals(worker, {"15m": data}), bar_times=data.bars,
        start=stamps[1], end=stamps[-1] + STEP,
    )
    assert result.orders.select("position_action", "reason").rows() == [
        ("entry", "no_reported_volume"), ("entry", ""), ("exit", "no_reported_volume"), ("exit", ""),
    ]
    assert result.trades["bar_timestamp"].to_list() == [stamps[2], stamps[4]]
    assert result.trades["decision_bar_timestamp"].to_list() == [stamps[1], stamps[3]]
    assert result.equity["position_count"].to_list() == [0, 0, 1, 1, 0]
    assert result.equity["equity"].to_list() == [10_000] * 4 + [9_500 if short else 10_500]


def test_cash_and_holdings_are_unchanged_when_both_rebalance_legs_have_zero_volume():
    stamps = [MONDAY + i * STEP * 2 for i in range(4)]
    times = {t: (t, t + 2 * STEP) for t in stamps}
    frames = {s: bars(stamps, s, prices=[10] * 4, volume=[100, 100, 100, 0]) for s in ("A", "B")}
    registry = custom_policy([TargetPortfolio(weights={"A": 1}), TargetPortfolio(weights={"B": 1})])
    result = simulate(frames, spec(portfolio=ComponentSpec("scripted")), portfolio_registry=registry,
                      start=stamps[2], end=stamps[-1] + 2 * STEP, bar_times=dict.fromkeys(frames, times))
    assert result.orders.select("symbol", "side", "reason").rows() == [
        ("A", "buy", ""), ("A", "sell", "no_reported_volume"), ("B", "buy", "no_reported_volume"),
    ]
    assert result.trades.height == 1
    assert result.open_positions.select("symbol", "quantity").rows() == [("A", 10)]
    assert result.equity["cash"][-1] == result.equity["cash"][-2] == 0
