"""Exercise the actual C++ account and compare every result field to Python."""

from dataclasses import fields
import os
import shutil
import sys

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal
import pytest

from research.backtesting import ExecutionSettings, run_portfolio_backtest
from research.backtesting.reporting import REPORT_MODES
from research.instruments import ExpectedBar
from research.strategies import UnifiedStrategy
from test_mtf_portfolio import MONDAY, STEP, WEEKEND, bars, signals


pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or not shutil.which("g++", path=os.defpath),
    reason="Native execution requires a Linux system g++",
)
TIMES = [MONDAY + i * STEP for i in range(6)]


def _compare(frames, decisions, *, slots=2, options=None, report_mode="standard", **kwargs):
    strategy = UnifiedStrategy(
        factors=[], rules=[dict(name="buy", role="entry", condition=dict(op="always"))],
        enable_shorts=True, **(options or {}),
    )
    clocks = {s: tuple(ExpectedBar(t, t, t + STEP) for t in frame["timestamp"])
              for s, frame in frames.items()}
    clock = max(clocks.values(), key=len)

    def run(engine):
        diagnostics = {}
        result = run_portfolio_backtest(
            frames, strategy, signals=decisions, bar_times=clocks,
            start=clock[1].open, end=clock[-1].close,
            effective_starts={s: items[1].open for s, items in clocks.items()},
            allocation_mode="holding_slots", initial_available_holdings=slots,
            execution_engine=engine, engine_diagnostics=diagnostics, report_mode=report_mode, **kwargs,
        )
        assert diagnostics["execution_engine_used"] == engine, diagnostics
        return result

    reference, actual = run("python"), run("native")
    for field in fields(reference):
        expected, value = getattr(reference, field.name), getattr(actual, field.name)
        if isinstance(expected, pl.DataFrame):
            assert_frame_equal(value, expected, check_exact=True)
        else:
            assert value == expected, field.name
    return actual


@pytest.mark.parametrize("report_mode", REPORT_MODES)
def test_pending_exit_keeps_original_decision_and_releases_slots_before_entries(report_mode):
    # Z's signal cannot execute on two consecutive opens. At the retry its
    # sale funds Y's losing cover before A and B fill and C hits capacity.
    frames = {
        "Z": bars(TIMES, "Z", volume=[1, 1, 0, 0, 1, 1]),
        "Y": bars(TIMES, "Y", prices=[100, 100, 100, 100, 222, 222]),
        "C": bars(TIMES, "C", prices=[1.234567890123456e-8] * 6),
        **{s: bars(TIMES, s) for s in "BA"},
    }
    decisions = dict(Z=signals(6, buy=[0, 3], sell=[1]), Y=signals(6, short=[0], cover=[3]),
                     A=signals(6, buy=[3]), B=signals(6, short=[3]), C=signals(6, short=[3]))
    result = _compare(
        frames, decisions, report_mode=report_mode,
        settings=ExecutionSettings(initial_cash=1001.25, fractional_shares=True, slippage_bps=12.35,
                                   commission_fixed=0.012345671, commission_bps=2.7),
        entry_readiness={s: np.ones(6, dtype=bool) for s in frames},
    )
    retry = result.trades.filter(pl.col("timestamp") == TIMES[4])
    assert retry["symbol"].to_list() == ["Z", "Y", "A", "B"]
    assert retry["decision_bar_timestamp"][0] == TIMES[1]
    assert result.metrics["rejected_order_count"] == 2
    assert result.open_positions["symbol"].to_list() == ["A", "B"]


def test_unfunded_long_sale_rejected_while_short_cover_can_overdraw():
    frames = {"A": bars(TIMES, "A", prices=[100, 100, 5, 5, 5, 5]),
              "B": bars(TIMES, "B", prices=[100, 100, 300, 300, 300, 300]),
              "C": bars(TIMES, "C")}
    decisions = dict(A=signals(6, buy=[0], sell=[1]), B=signals(6, short=[0], cover=[1]),
                     C=signals(6, buy=[1]))
    result = _compare(frames, decisions, settings=ExecutionSettings(initial_cash=220, commission_fixed=10))
    assert result.orders.tail(3).select("symbol", "reason").rows() == [
        ("A", "sale_proceeds_cannot_cover_fees"), ("B", ""), ("C", "insufficient_cash"),
    ]
    assert result.metrics["cash_deficit"] == 110


def test_fractional_zero_requests_and_minimum_budget_rejections():
    frames = {s: bars(TIMES, s, prices=[1e16 if s in "AB" else 10.] * 6) for s in "ABCD"}
    decisions = {s: signals(6, buy=[0]) if s in "AC" else signals(6, short=[0]) for s in frames}
    result = _compare(frames, decisions, settings=ExecutionSettings(
        initial_cash=8, fractional_shares=True, slippage_bps=20, minimum_trade_budget=5,
    ))
    assert result.orders["reason"].to_list() == ["insufficient_cash"] + ["below_minimum_trade_budget"] * 3
    assert result.trades.is_empty()


@pytest.mark.parametrize("overnight", [True, False])
def test_prior_screen_or_forced_close_still_due_after_zero_volume(overnight):
    frames = {"A": bars(WEEKEND, "A", volume=[1, 1, 0, 0, 1])}
    decision = signals(buy=[0])
    decision.screen_exit = np.array([False, False, False, True, False])
    decision.screen_exit_close = lambda i: WEEKEND[2] + STEP
    decision.explain_screen_exit = lambda i: '{"screen":"failed"}'
    result = _compare(frames, {"A": decision}, options=dict(allow_overnight=overnight),
                      entry_readiness={"A": np.ones(5, dtype=bool)})
    assert result.completed_trades.select("exit_timestamp", "exit_reason").rows() == [
        (WEEKEND[4], "screen_failure" if overnight else "session_close"),
    ]


def test_trailing_stop_double_cross_and_overnight_gap_take_priority_over_signals():
    frames = {
        "A": bars(WEEKEND, "A", prices=[100, 100, 106, 100, 100],
                  high=[100, 110, 120, 100, 100], low=[100, 100, 104, 100, 100]),
        "B": bars(WEEKEND, "B", prices=[100, 100, 95, 110, 110],
                  low=[100, 95, 90, 110, 110]),
    }
    decisions = dict(A=signals(buy=[0, 2]), B=signals(short=[0], cover=[2]))
    result = _compare(frames, decisions, options=dict(stop_loss=.02, trailing_stop=.05, take_profit=.15))
    assert result.completed_trades.select("symbol", "exit_reason", "outcome", "exit_price").rows() == [
        ("A", "trailing_stop", "inconclusive", 104.5), ("B", "trailing_stop", "loss", 110),
    ]
    assert result.open_positions.is_empty()


@pytest.mark.parametrize("report_mode", REPORT_MODES)
@pytest.mark.parametrize("fractional", [False, True])
def test_seeded_mixed_prices_risk_and_late_listings(report_mode, fractional):
    rng = np.random.default_rng(20261225)
    stamps = [MONDAY + i * STEP for i in range(26)]
    frames, decisions, ready, observed = {}, {}, {}, {}
    for offset, symbol in enumerate("GFEDCBA"):
        local = stamps[offset:]
        n = len(local)
        prices = rng.integers(9000, 11000, n)
        frames[symbol] = bars(
            local, symbol, prices=(prices / 100).tolist(),
            high=((prices + rng.integers(0, 500, n)) / 100).tolist(),
            low=((prices - rng.integers(0, 500, n)) / 100).tolist(),
            volume=rng.integers(0, 8, n).tolist(),
        )
        side = rng.integers(0, 3, n)
        decisions[symbol] = signals(n, buy=np.flatnonzero(side == 1), short=np.flatnonzero(side == 2),
                                    sell=np.flatnonzero(rng.random(n) < .3),
                                    cover=np.flatnonzero(rng.random(n) < .3))
        ready[symbol] = rng.random(n) < .9
        observed[symbol] = rng.random(n) < .9
    result = _compare(
        frames, decisions, slots=3, report_mode=report_mode, entry_readiness=ready, observed=observed,
        options=dict(stop_loss=.09, trailing_stop=.065, take_profit=.08, allow_overnight=False),
        settings=ExecutionSettings(initial_cash=1234.56, fractional_shares=fractional,
                                   commission_fixed=.015, commission_bps=3.25, slippage_bps=7.5),
    )
    assert result.metrics["long_trades"] > 0 and result.metrics["short_trades"] > 0
    assert result.metrics["rejected_order_count"] > 0
