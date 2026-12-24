"""Execution at real session boundaries with prepared completed-bar signals."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from research.backtesting import ExecutionSettings
from research.backtesting.portfolio import run_portfolio_backtest
from research.instruments import ExpectedBar
from research.strategies import UnifiedStrategy
from research.strategies.rules import prepare_signals


STEP = timedelta(minutes=15)
FRIDAY = datetime(2024, 6, 7, 19, 15, tzinfo=UTC)  # 15:15 Eastern
MONDAY = datetime(2024, 6, 10, 13, 30, tzinfo=UTC)
WEEKEND = [FRIDAY, FRIDAY + STEP, FRIDAY + 2 * STEP, MONDAY, MONDAY + STEP]


def signals(length=5, *, buy=(), sell=(), short=(), cover=()):
    def flags(indices):
        return np.isin(np.arange(length), indices)

    return SimpleNamespace(long_entry=flags(buy), short_entry=flags(short),
                           exit_long=flags(sell), exit_short=flags(cover),
                           explain=lambda i: json.dumps(dict(bar=i)))


def bars(stamps, symbol, *, prices=None, high=None, low=None, volume=None):
    prices = prices or [100] * len(stamps)
    return pl.DataFrame(dict(timestamp=stamps, symbol=[symbol] * len(stamps),
                             open=prices, high=high or prices, low=low or prices, close=prices,
                             volume=volume or [100] * len(stamps)))


def simulate(prepared, *, stamps=WEEKEND, values=None, options=None, **kwargs):
    strategy = UnifiedStrategy(
        factors=[], rules=[dict(name="buy", timeframe="15m", role="entry", condition=dict(op="always"))],
        **(options or {}),
    )
    frames = {s: bars(stamps, s, **(values or {})) for s in prepared}
    clock = tuple(ExpectedBar(t, t, t + STEP) for t in stamps)
    return run_portfolio_backtest(
        frames, strategy, signals=prepared, start=stamps[1], end=stamps[-1] + STEP,
        bar_times=kwargs.pop("bar_times", {s: clock for s in prepared}), **kwargs,
    )


def test_hold_across_weekend_and_exit_on_later_signal_with_no_same_open_reentry():
    result = simulate({"A": signals(buy=[0, 3], sell=[3])},
                      values=dict(prices=[100, 100, 102, 110, 108]))
    assert result.trades["timestamp"].to_list() == [FRIDAY + STEP, MONDAY + STEP]
    assert result.trades["decision_bar_timestamp"].to_list() == [FRIDAY, MONDAY]
    assert result.trades["price"].to_list() == [100, 108]
    assert result.trades["exit_reason"].to_list() == [None, "signal"]
    assert result.completed_trades["exit_reason"].to_list() == ["signal"]
    assert result.metrics["total_pnl"] == 800
    for table in (result.orders, result.trades):
        assert [json.loads(e)["bar"] for e in table["signal_evidence"]] == [0, 3]


def test_final_session_bar_entry_expires_but_exit_carries_to_next_open():
    clock = {t: (t, t + STEP) for t in WEEKEND}
    result = simulate({"A": signals(buy=[0], sell=[2]), "B": signals(buy=[2, 3])},
                      bar_times={"A": clock, "B": clock})
    assert result.trades.select("symbol", "side", "timestamp").rows() == [
        ("A", "buy", FRIDAY + STEP), ("A", "sell", MONDAY), ("B", "buy", MONDAY + STEP),
    ]
    assert result.trades["decision_timestamp"][1] == FRIDAY + 3 * STEP
    assert result.open_positions["symbol"].to_list() == ["B"]


@pytest.mark.parametrize("allocation,budget", [
    ("per_entry", 5000), ("fixed_tenth", 1000), ("holding_slots", 10000),
])
def test_exit_releases_cash_and_slots_before_alphabetically_earlier_entry(allocation, budget):
    result = simulate({"A": signals(buy=[1]), "B": signals(buy=[0, 1], sell=[1])},
                      allocation_mode=allocation, initial_available_holdings=1)
    assert result.orders.select("symbol", "position_action").rows() == [
        ("B", "entry"), ("B", "exit"), ("A", "entry"),
    ]
    assert result.trades["entry_budget"][0] == budget
    assert result.trades["timestamp"][1] == result.trades["timestamp"][2]
    assert result.open_positions["symbol"].to_list() == ["A"]


@pytest.mark.parametrize("options,reason", [
    ({"allow_overnight": False}, "session_close"),
    ({"max_holding_days": 1}, "max_holding_days"),
])
def test_holding_exits_use_exchange_early_close_and_ignore_truncated_end(options, reason):
    early_close = datetime(2024, 11, 29, 18, tzinfo=UTC)
    stamps = [early_close - n * STEP for n in (3, 2, 1)]
    partial = simulate({"A": signals(2, buy=[0])}, stamps=stamps[:2], options=options)
    assert partial.open_positions.height == 1
    full = simulate({"A": signals(3, buy=[0])}, stamps=stamps, options=options)
    assert full.completed_trades.select("exit_timestamp", "exit_reason").rows() == [
        (early_close, reason),
    ]


def test_holding_days_count_sessions_including_entry_day_and_exclude_weekend():
    stamps = WEEKEND[:3] + [MONDAY + i * STEP for i in range(26)]
    result = simulate({"A": signals(len(stamps), buy=[0])}, stamps=stamps,
                      options={"max_holding_days": 2})
    assert result.completed_trades["exit_timestamp"].item() == MONDAY + 26 * STEP


def test_zero_volume_forced_close_remains_due_at_next_open():
    result = simulate({"A": signals(buy=[0])}, options={"allow_overnight": False},
                      values=dict(volume=[100, 100, 0, 100, 100], prices=[100, 100, 100, 99, 99]))
    assert result.orders["status"].to_list() == ["filled", "rejected", "filled"]
    assert result.orders["reason"][1] == "no_reported_volume"
    assert result.trades["timestamp"][-1] == MONDAY
    assert result.metrics["total_pnl"] == -100


@pytest.mark.parametrize("is_short,gap,reason", [
    (False, 70, "stop_loss"), (False, 130, "take_profit"),
    (True, 130, "stop_loss"), (True, 70, "take_profit"),
])
def test_overnight_gap_executes_protective_order_at_observed_open(is_short, gap, reason):
    decision = signals(short=[0], cover=[2]) if is_short else signals(buy=[0], sell=[2])
    result = simulate({"A": decision}, values=dict(prices=[100, 100, 100, gap, gap]),
                      options=dict(enable_shorts=is_short, stop_loss=0.1, take_profit=0.2))
    assert result.completed_trades.select("exit_timestamp", "exit_reason", "exit_price").rows() == [
        (MONDAY, reason, gap),
    ]
    assert result.metrics["total_pnl"] == (3000 if reason == "take_profit" else -3000)


def test_intrabar_double_cross_preserves_conservative_bracket_policy():
    result = simulate({"A": signals(buy=[0, 1])}, options=dict(stop_loss=0.1, take_profit=0.2),
                      values=dict(low=[100, 89, 100, 100, 100], high=[100, 125, 100, 100, 100]))
    assert result.completed_trades.select("outcome", "exit_timestamp", "exit_price").rows() == [
        ("inconclusive", FRIDAY + 2 * STEP, 90),
    ]
    assert result.open_positions.is_empty()


def test_breakeven_after_fees_counts_separately_from_wins_and_losses():
    # Nine shares gain $2 each, exactly offsetting the two $9 commissions.
    result = simulate({"A": signals(buy=[0], sell=[1])},
                      settings=ExecutionSettings(initial_cash=1000, commission_fixed=9),
                      values=dict(prices=[100, 100, 102, 102, 102]))
    assert result.completed_trades.select("net_pnl", "outcome").rows() == [(0, "breakeven")]
    assert result.trades["outcome"][-1] == "breakeven"
    assert result.metrics["breakeven"] == 1
    assert all(result.metrics[name] == 0 for name in ("wins", "losses", "inconclusive"))


def test_fractional_short_signal_exit_reconciles_costs():
    settings = ExecutionSettings(initial_cash=501, fractional_shares=True, slippage_bps=100,
                                 commission_fixed=2)
    result = simulate({"A": signals(short=[0], cover=[1])}, settings=settings,
                      options={"enable_shorts": True}, values=dict(prices=[100, 100, 80, 80, 80]))
    assert result.trades.select("side", "price").rows() == [("sell", 99), ("buy", 80.8)]
    trade = result.completed_trades.row(0, named=True)
    profit = Decimal("4.99") * Decimal("18.2") - 4
    assert Decimal(trade["net_pnl_exact"]) == profit
    assert Decimal(result.equity["cash_exact"][-1]) == settings.initial_cash + profit
    assert trade["stop_price"] is None and trade["win_price"] is None


def test_invalid_prepared_arrays_and_shifted_calendars_rejected():
    with pytest.raises(ValueError, match="one boolean"):
        simulate({"A": signals(4)})
    with pytest.raises(ValueError, match="enable_shorts"):
        simulate({"A": signals(short=[0])})
    with pytest.raises(ValueError, match="calendar grid"):
        simulate({"A": signals()}, bar_times={"A": tuple(
            ExpectedBar(t + STEP, t + STEP, t + 2 * STEP) for t in WEEKEND)})


def test_prior_screen_failure_retries_after_zero_volume_and_uses_only_daily_evidence():
    strategy = UnifiedStrategy(factors=[dict(id="vol", name="volume", timeframe="1d")], rules=[
        dict(name="liquidity", timeframe="1d", role="filter", condition=dict(op="gt", factor="vol", value=50)),
        dict(name="buy", timeframe="15m", role="entry", condition=dict(op="always"),
             depends_on=["liquidity"]),
    ], exit_on_screen_failure="liquidity")
    labels = [datetime(2024, 6, d, tzinfo=UTC) for d in (6, 7)]
    daily = SimpleNamespace(
        bars={"A": tuple(ExpectedBar(t, t + timedelta(hours=13.5), t + timedelta(hours=20)) for t in labels)},
        frames={"A": bars(labels, "A", volume=[100, 25])})
    execution = SimpleNamespace(
        bars={"A": tuple(ExpectedBar(t, t, t + STEP) for t in WEEKEND)},
        frames={"A": bars(WEEKEND, "A", volume=[100, 100, 100, 0, 100])})
    prepared = prepare_signals(strategy, {"1d": daily, "15m": execution})
    result = run_portfolio_backtest(execution.frames, strategy, signals=prepared, start=WEEKEND[1],
                                    end=WEEKEND[-1] + STEP, bar_times=execution.bars)
    assert result.orders["status"].to_list() == ["filled", "rejected", "filled"]
    row = result.trades.row(-1, named=True)
    assert row["exit_reason"] == "screen_failure"
    assert row["decision_timestamp"] == FRIDAY + 3 * STEP
    assert row["decision_bar_timestamp"] == labels[1]
    assert row["timestamp"] == MONDAY + STEP
    assert list(json.loads(row["signal_evidence"])) == ["liquidity"]


def test_late_ipo_keeps_local_clock_indices_and_does_not_reduce_earlier_budget():
    strategy = UnifiedStrategy(factors=[], rules=[
        dict(name="buy", timeframe="15m", role="entry", condition=dict(op="always")),
    ])
    clock = tuple(ExpectedBar(t, t, t + STEP) for t in WEEKEND)
    result = run_portfolio_backtest(
        {"A": bars(WEEKEND, "A"), "B": bars(WEEKEND[-2:], "B")}, strategy,
        signals={"A": signals(buy=[0], sell=[1]), "B": signals(2, buy=[0])},
        start=WEEKEND[1], end=WEEKEND[-1] + STEP, effective_starts={"B": WEEKEND[-1]},
        bar_times={"A": clock, "B": clock[-2:]},
    )
    assert result.trades["entry_budget"][0] == 10000
    assert result.open_positions.select("symbol", "entry_index", "entry_timestamp").rows() == [
        ("B", 1, WEEKEND[-1]),
    ]
