"""Hand-calculated execution and causal-accounting regression tests."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
import math

import polars as pl
import pytest

from backtest_helpers import EveryBar
from research.backtesting import ExecutionSettings, compare_results, run_portfolio_backtest
from research.backtesting.execution import rebalance
from research.strategies import UnifiedStrategy
from research.strategies.rules import prepare_signals
from signal_examples import always, momentum, simulate, snapshot

BASE = datetime(2025, 1, 2, 14, 30, tzinfo=UTC)


def bars(opens, closes=None):
    opens = [float(value) for value in opens]
    if closes is None:
        closes = opens
    closes = [float(value) for value in closes]
    return pl.DataFrame({
        "timestamp": [BASE + timedelta(hours=i) for i in range(len(opens))],
        "symbol": ["AAPL"] * len(opens),
        "open": opens,
        "high": [max(a, b) for a, b in zip(opens, closes)],
        "low": [min(a, b) for a, b in zip(opens, closes)],
        "close": closes,
        "volume": [100.0] * len(opens),
    }).with_columns(pl.col("timestamp").cast(pl.Datetime("ms", "UTC")), pl.col("open", "high", "low", "close").cast(pl.Float64))


def run(frame, strategy=None, **kwargs):
    return simulate({"AAPL": frame}, strategy or always(), start=BASE + timedelta(hours=1),
                    end=BASE + timedelta(hours=frame.height), **kwargs)


def run_hook(frame, strategy):
    return run_portfolio_backtest({"AAPL": frame}, strategy, start=BASE + timedelta(hours=1),
                                  end=BASE + timedelta(hours=frame.height))


def test_gap_up_uses_actual_open_and_includes_fee_in_affordability():
    frame = bars([90, 101])
    result = run(frame, settings=ExecutionSettings(initial_cash=1000, commission_fixed=1))
    fill = result.trades.row(0, named=True)
    assert fill["quantity"] == 9
    assert fill["cash"] == 90
    assert fill["fees"] == 1
    assert fill["price"] == 101
    assert result.orders["requested_quantity"][0] == 9
    assert result.metrics["final_equity"] == 999
    assert result.metrics["total_return"] == pytest.approx(-0.001)
    assert result.metrics["max_drawdown"] == pytest.approx(0.001)


def test_buy_reduced_for_fees_and_slippage_then_sell_correctly():
    result = run(bars([10, 10, 12]), always(exit_next=True), settings=ExecutionSettings(initial_cash=100, commission_fixed=1, commission_bps=100, slippage_bps=100))
    buy, sell = result.trades.to_dicts()
    assert buy["price_exact"] == "10.100"
    assert buy["quantity"] == 9
    assert Decimal(buy["fees_exact"]) == Decimal("1.909")
    assert Decimal(buy["cash_exact"]) == Decimal("7.191")
    assert result.orders["status"][0] == "reduced"
    assert sell["side"] == "sell" and sell["quantity"] == 9
    assert Decimal(sell["price_exact"]) == Decimal("11.88")
    assert Decimal(sell["fees_exact"]) == Decimal("2.0692")
    assert Decimal(sell["cash_exact"]) == Decimal("112.0418")
    assert result.metrics["open_shares"] == 0


def test_no_warmup_trades_and_next_open_only():
    result = run(bars([10, 20, 30]))
    assert result.trades["timestamp"][0] == BASE + timedelta(hours=1)
    assert result.trades["decision_bar_timestamp"][0] == BASE
    assert result.trades["decision_timestamp"][0] == BASE + timedelta(hours=1)
    assert result.trades["price"][0] == 20
    assert result.equity["phase"].to_list() == ["initial", "close", "close"]
    assert result.metrics["open_shares"] > 0
    assert result.metadata["end_position_policy"] == "mark_to_market_at_last_close"


def test_exact_cash_does_not_accumulate_binary_float_error():
    result = run(bars([0.1, 0.1, 0.1]), always(exit_next=True), settings=ExecutionSettings(initial_cash=0.3))
    assert result.trades["quantity"].to_list() == [3, 3]
    assert Decimal(result.trades["cash_exact"][0]) == 0
    assert Decimal(result.trades["cash_exact"][1]) == Decimal("0.3")


def test_tiny_commission_rounds_up_without_negative_cash():
    result = run(bars([1, 1]), settings=ExecutionSettings(initial_cash=10, commission_bps=Decimal("0.000000001")))
    assert result.trades["quantity"][0] == 9
    assert Decimal(result.trades["fees_exact"][0]) == Decimal("0.00000001")
    assert Decimal(result.trades["cash_exact"][0]) >= 0


def test_buy_rejection_is_recorded_and_empty_trades_have_schema():
    result = run(bars([100, 100]), settings=ExecutionSettings(initial_cash=100, commission_fixed=100))
    assert result.trades.is_empty()
    assert "fees_exact" in result.trades.columns
    assert result.orders["reason"][0] == "insufficient_cash"
    assert result.metrics["final_equity"] == 100


def test_sale_that_cannot_pay_fee_is_rejected_not_negative():
    result = run(bars([10, 10, 0.01]), always(exit_next=True), settings=ExecutionSettings(initial_cash=21, commission_fixed=10))
    assert result.trades.height == 1
    assert result.orders["reason"][-1] == "sale_proceeds_cannot_cover_fees"
    assert result.equity["cash"][-1] == 1
    assert result.equity["holdings"][-1] == 1


def test_all_cash_no_trade_is_valid_and_comparable():
    no_entry = UnifiedStrategy(execution_timeframe="1h",
                               factors=[dict(id="price", name="close", lookback=1)],
                               rules=[dict(name="buy", role="entry", condition=dict(op="lt", factor="price", value=0))])
    result = run(bars([10, 20]), no_entry)
    assert result.metrics["total_return"] == 0
    assert result.metrics["max_drawdown"] == 0
    assert result.orders.is_empty()
    assert compare_results([result])["symbol"].to_list() == ["PORTFOLIO"]


@pytest.mark.parametrize("values", [[-1., 0.], [1.01, 0.], [math.inf, 0.], [math.nan, 0.], [True], ["0.5", "1.0"]])
def test_invalid_signal_never_executes(values):
    data = snapshot({"AAPL": bars([10, 20])})
    strategy = always()
    signals = prepare_signals(strategy, {"1h": data})
    signals["AAPL"].long_entry = values
    with pytest.raises(ValueError, match="one boolean per execution bar"):
        run_portfolio_backtest(data.frames, strategy, bar_times=data.bars, signals=signals,
                               start=BASE + timedelta(hours=1), end=BASE + timedelta(hours=2))


@pytest.mark.parametrize("kwargs", [{"initial_cash": 0}, {"initial_cash": -1}, {"initial_cash": True}, {"commission_fixed": -1}, {"commission_bps": math.nan}, {"slippage_bps": math.inf}, {"slippage_bps": 10000}])
def test_invalid_execution_settings(kwargs):
    with pytest.raises(ValueError):
        ExecutionSettings(**kwargs)


def test_future_prices_do_not_change_earlier_orders_or_trades():
    original = bars([10, 11, 12, 13, 14, 15, 16])
    changed = bars([10, 11, 12, 13, 14, 999, 3])
    kwargs = {"start": BASE + timedelta(hours=2), "end": BASE + timedelta(hours=7), "settings": ExecutionSettings(initial_cash=1000)}
    first = simulate({"AAPL": original}, momentum(), **kwargs)
    second = simulate({"AAPL": changed}, momentum(), **kwargs)
    boundary = BASE + timedelta(hours=5)
    assert first.trades.filter(pl.col("timestamp") < boundary).equals(second.trades.filter(pl.col("timestamp") < boundary))
    assert first.orders.filter(pl.col("timestamp") < boundary).equals(second.orders.filter(pl.col("timestamp") < boundary))


def test_strategy_never_receives_execution_bar_or_future_rows():
    observed = []

    class Inspect(EveryBar):
        def entry_signal(self, history):
            observed.append(history["timestamp"].to_list())
            return False

    frame = bars([10, 20, 30, 40])
    run_hook(frame, Inspect())
    assert observed == [frame["timestamp"][:i].to_list() for i in range(1, frame.height)]


def test_strategy_mutation_does_not_change_prices_or_other_run():
    class Mutate(EveryBar):
        calls = 0

        def entry_signal(self, history):
            self.calls += 1
            history.replace_column(history.get_column_index("close"), pl.Series("close", [999.0] * history.height))
            return True

    source = bars([10, 20, 30])
    saved = source.clone()
    strategy = Mutate()
    first = run_hook(source, strategy)
    second = run_hook(source, strategy)
    assert source.equals(saved)
    assert first.equity.equals(second.equity)
    assert strategy.calls == 0
    assert first.trades["price"][0] == 20


def test_mutating_declared_config_is_rejected():
    class MutateConfig(EveryBar):
        def entry_signal(self, history):
            self.config = {"changed": True}
            return True

    with pytest.raises(ValueError, match="configuration"):
        run_hook(bars([10, 20]), MutateConfig())


def test_insufficient_warmup_and_multiple_symbols_fail():
    with pytest.raises(ValueError, match="warm-up"):
        run(bars([10, 20, 30]), momentum(2))
    mixed = bars([10, 20]).with_columns(pl.Series("symbol", ["AAPL", "MSFT"]))
    with pytest.raises(ValueError, match="keyed ticker"):
        run(mixed)


def test_many_rebalances_keep_ledger_nonnegative_and_accounting_exact():
    settings = ExecutionSettings(initial_cash=1000, commission_fixed=0.37, commission_bps=7, slippage_bps=13)
    cash, holdings = settings.initial_cash, 0
    for i, allocation in enumerate([0.0, 0.5, 1.0, 0.2] * 25):
        price = Decimal(10 + (i * 17) % 31)
        before = cash + holdings * price
        fill = rebalance(cash, holdings, price, allocation, settings)
        if fill is None:
            continue
        cash, holdings = fill.cash, fill.holdings
        assert cash >= 0 and holdings >= 0
        assert fill.quantity > 0
        slippage = fill.quantity * abs(fill.price - price)
        assert cash + holdings * price == before - fill.fees - slippage


def test_repeated_trades_mark_to_market_at_each_actual_close():
    frame = bars([10, 11, 12, 13, 14, 15], [10, 9.5, 12.5, 14, 14, 12])
    result = run(frame, always(exit_next=True), settings=ExecutionSettings(initial_cash=1000, commission_fixed=0.37))
    assert result.trades["side"].to_list() == ["buy", "sell", "buy", "sell", "buy"]
    for row, mark in zip(result.equity.to_dicts(), frame["close"], strict=True):
        assert Decimal(row["cash_exact"]) >= 0 and row["holdings"] >= 0
        assert Decimal(row["equity_exact"]) == Decimal(row["cash_exact"]) + row["holdings"] * Decimal(str(mark))


def test_simultaneous_entry_rules_share_one_capital_allocation():
    combined = UnifiedStrategy(execution_timeframe="1h", factors=[],
                               rules=[dict(name=name, role="entry", condition=dict(op="always"))
                                      for name in ("buy_a", "buy_b")])
    result = run(bars([10, 10]), combined, settings=ExecutionSettings(initial_cash=100),
                 allocation_mode="fixed_tenth", entry_percentage=50)
    assert result.trades.height == 1
    assert result.trades["quantity"][0] == 5
    assert result.trades["cash"][0] == 50


def test_actual_calendar_times_for_daily_labels():
    labels = [datetime(2025, 1, day, tzinfo=UTC) for day in (2, 3)]
    frame = bars([10, 20]).with_columns(pl.Series("timestamp", labels, dtype=pl.Datetime("ms", "UTC")))
    times = {label: (label + timedelta(hours=14, minutes=30), label + timedelta(hours=21)) for label in labels}
    result = simulate({"AAPL": frame}, always("1d"), start=labels[1], end=labels[1] + timedelta(days=1), intervals=times)
    fill = result.trades.row(0, named=True)
    assert fill["timestamp"] == times[labels[1]][0]
    assert fill["decision_timestamp"] == times[labels[0]][1]
    assert fill["bar_timestamp"] == labels[1]
    assert result.equity["valuation_time"][-1] == times[labels[1]][1]


def test_calendar_rejects_incomplete_or_overlapping_bar():
    frame = bars([10, 20])
    times = {BASE: (BASE, BASE + timedelta(hours=1)), BASE + timedelta(hours=1): (BASE + timedelta(hours=1), BASE + timedelta(hours=3))}
    with pytest.raises(ValueError, match="complete"):
        run(frame, intervals=times)
    times[BASE] = (BASE, BASE + timedelta(hours=2))
    with pytest.raises(ValueError, match="overlap"):
        run(frame, intervals=times)


def test_fine_query_boundaries_do_not_truncate():
    frame = bars([10, 20, 30])
    result = simulate({"AAPL": frame}, always(), start=BASE + timedelta(hours=1, microseconds=1), end=BASE + timedelta(hours=3))
    assert result.trades["timestamp"][0] == BASE + timedelta(hours=2)


def test_extreme_share_count_and_nonfinite_output_rejected():
    with pytest.raises(ValueError, match="share count"):
        run(bars([1, 1e-300]))
    with pytest.raises(ValueError, match="display range"):
        run(bars([1, 1, 1e308]), always(), settings=ExecutionSettings(initial_cash=100))


def test_execution_settings_bound_decimal_precision():
    with pytest.raises(ValueError, match="decimal places"):
        ExecutionSettings(initial_cash=Decimal("1e-1000"))


def test_zero_volume_prevents_buy_execution():
    frame = bars([10, 10]).with_columns(pl.Series("volume", [100.0, 0.0]))
    result = run(frame, settings=ExecutionSettings(initial_cash=100, commission_fixed=1))
    assert result.trades.is_empty()
    assert result.orders["reason"][0] == "no_reported_volume"
    assert result.equity["cash"][-1] == 100
    assert result.equity["holdings"][-1] == 0


def test_zero_volume_prevents_sell_but_marks_position_to_market():
    frame = bars([10, 10, 20]).with_columns(pl.Series("volume", [100.0, 100.0, 0.0]))
    result = run(frame, always(exit_next=True), settings=ExecutionSettings(initial_cash=100))
    assert result.trades.height == 1
    assert result.orders["reason"][-1] == "no_reported_volume"
    assert result.equity["holdings"][-1] == 10
    assert result.metrics["final_equity"] == 200
