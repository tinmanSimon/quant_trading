"""Trailing stop orders use completed, tradable bars on the execution clock."""

import pytest

from data_pipeline import DataRequest
from research import Research, UnifiedStrategy, load_files
from research.backtesting import ExecutionSettings
from research.strategies import load_strategy
from test_file_definitions import catalog
from test_mtf_portfolio import MONDAY, STEP, bars, signals, simulate


TIMES = [MONDAY + i * STEP for i in range(5)]


def test_trailing_examples_use_only_entry_rules_and_expected_feeds():
    library = load_files("examples/alphas.py", "examples/strategies.py")
    for key, timeframes in [("trailing_15m", {"15m"}), ("trailing_15m_1h_4h", {"15m", "1h", "4h"})]:
        strategy = library.resolve(key)
        assert set(strategy.lookbacks) == timeframes
        assert strategy.worker.trailing_stop == 0.05
        assert {rule["role"] for rule in strategy.rules} - {"filter"} == {"entry"}


def test_file_callbacks_see_the_tightened_price_and_gap_exits_keep_entry_evidence(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    frame = bars(TIMES, "A", prices=[100, 100, 106, 108, 106], high=[100, 110, 109, 112, 107])
    research.pipeline.ingest_frame(DataRequest("A", MONDAY, TIMES[-1] + STEP, timeframe="15m"), frame)
    strategy = catalog(tmp_path, "alphas = AlphaLibrary()", """
        strategy = Strategy("test", "Dynamic exit", "15m")
        strategy.position_management(trailing_stop=0.05)

        @strategy.buy()
        def enter(ctx):
            return True

        @strategy.sell()
        def inspect_stop(ctx):
            # At 14:00 and 14:15 the highest completed high was 110.
            # The next higher high of 112 first becomes known at 14:30.
            expected = 106.40 if ctx.timestamp.minute == 30 else 104.50
            assert ctx.position.stop_price == expected
            return False
    """).resolve("test")
    run = research.backtest(["A"], strategies=[strategy], start=TIMES[1], end=TIMES[-1] + STEP)
    result, = research.load_run(run.run_id).results
    entry, exit_order = result.orders.to_dicts()
    assert entry["signal_evidence"] == exit_order["signal_evidence"]
    assert exit_order["stop_price"] == 106.4 and exit_order["stop_updated_at"] == TIMES[4]
    assert exit_order["price"] == 106 and exit_order["exit_reason"] == "trailing_stop"


@pytest.mark.parametrize("short,prices,high,low,initial,final", [
    (False, [100, 100, 117, 117, 116], [100, 110, 120, 117, 118], [100, 99, 110, 114, 113], 95, 114),
    (True, [100, 100, 83, 83, 84], [100, 101, 90, 84, 85], [100, 90, 80, 83, 83], 105, 84),
])
def test_trail_tightens_only_after_close_and_never_loosens(short, prices, high, low, initial, final):
    # The first two bars cross their own *future* stop. The third pulls back
    # and touches the active level exactly. Only the fourth crosses it.
    result = simulate(
        {"A": signals(short=[0]) if short else signals(buy=[0])}, stamps=TIMES,
        values=dict(prices=prices, high=high, low=low),
        options=dict(trailing_stop=0.05, enable_shorts=short),
    )
    assert result.completed_trades.select(
        "initial_stop_price", "stop_price", "exit_price", "exit_timestamp", "exit_reason", "outcome"
    ).rows() == [(initial, final, final, TIMES[4] + STEP, "trailing_stop", "win")]
    assert result.trades["side"].to_list() == (["sell", "buy"] if short else ["buy", "sell"])
    for table in (result.orders, result.trades):
        assert table.select("stop_price", "stop_updated_at").rows() == [
            (initial, TIMES[1]), (final, TIMES[3]),
        ]
    assert result.metrics["total_pnl"] == abs(100 - final) * 100


@pytest.mark.parametrize("fixed,initial,reason", [
    (None, 95, "trailing_stop"),
    (0.10, 95, "trailing_stop"),
    (0.02, 98, "stop_loss"),
])
def test_entry_bar_starts_with_tighter_stop_at_open_before_slippage(fixed, initial, reason):
    result = simulate(
        {"A": signals(2, buy=[0])}, stamps=TIMES[:2],
        values=dict(high=[100, 120], low=[100, 94]),
        options=dict(stop_loss=fixed, trailing_stop=0.05), settings=ExecutionSettings(slippage_bps=100),
    )
    trade, = result.completed_trades.to_dicts()
    assert trade["entry_open"] == 100 and trade["entry_price"] == 101
    assert trade["initial_stop_price"] == trade["stop_price"] == initial
    assert trade["exit_reason"] == reason
    assert trade["exit_price"] == pytest.approx(initial * 0.99)


def test_gap_through_trail_beats_sell_signal_and_reentry_starts_fresh():
    # The standard fixture bridges Friday to Monday between bars 2 and 3.
    result = simulate(
        {"A": signals(buy=[0, 3], sell=[2])},
        values=dict(prices=[100, 100, 113, 80, 80], high=[100, 110, 120, 81, 82]),
        options=dict(stop_loss=0.02, trailing_stop=0.05),
    )
    assert result.completed_trades.select(
        "initial_stop_price", "stop_price", "exit_timestamp", "exit_price", "exit_reason"
    ).rows() == [(98, 114, MONDAY, 80, "trailing_stop")]
    assert result.open_positions.select("entry_timestamp", "initial_stop_price", "stop_price", "stop_type").rows() == [
        (MONDAY + STEP, 78.4, 78.4, "stop_loss"),
    ]


@pytest.mark.parametrize("low,reason,price,outcome", [
    (105, "take_profit", 115, "win"),
    (104, "trailing_stop", 104.5, "inconclusive"),
])
def test_target_ambiguity_uses_stop_active_at_bar_open(low, reason, price, outcome):
    result = simulate(
        {"A": signals(3, buy=[0])}, stamps=TIMES[:3],
        values=dict(prices=[100, 100, 106], high=[100, 110, 120], low=[100, 99, low]),
        options=dict(trailing_stop=0.05, take_profit=0.15),
    )
    assert result.completed_trades.select("stop_price", "exit_reason", "exit_price", "outcome").rows() == [
        (104.5, reason, price, outcome),
    ]


@pytest.mark.parametrize("observed,volume", [(True, 0), (False, 100)])
def test_untradable_extreme_does_not_move_stop(observed, volume):
    result = simulate(
        {"A": signals(4, buy=[0])}, stamps=TIMES[:4],
        values=dict(high=[100, 102, 130, 101], volume=[100, 100, volume, 100]),
        observed={"A": [True, True, observed, True]}, options=dict(trailing_stop=0.05),
    )
    assert result.completed_trades.is_empty()
    assert result.open_positions.select("initial_stop_price", "stop_price").rows() == [(95, 96.9)]


def test_saved_strategy_keeps_separate_stops_for_each_ticker(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    for symbol, high in (("A", 110), ("B", 102)):
        frame = bars(TIMES[:3], symbol, high=[100, high, 101])
        research.pipeline.ingest_frame(DataRequest(symbol, MONDAY, TIMES[3], timeframe="15m"), frame)
    strategy = UnifiedStrategy(
        execution_timeframe="15m", factors=[], trailing_stop=0.05,
        rules=[dict(name="buy", role="entry", condition=dict(op="always"))],
    )
    run = research.backtest(["A", "B"], strategies=[strategy], start=TIMES[1], end=TIMES[3])
    saved = research.load_run(run.run_id)
    assert load_strategy(saved.manifest["strategies"][0]).trailing_stop == 0.05
    result, = saved.results
    assert result.completed_trades.select("symbol", "initial_stop_price", "stop_price", "exit_price").rows() == [
        ("A", 95, 104.5, 100),
    ]
    assert result.open_positions.select("symbol", "initial_stop_price", "stop_price").rows() == [("B", 95, 96.9)]
