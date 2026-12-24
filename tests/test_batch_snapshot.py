"""Worker snapshots give the engine the same data as fresh parent views."""

import numpy as np
import polars as pl
import pytest

from research import Research, UnifiedStrategy
from research.backtesting import ExecutionSettings
from research.batch_snapshot import dump_snapshot, load_snapshot
from research.multi_timeframe import strategy_snapshot
from test_mtf_research import _at, _feed, _strategy
from test_resampled_stretches import _market
from test_strategy_snapshots import _equals, _single, _snapshot


@pytest.mark.parametrize("stretches", [False, True])
def test_snapshot_mixed_clocks_late_starts_and_synthetic_prefix(tmp_path, stretches):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for symbol in ("B", "A", "C"):
        _feed(app, symbol, "1d")
        # A's short variant starts on an isolated fill in its longer view.
        omit = [_at(8, 20, 30)] if symbol == "A" else []
        _feed(app, symbol, "15m", omit=omit, first=11 if symbol == "B" else 7)
    screen = _strategy()
    target = UnifiedStrategy(execution_timeframe="15m", mode="portfolio", factors=screen.factors,
                             weights=[dict(factor="m")], portfolio={"max_position_weight": 1})
    strategies = [_single("1d", 1), screen, target, _single("15m", 6)]
    source = _snapshot(app, strategies, symbols=["B", "A", "C"], trade_valid_stretches=stretches,
                       skip_initial_missing_bars=True, fill_isolated_intraday_bars=True)
    dump_snapshot(source, tmp_path)
    copy = load_snapshot(tmp_path)
    assert copy.plans == source.plans
    assert list(copy.frames) == ["B", "A", "C"]
    assert copy.bars["A"] is copy.bars["C"]
    assert len(copy.bars["B"]) < len(copy.bars["C"])
    assert "sources" not in copy.manifest
    for strategy in strategies:
        _equals(strategy_snapshot(copy, strategy), strategy_snapshot(source, strategy))
    for symbol, frame in copy.frames.items():
        assert frame.schema == source.frames[symbol].schema
        assert frame.columns == source.frames[symbol].columns
        assert frame.equals(source.frames[symbol])
        assert not frame["close"].to_numpy(allow_copy=False).flags.writeable
        if stretches:
            for name in ("availability", "observed"):
                mask = getattr(copy, name)[symbol]
                assert not mask.flags.writeable
                np.testing.assert_array_equal(mask, getattr(source, name)[symbol])
    assert len(list((tmp_path / "market").glob("*.arrow"))) == 2


def test_mapped_adjusted_partial_signal_bars_and_exact_results(tmp_path):
    app, options = _market(tmp_path, [_at(11, 14, 15), _at(11, 15), _at(11, 15, 15)])
    strategies = [*options.pop("strategies"), _single("15m", 3)]
    source = _snapshot(app, strategies, symbols=options.pop("tickers"), **options,
                       trade_valid_stretches=True)
    # Preserve different chunk boundaries per ticker without rechunking the universe.
    frame = source.frames["A"]
    source.frames["A"] = pl.concat([frame.head(3), frame.slice(3)], rechunk=False)
    dump_snapshot(source, tmp_path)
    copy = load_snapshot(tmp_path)
    assert copy.frames["A"]["close"].chunk_lengths() == source.frames["A"]["close"].chunk_lengths()
    assert "A" in copy.additional_feeds["1h"].manifest["partial_bars"]
    for strategy in strategies:
        plan = app._plan(strategy, None, None, isolate=True)

        def simulate(shared):
            view = strategy_snapshot(shared, strategy)
            assert view.manifest["pipeline_ids"] == {
                tf: options["pipeline_ids"][tf] for tf in strategy.lookbacks
            }
            return app._simulate(
                plan, view, start=options["start"], end=options["end"],
                settings=ExecutionSettings(fractional_shares=True), portfolio_registry=None,
                allocation_mode="per_entry", entry_percentage=10, initial_available_holdings=2, progress=None,
            )

        expected, details = simulate(source)
        actual, transported_details = simulate(copy)
        assert details == transported_details
        assert actual.metadata == expected.metadata
        assert actual.metrics == expected.metrics
        for table in ("equity", "orders", "trades", "open_positions"):
            assert getattr(actual, table).equals(getattr(expected, table))
