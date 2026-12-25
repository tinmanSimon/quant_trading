"""Cross-account rule caching preserves temporal, portfolio and audit isolation."""

from unittest.mock import patch

import pytest

from research import ResearchError, UnifiedStrategy, signal_cache
from research.strategies.rules import _Graph, PreparedSignals
from test_batch_alphas import _identical
from test_file_definitions import catalog
from test_file_runtime import ALPHAS
from test_strategy_batch import app, _options
from test_strategy_snapshots import _single


def variants(tmp_path):
    pair = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        for i, limit in enumerate((1, 2, None)):
            s = strategies.create(f"v{i}", timeframe="15m", max_holding_days=limit, trailing_stop=.04)
            gate = s.filter(Alpha("daily") > 0, required_for=(), id=f"available_{i}")
            leaders = s.filter(Alpha("m").percentile(.5), requires=[gate], id=f"leaders_{i}")
            s.buy_when(Alpha("p") > 0, id=f"enter_{i}")
            s.sell_when(Alpha("p") < Alpha("mean"), id=f"exit_{i}")
    """)
    return [pair.resolve(k) for k in pair.strategies]


@pytest.mark.parametrize("workers", [1, 2, None])
def test_share_ranked_conditions_and_rename_rules_in_original_evidence(app, tmp_path, workers):
    options = dict(_options(), strategies=variants(tmp_path))
    reference = app.backtest(**options, workers=1, share_alphas=False)
    assert "shared_signals" not in reference.manifest["batch_execution"]
    run = app.backtest(**options, workers=workers)
    stats = run.manifest["batch_execution"]
    assert stats["shared_signals"] == stats["signal_misses"] == 4
    assert stats["signal_hits"] == 8
    assert stats["signal_cache_bytes"] > 0
    assert run.results[0].orders.height
    assert run.results[0].metrics != run.results[2].metrics
    _identical(reference, app.load_run(run.run_id))
    assert not list(app.runs_dir.glob(".backtest-*"))


def test_share_only_matching_subgraphs_and_disable_independently(app, tmp_path):
    pair = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        for i, threshold in enumerate((0, 1000)):
            s = strategies.create(f"v{i}", timeframe="15m")
            s.filter(Alpha("daily") > threshold)
            s.buy_when(Alpha("p") >= 90)
            s.sell_when(Alpha("p") <= 90)
    """)
    options = dict(_options(), strategies=[pair.resolve(k) for k in pair.strategies], workers=1)
    reference = app.backtest(**options, share_signals=False)
    assert reference.manifest["batch_execution"]["shared_alphas"] == 2
    assert "shared_signals" not in reference.manifest["batch_execution"]
    evaluated = []
    evaluate = _Graph.evaluate

    def trace(self, symbol, rule):
        evaluated.append(rule["role"])
        return evaluate(self, symbol, rule)

    with patch.object(_Graph, "evaluate", trace):
        run = app.backtest(**options)
    assert evaluated.count("filter") == evaluated.count("entry") == 4
    assert evaluated.count("exit") == 2
    assert run.manifest["batch_execution"]["shared_signals"] == 1
    assert run.results[0].trades.height and run.results[1].trades.is_empty()
    _identical(reference, run)


def test_limited_capacity_and_different_warmups_compute_privately(app, monkeypatch, tmp_path):
    opts = dict(_options(), workers=1)
    run = app.backtest(**opts, strategies=[_single("15m", 2), _single("15m", 3)])
    assert "shared_signals" not in run.manifest["batch_execution"]
    strategies = variants(tmp_path)
    reference = app.backtest(**opts, strategies=strategies)
    monkeypatch.setattr(signal_cache, "_MAX_BYTES", 1)
    run = app.backtest(**opts, strategies=strategies)
    assert "shared_signals" not in run.manifest["batch_execution"]
    _identical(reference, run)
    with pytest.raises(ResearchError, match="share_signals"):
        app.backtest(**opts, strategies=strategies, share_signals="no")


def test_same_alias_with_different_calculation_and_distinct_upstream_alphas(app, tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("p", "close", "15m")
        @alphas.custom("derived", "15m", 1, depends_on=["p"], vectorized=True)
        def derived(bars, inputs):
            return inputs["p"]
    """, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("derived") > 200)
    """)
    copies = [pair.resolve("test") for _ in range(2)]
    # An independently sourced input with a different value but the same
    # name, clock and lookback invalidates the dependent expression.
    other = tmp_path / "other"
    other.mkdir()
    second = catalog(other, (tmp_path / "examples/alphas.py").read_text().replace('"close"', '"volume"'),
                     (tmp_path / "examples/strategies.py").read_text())
    copies.append(second.resolve("test"))
    run = app.backtest(**_options(), strategies=copies, workers=1)
    assert run.manifest["batch_execution"]["signal_hits"] == 1
    assert not run.results[0].trades.height and run.results[2].trades.height


def test_no_input_unified_signals_and_portfolio_hooks_do_not_conflict(app):
    no_input = UnifiedStrategy(factors=[], rules=[dict(name="entry", role="entry", condition=dict(op="always"))])
    options = dict(_options(), strategies=[no_input, no_input])
    reference = app.backtest(**options, workers=1, share_signals=False)
    run = app.backtest(**options, workers=2)
    assert run.manifest["batch_execution"]["shared_alphas"] == 0
    assert run.manifest["batch_execution"]["shared_signals"] == 1
    _identical(reference, run)


def test_repeated_grid_reuses_schedule_while_holding_rules_stay_private(app, tmp_path):
    from research.backtesting.signal_schedule import SignalSchedule

    library = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        for i, days in enumerate((1, 2, None)):
            s = strategies.create(f"s{i}", timeframe="15m", max_holding_days=days)
            s.filter(Alpha("daily") > 0, id="liquid")
            s.buy_when(Alpha("p") > 0, id="buy")
    """)
    opts = dict(_options(), strategies=[library.resolve(k) for k in library.strategies], workers=1,
                allocation_mode="holding_slots", initial_available_holdings=1)
    reference = app.backtest(**opts, share_signals=False)
    grid = SignalSchedule._prepare_grid
    with patch.object(SignalSchedule, "_prepare_grid", autospec=True, side_effect=grid) as prepare:
        run = app.backtest(**opts)
        assert prepare.call_count == 1
    assert run.manifest["batch_execution"]["signal_hits"] == 4
    assert [r.completed_trades.height for r in run.results] == [2, 1, 0]
    _identical(reference, run)


def test_repeated_graph_reuses_only_market_evidence_with_a_bounded_fallback(app, tmp_path, monkeypatch):
    pair = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategy = Strategy("v", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        strategy.sell_when(Alpha("p") < 100)
    """)
    opts = dict(_options(), strategies=[pair.resolve("v") for _ in range(4)], workers=1,
                allocation_mode="holding_slots", initial_available_holdings=1)
    reference = app.backtest(**opts, share_signals=False)
    assert reference.results[0].metrics["rejected_order_count"] > 0
    explain = PreparedSignals.explain
    with patch.object(PreparedSignals, "explain", autospec=True, side_effect=explain) as calls:
        shared = app.backtest(**opts)
        first = calls.call_count
        calls.reset_mock()
        monkeypatch.setattr(signal_cache, "EVIDENCE_BYTES", 0)
        bounded = app.backtest(**opts)
        assert 0 < first < calls.call_count
    _identical(reference, shared)
    _identical(reference, bounded)
