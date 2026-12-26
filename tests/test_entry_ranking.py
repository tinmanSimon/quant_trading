"""Compare declarative priorities with equivalent custom policies and native execution."""

import os
import shutil
import sys
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal
import pytest

from research import Research, ResearchError
from research.backtesting import ExecutionSettings, native_backend, native_build
from research.backtesting.reporting import REPORT_MODES
from research.portfolio.entries import EntryManager, EntryRanking
from test_entry_management import PRICES, _market
from test_file_definitions import catalog
from test_file_runtime import ALPHAS, sample
from test_mtf_research import _at
from test_valid_stretches import TIMES, _insert, _options


_NATIVE = pytest.mark.skipif(sys.platform != "linux" or not shutil.which("g++", path=os.defpath),
                             reason="Native execution requires a Linux system g++")
_ENGINES = ["python", pytest.param("native", marks=_NATIVE)]


def _same_account(reference, actual):
    assert reference.metrics == actual.metrics
    assert reference.metadata["entry_summary"] == actual.metadata["entry_summary"]
    for name in ("equity", "orders", "trades", "open_positions", "completed_trades", "entry_decisions"):
        assert_frame_equal(getattr(reference, name), getattr(actual, name), check_exact=True)


@_NATIVE
def test_native_ranking_memory_fallback_precedes_score_collection_and_publication(tmp_path, monkeypatch):
    app, options = _market(tmp_path, {f"T{i:02}": [10 + i, 10] for i in range(50)})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("leaders", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        strategy.prioritize_entries("p", max_fills=3)
    """).resolve("leaders")
    options.update(strategies=[strategy], allocation_mode="holding_slots", initial_available_holdings=5)
    reference = app.backtest(**options, execution_engine="native")
    assert reference.results[0].orders["symbol"].to_list() == ["T49", "T48", "T47"]
    assert reference.results[0].metadata["entry_summary"]["skip_reasons"] == {"max_fills": 47}
    monkeypatch.setattr(native_backend, "_MAX_RANK_BYTES", 1)
    with patch.object(EntryManager, "native_scores", side_effect=AssertionError("unexpected score collection")):
        automatic = app.backtest(**options)
        assert automatic.manifest["execution_engine_used"] == "python"
        assert "memory limit" in automatic.manifest["engine_fallback"]
        _same_account(reference.results[0], automatic.results[0])
        with pytest.raises(ResearchError, match="memory limit"):
            app.backtest(**options, execution_engine="native")
    assert len(app.list_runs()) == 2


@pytest.mark.parametrize("scores", [[], [np.zeros(1)], [np.zeros(2), np.zeros(2)],
                                   [np.zeros(2, dtype=np.float32)], [np.zeros(4)[::2]]])
def test_native_ranking_validates_each_sparse_score_vector_before_dispatch(scores):
    schedule = SimpleNamespace(symbols=["A"], steps=range(3), entries=np.array([[5]], dtype=np.uint8))
    with pytest.raises(ValueError, match="native ranking score"):
        native_backend._Ranking(schedule, EntryRanking("p"), lambda _: scores)


@pytest.mark.parametrize("engine", _ENGINES)
@pytest.mark.parametrize("mode", REPORT_MODES)
def test_lower_scores_break_ties_by_ticker_and_rejections_leave_room_for_backups(tmp_path, engine, mode):
    # U has no entry, T has no score, A and B tie. Input order puts B first.
    # All unheld candidates lack a score on the next decision.
    initial = {"U": 5, "T": 10, "D": 35, "C": 25, "B": 20, "A": 20}
    app, options = _market(tmp_path, {s: [p, 10, 10] for s, p in initial.items()}, volume={"A": [100, 0, 100]})
    options.update(allocation_mode="holding_slots", initial_available_holdings=3, report_mode=mode,
                   settings=ExecutionSettings(initial_cash=300, commission_fixed=1))
    library = catalog(tmp_path, PRICES + """
@alphas.custom("quality", timeframe="15m", lookback=1)
def quality(bars):
    price = bars["close"][-1]
    return None if price == 10 else price - 30
""", """
        from research import Alpha
        strategies = StrategyLibrary()
        ranked = strategies.create("ranked", timeframe="15m", enable_shorts=True)
        custom = strategies.create("custom", timeframe="15m", enable_shorts=True)
        p = Alpha("p")
        for s in (ranked, custom):
            s.short_when((p > 5) & (p <= 20))
            s.buy_when(p > 20)
        ranked.prioritize_entries("quality", prefer="lower", top_n=3, max_fills=1)

        @custom.portfolio_management(alphas=["quality"])
        def rank(ctx):
            scores = {c.ticker: c.alpha("quality") for c in ctx.candidates}
            ordered = sorted(ctx.candidates, key=lambda c: (scores[c.ticker], c.ticker))
            return ctx.prioritize(ordered[:3], scores=scores, max_fills=1)
    """)
    reference, = app.backtest(**options, strategies=[library.resolve("custom")], execution_engine="python").results
    run = app.backtest(**options, strategies=[library.resolve("ranked")], execution_engine=engine)
    assert run.manifest["execution_engine_used"] == engine
    actual, = app.load_run(run.run_id).results
    _same_account(reference, actual)
    assert actual.trades.select("symbol", "direction").rows() == [("B", "short")]
    assert actual.metadata["entry_summary"] == dict(
        candidates=10, selected=3, attempted=2, filled=1, rejected=1, skipped=8,
        skip_reasons={"missing_alpha": 6, "policy_excluded": 1, "max_fills": 1})
    if mode != "research":
        audit = actual.entry_decisions
        assert audit["policy_reason"].null_count() == 10
        assert audit.head(5).select("symbol", "rank", "score", "status", "reason").rows() == [
            ("A", 1, -10., "rejected", "no_reported_volume"),
            ("B", 2, -10., "reduced", "affordability_limit"),
            ("C", 3, -5., "skipped", "max_fills"),
            ("D", None, 5., "skipped", "policy_excluded"),
            ("T", None, None, "skipped", "missing_alpha"),
        ]
        assert audit.tail(5).select("symbol", "rank", "score", "max_fills", "reason").rows() == [
            (s, None, None, None, "missing_alpha") for s in "ACDTU"]


@pytest.mark.parametrize("engine", _ENGINES)
def test_top_n_filters_held_symbols_first_and_uses_only_cash_released_by_filled_exits(tmp_path, engine):
    app, options = _market(tmp_path, {"A": [100, 110, 120, 130], "B": [90, 95, 85, 80], "C": [70, 80, 90, 100]},
                           volume={"A": [100, 100, 0, 100]})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("rotate", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        strategy.sell_when(Alpha("p") == 110)
        strategy.prioritize_entries("p", top_n=1)
    """).resolve("rotate")
    run = app.backtest(**options, strategies=[strategy], execution_engine=engine, trade_valid_stretches=True,
                       allocation_mode="holding_slots", initial_available_holdings=1)
    assert run.manifest["execution_engine_used"] == engine
    result, = run.results
    # A remains highest even while held. Its rejected exit leaves B unfunded,
    # then the retry releases the slot to C without re-entering A at that open.
    leaders = result.entry_decisions.filter(pl.col("rank") == 1)
    assert leaders.select("symbol", "score", "available_slots", "reason").rows() == [
        ("A", 100., 1, ""), ("B", 95., 0, "no_available_holdings"), ("C", 90., 0, "")]
    assert result.orders.select("symbol", "side", "reason", "entry_budget").rows() == [
        ("A", "buy", "", 300.), ("A", "sell", "no_reported_volume", 300.),
        ("A", "sell", "", 300.), ("C", "buy", "", 340.)]


@_NATIVE
def test_native_score_alignment_across_close_block_late_start_and_missing_quotes(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    highs = [105] * len(TIMES)
    highs[3] = 115
    _insert(app, "A", prices=[105] * len(TIMES), high=highs, gaps=(7, 8))
    _insert(app, "B", prices=list(range(80, 80 + len(TIMES))), first=3)
    _insert(app, "C", prices=[70] * len(TIMES))
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m", take_profit=.05)
        strategy.buy_when(Alpha("p") > 0)
        strategy.sell_when(Alpha("p") < 95)
        strategy.prioritize_entries("p", top_n=1)
    """).resolve("test")
    options = dict(_options(strategy, "A", "B", "C"), allocation_mode="holding_slots",
                   initial_available_holdings=1, skip_initial_missing_bars=True)
    reference, = app.backtest(**options, execution_engine="python").results
    actual, = app.backtest(**options, execution_engine="native").results
    _same_account(reference, actual)
    # A takes profit at the first bar's close, blocking a simultaneous re-entry.
    # B's first eligible open then uses its own first quote at the previous close.
    audit = actual.entry_decisions
    assert audit.filter(pl.col("timestamp") == TIMES[4]).select("symbol", "score", "rank").rows() == [
        ("B", 83., 1), ("C", 70., None)]


def test_mixed_accounts_share_market_rules_but_rank_independently_on_prior_daily_close(sample, tmp_path):
    library = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        for name in ("plain", "higher", "custom", "lower"):
            s = strategies.create(name, timeframe="15m", allow_overnight=False)
            s.buy_when((Alpha("p") > 0) & (Alpha("daily") > 0))
            if name in ("higher", "lower"):
                s.prioritize_entries("daily", prefer=name)
            elif name == "custom":
                @s.portfolio_management(alphas=["daily"])
                def rank(ctx):
                    scores = {c.ticker: c.alpha("daily") for c in ctx.candidates}
                    return ctx.prioritize(sorted(ctx.candidates, key=lambda c: -scores[c.ticker]), scores=scores)
    """)
    strategies = [library.resolve(key) for key in ("plain", "higher", "custom", "lower")]
    run = sample.backtest(["B", "A"], provider="massive", strategies=strategies, workers=1,
                          start=_at(11), end=_at(12, 14), allocation_mode="holding_slots",
                          initial_available_holdings=1, settings=ExecutionSettings(fractional_shares=True))
    assert run.manifest["batch_execution"]["signal_hits"] == 3
    engines = [a["execution_engine_used"] for a in run.manifest["strategy_runs"]]
    if native_build.load_library() is not None:
        assert engines == ["native", "native", "python", "native"]
    plain, high, custom, low = run.results
    _same_account(custom, high)
    assert plain.entry_decisions.is_empty()
    # Friday's closes determine Monday's ranking. Monday's closes reverse it on Tuesday.
    assert high.entry_decisions.filter(pl.col("status") == "filled").select("symbol", "score").rows() == [
        ("A", 110.), ("B", 111.)]
    assert low.entry_decisions.filter(pl.col("status") == "filled").select("symbol", "score").rows() == [
        ("B", 108.), ("A", 90.)]


@pytest.mark.parametrize("allocation", ["holding_slots", "fixed_tenth", "per_entry"])
def test_live_buy_rule_uses_python_ranking_and_never_tries_beyond_top_n(tmp_path, allocation):
    app, options = _market(tmp_path, {"A": [10, 10], "Z": [20, 10]}, volume={"Z": [100, 0]})
    strategy = catalog(tmp_path, PRICES, """
        strategy = Strategy("live", timeframe="15m")
        @strategy.buy()
        def buy(ctx):
            return ctx.cash > 0
        strategy.prioritize_entries("p", top_n=1)
    """).resolve("live")
    run = app.backtest(**options, strategies=[strategy], allocation_mode=allocation)
    assert run.manifest["execution_engine_used"] == "python"
    result, = run.results
    assert result.orders.select("symbol", "reason").rows() == [("Z", "no_reported_volume")]
    assert result.entry_decisions.select("symbol", "rank", "score", "reason").rows() == [
        ("Z", 1, 20., "no_reported_volume"), ("A", None, 10., "policy_excluded")]
