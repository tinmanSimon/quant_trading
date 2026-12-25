"""Public expression API, market-clock semantics and callback equivalence."""

import json
from pathlib import Path

import numpy as np
from polars.testing import assert_frame_equal
import pytest

from research import Alpha, Research, Strategy, load_files
from research.strategies.rules import prepare_signals
from test_file_definitions import catalog
from test_file_runtime import ALPHAS, sample
from test_mtf_research import _at, _feed
from test_strategy_batch import app, _options
from test_strategy_snapshots import _snapshot


def test_example_resolves_to_twelve_independent_structured_accounts():
    library = load_files("examples/alphas.py", "examples/structured_strategies.py",
                         project_dir=Path(__file__).parents[1])
    variants = [library.resolve(key) for key in library.strategies]
    assert len(variants) == 12
    first = variants[0]
    assert first.lookbacks == {"1d": 21, "15m": 11}
    assert [r["timeframe"] for r in first.rules] == ["1d", "1d", "15m", "15m"]
    assert first.rules[2]["depends_on"] == ["positive_momentum", "uptrend"]
    assert first.rules[3]["depends_on"] == []
    assert not hasattr(first.worker, "functions")
    assert variants[-1].lookbacks == {"1d": 50, "15m": 51}
    assert {s.worker.max_holding_days for s in variants} == {3, 5}
    assert len({json.dumps(s.rules) for s in variants}) == 6


def test_expressions_reject_python_truth_tests_and_ambiguous_mixtures():
    a, b = Alpha("a"), Alpha("b")
    for action in (lambda: bool(a), lambda: bool(a > b), lambda: 5 < a < 10, lambda: (a > b) and (b < 1)):
        with pytest.raises(TypeError, match="alpha conditions"):
            action()
    for action in (lambda: Alpha(""), lambda: a.lag(-1), lambda: Alpha("a", True),
                   lambda: a.cross_above(float("nan")), lambda: a < True, lambda: a.top_n(0),
                   lambda: a.lag().top_n(1), lambda: a.top_n(1, prefer="anything")):
        with pytest.raises(ValueError):
            action()
    with pytest.raises(ValueError, match="ranking"):
        (a > 0) | b.top_n(2)
    s = Strategy("x", timeframe="15m")
    with pytest.raises(TypeError, match="Alpha"):
        s.buy_when(True)
    with pytest.raises(ValueError, match="ranking"):
        s.buy_when(a.top_n(1))
    s.buy_when(a > 0, id="entry")
    with pytest.raises(ValueError, match="Duplicate rule"):
        s.sell_when(a < 0, id="entry")
    with pytest.raises(ValueError, match="Python callbacks"):
        s.sell()(lambda ctx: True)
    legacy = Strategy("y", timeframe="15m")
    legacy.buy()(lambda ctx: True)
    with pytest.raises(ValueError, match="Python callbacks"):
        legacy.sell_when(a < 0)


@pytest.mark.parametrize("expression,message", [
    ('Alpha("missing") > 0', "Missing alpha IDs"),
    ('Alpha("fast") > 0', "faster"),
])
def test_bad_inputs_fail_before_preflight(tmp_path, expression, message):
    library = catalog(tmp_path, ALPHAS, f"""
        from research import Alpha
        strategy = Strategy("x", timeframe="15m")
        strategy.buy_when({expression})
    """)
    with pytest.raises(ValueError, match=message):
        library.resolve("x")


def test_boolean_history_and_native_lags_match_callbacks_across_gaps(app, tmp_path):
    library = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        s = strategies.create("structured", timeframe="15m", stop_loss=.02, trailing_stop=.01,
                              take_profit=.05, max_holding_days=2)
        p, d = Alpha("p"), Alpha("daily")
        s.filter(d.lag() >= 90, id="first", required_for=())
        s.filter(Alpha("m").top_n(1), requires=["first"], id="leaders")
        s.buy_when((p == p.lag()) & ~((d < d.lag()) | (p.lag(2) != 100)), p > 0, id="buy")
        s.sell_when((p < Alpha("mean")) | (p <= 89))
        legacy = strategies.create("callback", "Same conditions", "15m", stop_loss=.02,
                                   trailing_stop=.01, take_profit=.05, max_holding_days=2)
        @legacy.filter(timeframe="1d", alphas=["daily"], history=2)
        def eligible(ctx):
            return [t for t in ctx.universe if ctx.history(t, "daily", 2)[0] >= 90]
        @legacy.filter(timeframe="1d", alphas=["m"], requires=[eligible])
        def positive(ctx):
            return ctx.top_n("m", 1)
        @legacy.buy(alphas=["p", "daily"], history={"p":3, "daily":2}, requires=[positive])
        def buy(ctx):
            return (ctx.alpha("p") == ctx.alpha("p", 1) and ctx.alpha("daily") >= ctx.alpha("daily", 1)
                    and ctx.alpha("p", 2) == 100 and ctx.alpha("p") > 0)
        @legacy.sell(alphas=["p", "mean"])
        def sell(ctx):
            return ctx.alpha("p") < ctx.alpha("mean") or ctx.alpha("p") <= 89
    """)
    strategies = [library.resolve(k) for k in library.strategies]
    assert strategies[0].lookbacks == strategies[1].lookbacks == {"15m": 3, "1d": 2}
    run = app.backtest(**_options(), strategies=strategies, workers=1)
    structured, callback = run.results
    assert structured.metrics == callback.metrics
    assert structured.orders.height > 1
    for name in ("trades", "orders", "equity", "completed_trades", "open_positions"):
        assert_frame_equal(*(getattr(r, name).drop("signal_evidence", strict=False) for r in run.results),
                           check_exact=True)
    evidence = json.loads(structured.orders["signal_evidence"][0])
    assert evidence["leaders"]["rank"] == 1
    assert evidence["buy"]["factors"]["daily"]["history"] == [100, 110]
    assert evidence["buy"]["factors"]["p"]["history"] == [100, 100, 100]
    assert evidence["leaders"]["closed_at"] == _at(8, 21).isoformat()


def test_daily_crossover_uses_prior_daily_observation_even_on_15m_clock(sample, tmp_path):
    s = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategy = Strategy("s", timeframe="15m", enable_shorts=True)
        strategy.buy_when(Alpha("daily").cross_above(105))
        strategy.sell_when(Alpha("daily").cross_below(105))
        strategy.short_when(Alpha("p").cross_below(Alpha("p").lag()))
        strategy.cover_when(Alpha("p") >= 110)
    """).resolve("s")
    assert s.lookbacks == {"1d": 2, "15m": 3}
    snap = _snapshot(sample, [s.worker])
    prepared = prepare_signals(s.worker, {"15m": snap, **snap.additional_feeds})["A"]
    decision = np.array([bar.close.date() == _at(11).date() for bar in snap.bars["A"]])
    assert decision.any() and prepared.long_entry[decision].all()
    assert not prepared.long_entry[~decision].any()
    assert prepared.exit_long[-1] and np.count_nonzero(prepared.short_entry) == 1
    assert not prepared.exit_short.any()


@pytest.mark.parametrize("both_late", [False, True])
@pytest.mark.parametrize("rank", [False, True])
def test_daily_screen_freezes_at_the_first_active_open(tmp_path, both_late, rank):
    research = Research(tmp_path / "data", tmp_path / "runs")
    for symbol in ("A", "B"):
        _feed(research, symbol, "1d")
        _feed(research, symbol, "15m", first=11 if both_late or symbol == "B" else 7)
    pair = catalog(tmp_path, ALPHAS, f"""
        from research import Alpha
        strategies = StrategyLibrary()
        a = strategies.create("s", timeframe="15m")
        a.filter(Alpha("daily").top_n(2) if {rank} else Alpha("daily") > 0)
        a.buy_when(Alpha("p").lag() > 0)
        b = strategies.create("b", timeframe="15m")
        @b.filter(timeframe="1d", alphas=["daily"])
        def eligible(ctx):
            if {rank}:
                return ctx.top_n("daily", 2)
            return [s for s in ctx.universe if ctx.universe[s]["daily"] > 0]
        @b.buy(requires=[eligible], alphas=["p"], history=2)
        def buy(ctx):
            return ctx.alpha("p", 1) > 0
    """)
    strategies = [pair.resolve(k) for k in pair.strategies]
    run = research.backtest(**_options(), strategies=strategies, workers=1, skip_initial_missing_bars=True,
                            allocation_mode="holding_slots", initial_available_holdings=2)
    a, b = run.results
    expected = [_at(11, 14)] * 2 if both_late else [_at(11, 13, 45), _at(12, 13, 45)]
    assert b.orders["timestamp"].to_list() == expected
    assert_frame_equal(a.orders.drop("signal_evidence"), b.orders.drop("signal_evidence"), check_exact=True)


def test_conditions_use_derived_alphas_without_turning_missing_values_into_buys(app, tmp_path):
    pair = catalog(tmp_path, """
        import polars as pl
        alphas = AlphaLibrary()
        alphas.add("p", "close", "15m")
        @alphas.custom("mean", "15m", 2, depends_on=["p"], vectorized=True)
        def mean(bars, inputs):
            return inputs["p"].rolling_mean(2)
        @alphas.custom("missing", "15m", 1, vectorized=True)
        def missing(bars):
            return pl.Series([None] * len(bars))
    """, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(~(Alpha("mean").lag(2) > 1) | ~(Alpha("missing") > 0))
    """)
    s = pair.resolve("test")
    assert s.lookbacks == {"15m": 4}
    assert {f["id"] for f in s.factors} == {"p", "mean", "missing"}
    result = app.backtest(**_options(), strategies=[s]).results[0]
    assert result.orders.is_empty()
