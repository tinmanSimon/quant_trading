"""Composition of cached, causal alpha series in file strategies."""

from copy import deepcopy
import json
from pathlib import Path

import numpy as np
import pytest

from research import AlphaLibrary, Strategy
from research.strategies.rules import FactorStore, prepare_portfolio
from test_batch_alphas import _identical
from test_file_definitions import catalog
from test_rule_availability import feed
from test_strategy_batch import app, _options


def test_example_reuses_fast_and_slow_series_and_keeps_prefix_values(tmp_path):
    examples = Path(__file__).parents[1] / "examples"
    pair = catalog(tmp_path, (examples / "alphas.py").read_text(), """
        strategy = Strategy("test", "Spread", "15m")
        @strategy.buy(alphas=["sma_spread_15m"])
        def enter(ctx):
            return ctx.alpha("sma_spread_15m") > 0
    """)
    worker = pair.resolve("test").worker
    assert worker.lookbacks == {"15m": 20}
    assert set(worker.factor_specs) == {"sma_spread_15m", "sma_15m_10", "sma_15m_20"}

    def values(n):
        data = feed({"A": list(range(1, n + 1))})
        return FactorStore(worker, {"15m": data}).factor("A", "sma_spread_15m").values

    series = values(25)
    assert np.isnan(series[:19]).all()
    assert series[19] == pytest.approx(15.5 / 10.5 - 1)
    np.testing.assert_array_equal(series[:22], values(22))


def test_nested_window_and_vector_calculations_share_inputs_across_branches():
    library = AlphaLibrary()
    calls = []

    # Use forward references, including one whose ID overlaps a raw column.
    @library.custom("combined", "15m", 1, depends_on=["delta", "scaled"], vectorized=True)
    def combined(bars, inputs):
        assert tuple(inputs) == ("delta", "scaled")
        return inputs["delta"] + inputs["scaled"]

    @library.custom("delta", "15m", 2, depends_on=["close"])
    def delta(bars, inputs):
        assert len(bars) == len(inputs["close"]) == 2
        return inputs["close"][-1] - inputs["close"][0]

    @library.custom("scaled", "15m", 1, depends_on=["close"], vectorized=True)
    def scaled(bars, inputs):
        assert (inputs["close"] == bars["close"] * 2).all()
        return inputs["close"] * 3

    @library.custom("close", "15m", 2, vectorized=True)
    def twice(bars):
        calls.append(bars["symbol"][0])
        return bars["close"] * 2

    strategy = Strategy("test", "Derived", "15m")
    strategy.buy(alphas=["combined", "close"], history={"combined": 2})(lambda ctx: True)
    worker = strategy.compile(library.definitions, library.registry)
    assert worker.observations == {"combined": 3, "delta": 3, "scaled": 2, "close": 2}
    assert worker.lookbacks == {"15m": 4}
    prices = feed({"A": [1, 2, 4, 8, 16], "B": [10, 20, 40, 80, 160]})
    store = FactorStore(worker, {"15m": prices})
    expected = np.array([np.nan, np.nan, 28, 56, 112])
    np.testing.assert_allclose(store.factor("A", "combined").values, expected)
    np.testing.assert_allclose(store.factor("B", "combined").values, 10 * expected)
    np.testing.assert_allclose(store.factor("A", "close").values, [np.nan, 4, 8, 16, 32])
    assert calls == ["A", "B"]


def test_gap_and_nonfinite_inputs_restart_windows_and_vector_history():
    library = AlphaLibrary()

    @library.custom("source", "15m", 1)
    def source(bars):
        return None if bars["close"][0] == 4 else bars["close"][0]

    @library.custom("sum", "15m", 2, vectorized=True, depends_on=["source"])
    def running(bars, inputs):
        assert inputs["source"].is_finite().all()
        return inputs["source"].cum_sum()

    @library.custom("sum2", "15m", 2, depends_on=["source"])
    def rolling(bars, inputs):
        assert inputs["source"].is_finite().all()
        return inputs["source"].sum()

    strategy = Strategy("test", "Gaps", "15m")
    strategy.buy(alphas=["sum", "sum2"])(lambda ctx: False)
    data = feed({"A": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]}, gaps=[7])
    store = FactorStore(strategy.compile(library.definitions, library.registry), {"15m": data})
    missing = np.nan
    np.testing.assert_allclose(store.factor("A", "sum").values,
                               [missing, 3, 6, missing, missing, 11, 18, missing, missing, 19])
    np.testing.assert_allclose(store.factor("A", "sum2").values,
                               [missing, 3, 5, missing, missing, 11, 13, missing, missing, 19])
    assert not data.availability["A"][7] and data.availability["A"][3]


def test_portfolio_uses_derived_score_and_inherits_builtin_warmup(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        @alphas.custom("strength", "15m", 2, depends_on=["m"], vectorized=True)
        def score(bars, inputs):
            return inputs["m"].rolling_mean(2)

        alphas.add("m", "momentum", "15m", 2)
        @alphas.custom("unused", "1m", 999, depends_on=["absent"])
        def unused(bars, inputs):
            raise AssertionError
    """, """
        strategy = Strategy("test", "Portfolio", "15m", mode="portfolio")
        strategy.allocation(weights=[dict(factor="strength")])
    """)
    active = pair.resolve("test")
    assert active.lookbacks == {"15m": 4}
    assert {f["id"] for f in active.factors} == {"m", "strength"}
    assert active.worker.config["factors"][-1]["depends_on"] == ["m"]
    data = feed({"A": [1, 2, 4, 6, 8]})
    features = prepare_portfolio(active.worker, {"15m": data})
    assert features("A", 2)["strength"] is None
    assert features("A", 3)["strength"] == 2.5


@pytest.mark.parametrize(("inputs", "message"), [
    (["missing"], "alphas.py.*missing"),
    (["a"], "cycle.*a"),
    (["b"], "cycle.*b"),
    (["daily"], "same timeframe"),
])
def test_bad_dependency_graph_is_rejected_only_when_selected(tmp_path, inputs, message):
    pair = catalog(tmp_path, f"""
        alphas = AlphaLibrary()
        alphas.add("daily", "close", "1d")
        @alphas.custom("a", "15m", 1, depends_on={inputs!r})
        def a(bars, inputs):
            return 0
        @alphas.custom("b", "15m", 1, depends_on=["a"])
        def b(bars, inputs):
            return 0
    """, """
        strategies = StrategyLibrary()
        strategies.create("bad", "Bad", "15m").buy(alphas=["a"])(lambda ctx: True)
        strategies.create("good", "Good", "1d").buy(alphas=["daily"])(lambda ctx: True)
    """)
    assert pair.resolve("good").lookbacks == {"1d": 1}
    with pytest.raises(ValueError, match=message):
        pair.resolve("bad")


def test_declared_inputs_require_unique_ids_and_a_two_argument_callback():
    library = AlphaLibrary()
    with pytest.raises(ValueError, match="Duplicate alpha dependency"):
        library.custom("strength", "15m", 1, depends_on=["m", "m"])
    with pytest.raises(ValueError, match="bars and a mapping"):
        library.custom("strength", "15m", 1, depends_on=["m"])(lambda bars: 0)


def test_same_derived_spec_with_different_parent_spec_never_shares_cached_values(app):
    library = AlphaLibrary()
    library.add("price", "close", "15m")

    @library.custom("strength", "15m", 1, depends_on=["price"], vectorized=True)
    def score(bars, inputs):
        return inputs["price"]

    strategy = Strategy("test", "Cache", "15m")
    strategy.buy(alphas=["strength"])(lambda ctx: ctx.alpha("strength") > 500)
    other = deepcopy(library.definitions)
    other["price"]["name"] = "volume"
    variants = [strategy.compile(d, library.registry) for d in (library.definitions, other)]
    run = app.backtest(**_options(), strategies=variants, workers=1)
    assert run.manifest["batch_execution"]["shared_alphas"] == 0
    assert run.results[0].trades.is_empty() and run.results[1].trades.height


def test_process_batch_shares_derived_and_direct_series_and_keeps_order_evidence(app, tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("fast", "sma", "15m", 2)
        alphas.add("slow", "sma", "15m", 3)
        @alphas.custom("spread", "15m", 1, depends_on=["fast", "slow"], vectorized=True)
        def spread(bars, inputs):
            return inputs["fast"] - inputs["slow"]
    """, """
        strategies = StrategyLibrary()
        for key in ("first", "second"):
            variant = strategies.create(key, key, "15m")
            @variant.buy(alphas=["spread", "slow"])
            def enter(ctx):
                return ctx.alpha("spread") == 0 and ctx.alpha("slow") > 0
    """)
    options = dict(_options(), strategies=[pair.resolve(key) for key in pair.strategies])
    reference = app.backtest(**options, workers=1, share_alphas=False)
    batch = app.backtest(**options, workers=2)
    restored = app.load_run(batch.run_id)
    _identical(reference, restored)
    stats = restored.manifest["batch_execution"]
    assert stats["shared_alphas"] == 3
    assert stats["alpha_hits"] == stats["alpha_misses"] == 6
    strategy = restored.results[0].strategy_spec["config"]
    assert strategy["factors"][-1]["depends_on"] == ["fast", "slow"]
    evidence = json.loads(restored.results[0].orders["signal_evidence"][0])
    assert evidence["enter"]["factors"]["spread"]["value"] == 0
