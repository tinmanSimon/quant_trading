"""Unified factor rules, template factories, and registry serialization."""

from datetime import UTC, datetime, timedelta
import json
import math

import polars as pl
import pytest

from research.factors import FactorRegistry
from research.strategies import StrategyRegistry, StrategyTemplate, UnifiedStrategy, load_strategy, strategy_spec
from research.strategies.rules import prepare_signals
from signal_examples import momentum, snapshot


def bars(symbol, closes):
    base = datetime(2025, 1, 2, 14, 30, tzinfo=UTC)
    return pl.DataFrame({
        "timestamp": [base + timedelta(hours=i) for i in range(len(closes))],
        "symbol": [symbol] * len(closes),
        **{name: closes for name in ("open", "high", "low", "close")},
        "volume": [100.] * len(closes),
    })


class ChangeTemplate(StrategyTemplate):
    name = "change_template"

    def __init__(self, period=1):
        self.period = period
        self.lookback = period + 1

    @property
    def config(self):
        return {"period": self.period}

    def build(self, timeframe):
        return momentum(self.period, timeframe)


def averages(fast=1, slow=3):
    return UnifiedStrategy(
        execution_timeframe="1h",
        factors=[dict(id="fast", name="sma", lookback=fast), dict(id="slow", name="sma", lookback=slow)],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="fast", value="slow")),
               dict(name="sell", role="exit", condition=dict(op="lte", factor="fast", value="slow"))],
    )


@pytest.mark.parametrize("strategy", [averages(), momentum(2)])
def test_moving_average_and_momentum_direction_and_warmup(strategy):
    data = snapshot({"UP": bars("UP", [10., 11., 12.]), "DOWN": bars("DOWN", [12., 11., 10.])})
    signals = prepare_signals(strategy, {"1h": data})
    assert strategy.lookback == 3
    assert signals["UP"].long_entry.tolist() == [False, False, True]
    assert not signals["UP"].exit_long.any()
    assert not signals["DOWN"].long_entry.any()
    assert signals["DOWN"].exit_long.tolist() == [False, False, True]


@pytest.mark.parametrize("factory", [lambda: averages(0, 3), lambda: averages(True, 3),
                                     lambda: averages(1, -3), lambda: momentum(0), lambda: momentum(2.5)])
def test_invalid_builtin_configuration(factory):
    with pytest.raises(ValueError):
        factory()


def ranked(weights):
    return UnifiedStrategy(
        execution_timeframe="1h",
        factors=[dict(id="price", name="close"), dict(id="return", name="momentum", lookback=1)],
        rules=[dict(name="buy", role="entry", condition=dict(op="top_n", weights=weights, value=1))],
    )


@pytest.mark.parametrize("scale", [1., 10.])
def test_weighted_ranking_combines_percentile_scores_before_entry(scale):
    strategy = ranked([dict(factor="price", weight=0.6 * scale), dict(factor="return", weight=0.4 * scale)])
    data = snapshot({"A": bars("A", [19., 20.]), "B": bars("B", [9., 10.])})
    signals = prepare_signals(strategy, {"1h": data})
    assert strategy.lookback == 2
    assert signals["A"].long_entry.tolist() == [False, True]
    assert signals["B"].long_entry.tolist() == [False, False]
    # A has the higher close and B has the higher one-bar return.
    assert json.loads(signals["A"].explain(1))["buy"]["score"] == pytest.approx(0.6 + 0.4 / 2)
    assert json.loads(signals["B"].explain(1))["buy"]["score"] == pytest.approx(0.6 / 2 + 0.4)


@pytest.mark.parametrize("weights", [
    [], [dict(factor="missing")], [dict(factor="price"), dict(factor="price")],
    [dict(factor="price", weight=-0.1)], [dict(factor="price", weight=0)],
    [dict(factor="price", weight=math.nan)], [dict(factor="price", weight=True)],
])
def test_bad_combination_weights(weights):
    with pytest.raises(ValueError):
        ranked(weights)


def test_strategy_registry_and_nested_weights_round_trip():
    original = ranked([dict(factor="price", weight=3.), dict(factor="return", weight=7., direction=-1)])
    spec = strategy_spec(original)
    strategy = load_strategy(spec)
    assert strategy_spec(strategy) == spec
    assert strategy.lookback == 2
    spec["config"]["rules"][0]["condition"]["weights"][0]["weight"] = 100
    assert strategy_spec(strategy) == strategy_spec(original)


def test_custom_factory_receives_detached_configuration():
    registry = StrategyRegistry()

    def factory(config):
        return ChangeTemplate(config.pop("period"))

    registry.register(ChangeTemplate.name, "1", factory)
    spec = {"name": ChangeTemplate.name, "version": "1", "config": {"period": 2}}
    assert registry.load(spec).build("1h").lookback == 3
    assert spec["config"] == {"period": 2}
    with pytest.raises(ValueError, match="already registered"):
        registry.register(ChangeTemplate.name, "1", factory)


@pytest.mark.parametrize("spec", [{}, {"name": "unified", "version": "2", "config": {}},
                                  {"name": "unified", "version": "1", "config": []},
                                  {"name": [], "version": "1", "config": {}}])
def test_invalid_specs_fail(spec):
    with pytest.raises(ValueError):
        load_strategy(spec)


def test_factory_wrong_identity_rejected():
    registry = StrategyRegistry()
    registry.register("wrong", "1", lambda config: ChangeTemplate())
    with pytest.raises(ValueError, match="different name"):
        registry.load({"name": "wrong", "version": "1", "config": {}})


def test_combination_clones_each_factor_input():
    class Mutate:
        def calculate(self, frame):
            frame.replace_column(frame.get_column_index("close"), pl.Series("close", [999.0]))
            return frame["close"]

    class Inspect:
        def calculate(self, frame):
            assert frame["close"][0] == 1.
            return frame["close"]

    registry = FactorRegistry()
    registry.register("mutate", "1", lambda spec: Mutate())
    registry.register("inspect", "1", lambda spec: Inspect())
    strategy = UnifiedStrategy(
        execution_timeframe="1h", factor_registry=registry,
        factors=[dict(id=name, name=name, lookback=1) for name in ("mutate", "inspect")],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="mutate", value="inspect"))],
    )
    frame = bars("A", [1.])
    signals = prepare_signals(strategy, {"1h": snapshot({"A": frame})})
    assert signals["A"].long_entry.tolist() == [True]
    assert frame["close"][0] == 1.
