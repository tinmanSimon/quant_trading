"""One serializable factor graph for signal orders and target portfolios."""

from copy import deepcopy
from datetime import timedelta
from graphlib import CycleError, TopologicalSorter
import math

from ..factors import FactorBacktestSpec, FactorRegistry
from ..factors.models import finite_number, json_config, positive_integer
from ..timeframes import INTRADAY_DURATIONS
from .bracket import BracketStrategy


_DURATIONS = {"1d": timedelta(days=1), **INTRADAY_DURATIONS}
_ROLES = {"entry", "short_entry", "exit", "short_exit", "filter"}
_COMPARISONS = {"gt", "gte", "lt", "lte", "cross_above", "cross_below"}
_PRICE_COLUMNS = {"open", "high", "low", "close", "volume"}
_EXTRA_CLOSE = {"momentum", "volatility", "rsi", "wilder_rsi", "breakout", "breakdown"}


def default_schedule(factors, rules=()):
    """Rebalance daily if the graph can only change once per session."""
    return "daily" if all(item["timeframe"] == "1d" for item in (*factors, *rules)) else "every_n_bars"


def entry_rules(strategy):
    """Filters shared with entry rules use the full entry readiness window."""
    names = {strategy.selection} if strategy.selection else set()
    for rule in reversed(strategy.ordered_rules):
        if rule["role"] in ("entry", "short_entry") or rule["name"] in names:
            names.add(rule["name"])
            names.update(rule["depends_on"])
    return names


def _name(value, label):
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError(f"{label} must be a nonempty string without surrounding spaces.")
    return value


def _check_clock(clock, consumer):
    if not isinstance(clock, str) or clock not in _DURATIONS:
        raise ValueError(f"Unsupported timeframe {clock!r}.")
    if _DURATIONS[clock] < _DURATIONS[consumer]:
        raise ValueError(f"A {clock} input is faster than its {consumer} consumer.")


def _factor(raw, execution, registry):
    raw = json_config(raw)
    alias = _name(raw.pop("id", None), "Factor ID")
    if alias.startswith("__") or alias in {"timestamp", "symbol", "score", "rebalance_id", "decision_timestamp"}:
        raise ValueError(f"Reserved factor ID {alias!r}.")
    tf = raw.pop("timeframe", execution)
    _check_clock(tf, execution)
    if set(raw) - {"name", "lookback", "version", "config"}:
        raise ValueError("A factor needs id, name, timeframe, lookback, optional version and config.")
    name = _name(raw.get("name"), "Factor calculation")
    raw.setdefault("lookback", 1 if name in _PRICE_COLUMNS else 20)
    spec = registry.resolve(raw)
    registry.load(spec)  # Validate registration before preflight reads market data.
    if name in _PRICE_COLUMNS and spec.lookback != 1:
        raise ValueError(f"{name} reads the current completed bar. Choose lookback 1.")
    if name in {"sma", "wilder_rsi"} and not (2 if name == "wilder_rsi" else 1) <= spec.lookback <= 100_000:
        raise ValueError(f"Invalid {name} period.")
    factor = dict(id=alias, name=name, timeframe=tf, lookback=spec.lookback,
                  version=spec.version, config=json_config(spec.config))
    return factor, spec


def _weights(items, factors):
    if not isinstance(items, list) or not items:
        raise ValueError("Provide at least one weighted factor.")
    result = []
    used = set()
    for item in items:
        if not isinstance(item, dict) or set(item) - {"factor", "direction", "weight"}:
            raise ValueError("Each weight needs a factor and optional direction and weight.")
        name = _name(item.get("factor"), "Weighted factor")
        if name not in factors:
            raise ValueError(f"Unknown factor ID {name!r}.")
        if name in used:
            raise ValueError(f"Duplicate weighted factor {name!r}.")
        used.add(name)
        direction = item.get("direction", 1)
        weight = finite_number(item.get("weight", 1), "weight")
        if type(direction) is not int or direction not in {-1, 1} or weight == 0:
            raise ValueError("Use direction 1 or -1 and a positive weight.")
        result.append(dict(factor=name, weight=weight, direction=direction))
    if not math.isfinite(sum(item["weight"] for item in result)):
        raise ValueError("Total weight must be finite.")
    return result


def _condition(raw, factors):
    """Validate a condition and collect every factor it consumes."""
    if not isinstance(raw, dict):
        raise ValueError("Each rule requires a condition object.")
    op = _name(raw.get("op"), "Condition operator")
    if op == "always" and len(raw) == 1:
        return raw, ()
    if op in _COMPARISONS and set(raw) == {"op", "value", "factor"}:
        inputs = [_name(raw["factor"], "Factor ID")]
        if isinstance(raw["value"], str):
            inputs.append(raw["value"])
        else:
            finite_number(raw["value"], "value", minimum=-math.inf)
        if missing := set(inputs) - factors.keys():
            raise ValueError(f"Unknown factor IDs: {sorted(missing)}.")
        return raw, tuple(inputs)
    if op in {"top_n", "percentile"} and set(raw) == {"op", "value", "weights"}:
        raw["weights"] = _weights(raw["weights"], factors)
        if op == "top_n":
            positive_integer(raw["value"], "top_n")
        elif finite_number(raw["value"], "percentile", maximum=1) == 0:
            raise ValueError("Percentile must be a positive fraction at most one.")
        return raw, tuple(item["factor"] for item in raw["weights"])
    raise ValueError(f"Unknown operator or invalid parameters for condition {op!r}.")


def _rules(strategy, items, factors):
    if not isinstance(items, list):
        raise ValueError("Rules must be a list.")
    rules = {}
    for item in items:
        rule = json_config(item)
        if set(rule) - {"name", "timeframe", "role", "condition", "depends_on", "match"}:
            raise ValueError("Unsupported rule parameters.")
        name = _name(rule.get("name"), "Rule name")
        if name in rules:
            raise ValueError("Rule names must be unique.")
        tf = rule.setdefault("timeframe", strategy.execution_timeframe)
        _check_clock(tf, strategy.execution_timeframe)
        role = _name(rule.get("role"), "Rule role")
        if role not in _ROLES or (strategy.mode != "signals" and role != "filter"):
            raise ValueError(f"Unsupported {strategy.mode} role {role!r}.")
        if role != "filter" and tf != strategy.execution_timeframe:
            raise ValueError(f"{name}: entry and exit rules must use the execution timeframe.")
        if role.startswith("short_") and not strategy.enable_shorts:
            raise ValueError(f"{name}: short signals require enable_shorts.")
        deps = rule.setdefault("depends_on", [])
        if (not isinstance(deps, list) or not all(isinstance(d, str) for d in deps)
                or len(set(deps)) != len(deps) or rule.setdefault("match", "all") not in ("all", "any")):
            raise ValueError("List unique prerequisites and choose match 'all' or 'any'.")
        cond, inputs = strategy.parse_condition(name, rule.get("condition"), factors)
        rule["condition"] = cond
        strategy.rule_inputs[name] = inputs
        strategy.lookbacks.setdefault(tf, 1)
        for alias in inputs:
            source = factors[alias]["timeframe"]
            _check_clock(source, tf)
            strategy.clock_dependencies.add((tf, source))
            if cond["op"] in {"cross_above", "cross_below"}:
                strategy.lookbacks[source] = max(strategy.lookbacks[source], strategy.observations[alias] + 1)
                strategy.lookbacks[tf] = max(strategy.lookbacks[tf], 2)
        rules[name] = rule

    graph = {name: rule["depends_on"] for name, rule in rules.items()}
    used = {name for deps in graph.values() for name in deps}
    if missing := used - rules.keys():
        raise ValueError(f"Unknown rule dependencies: {sorted(missing)}.")
    try:
        ordered = tuple(TopologicalSorter(graph).static_order())
    except CycleError as error:
        raise ValueError("Rule dependencies contain a cycle.") from error
    if strategy.mode == "signals" and not any(r["role"] in {"entry", "short_entry"} for r in rules.values()):
        raise ValueError("Provide at least one entry or short_entry rule.")
    if strategy.selection is not None:
        if strategy.mode != "portfolio" or strategy.selection not in rules:
            raise ValueError("Portfolio selection must name a filter rule.")
        used.add(strategy.selection)
    if strategy.exit_on_screen_failure is not None:
        screen = rules.get(strategy.exit_on_screen_failure)
        if not screen or screen["role"] != "filter" or screen["timeframe"] != "1d":
            raise ValueError("exit_on_screen_failure must name a 1d filter rule.")
        used.add(strategy.exit_on_screen_failure)
    for name in ordered:
        rule = rules[name]
        if strategy.mode != "screen" and rule["role"] == "filter" and name not in used:
            raise ValueError(f"{name}: filter has no dependent rule.")
        for dep in graph[name]:
            parent = rules[dep]["timeframe"]
            _check_clock(parent, rule["timeframe"])
            strategy.clock_dependencies.add((rule["timeframe"], parent))
    return list(rules.values()), tuple(rules[name] for name in ordered)


def _example(mode, timeframe):
    factors = [dict(id="momentum", name="momentum", timeframe="1d", lookback=20)]
    weights = [dict(factor="momentum", direction=1, weight=1.)]
    if mode == "portfolio":
        factors.append(dict(id="volatility", name="volatility", timeframe="1d", lookback=20))
        weights.append(dict(factor="volatility", direction=-1, weight=1.))
        return factors, [], weights
    factors.append(dict(id="distance", name="sma_distance", timeframe=timeframe, lookback=20))
    return factors, [
        dict(name="leaders", role="filter", timeframe="1d", condition=dict(op="top_n", weights=weights, value=20)),
        dict(name="buy", role="entry", timeframe=timeframe, depends_on=["leaders"],
             condition=dict(op="gt", factor="distance", value=0.)),
        dict(name="sell", role="exit", timeframe=timeframe, condition=dict(op="lt", factor="distance", value=0.)),
    ], None


class _MarketGraph:
    """Validate factors and rules without requiring a portfolio or an order."""

    def parse_condition(self, name, condition, factors):
        return _condition(condition, factors)

    def _prepare_factors(self, factors):
        by_id = {}
        self.factor_specs, self.observations = {}, {}
        self.lookbacks = {self.execution_timeframe: 1}
        for raw in factors:
            item, spec = _factor(raw, self.execution_timeframe, self.factor_registry)
            key, tf = item["id"], item["timeframe"]
            if key in by_id:
                raise ValueError("Factor IDs must be unique.")
            by_id[key], self.factor_specs[key] = item, spec
            self.observations[key] = spec.lookback + int(spec.name in _EXTRA_CLOSE)
            self.lookbacks[tf] = max(self.lookbacks.get(tf, 0), self.observations[key])
        return by_id

    def _compile_graph(self, factors, rules):
        self.rule_inputs, self.clock_dependencies = {}, set()
        by_id = self._prepare_factors(factors)
        self.factors = list(by_id.values())
        self.rules, self.ordered_rules = _rules(self, rules, by_id)
        self.lookback = self.lookbacks[self.execution_timeframe]
        return by_id


class UnifiedStrategy(_MarketGraph, BracketStrategy):
    """Compute factors at their native closes, then produce orders or portfolio scores."""

    name = "unified"
    version = "1"

    def __init__(self, *, execution_timeframe="15m", mode="signals", factors=None, rules=None,
                 selection=None, weights=None, portfolio=None, factor_registry=None,
                 allow_overnight=True, max_holding_days=None, stop_loss=None, trailing_stop=None,
                 take_profit=None, enable_shorts=False, exit_on_screen_failure=None):
        _check_clock(execution_timeframe, execution_timeframe)
        if mode not in ("signals", "portfolio"):
            raise ValueError("Choose signals or portfolio mode.")
        if type(allow_overnight) is not bool or type(enable_shorts) is not bool:
            raise ValueError("allow_overnight and enable_shorts must be booleans.")
        if max_holding_days is not None:
            positive_integer(max_holding_days, "max_holding_days")
        for name, value in (("stop_loss", stop_loss), ("trailing_stop", trailing_stop)):
            if value is not None and not 0 < finite_number(value, name) < 1:
                raise ValueError(f"{name} must be a positive fraction below one.")
        if take_profit is not None and (not finite_number(take_profit, "take_profit")
                                        or enable_shorts and take_profit >= 1):
            raise ValueError("take_profit must be positive and below one when shorts are enabled.")
        if mode == "portfolio" and (not allow_overnight or enable_shorts or any(v is not None for v in (
                max_holding_days, stop_loss, trailing_stop, take_profit, exit_on_screen_failure))):
            raise ValueError("Portfolio mode uses portfolio controls, without signal position options.")
        if mode == "signals" and (portfolio is not None or weights is not None):
            raise ValueError("Portfolio settings and weights require portfolio mode.")
        self.execution_timeframe, self.mode = execution_timeframe, mode
        self.enable_shorts, self.allow_overnight = enable_shorts, allow_overnight
        self.max_holding_days = max_holding_days
        self.stop_loss, self.trailing_stop, self.take_profit = stop_loss, trailing_stop, take_profit
        self.exit_on_screen_failure = None if exit_on_screen_failure is None else _name(exit_on_screen_failure, "Screen")
        self.selection = None if selection is None else _name(selection, "Selection")
        self.factor_registry = FactorRegistry() if factor_registry is None else factor_registry
        if factors is None and rules is None:
            factors, rules, example_weights = _example(mode, execution_timeframe)
            if weights is None:
                weights = example_weights
        if not isinstance(factors, list):
            raise ValueError("Factors must be a list.")
        by_id = self._compile_graph(factors, [] if rules is None else rules)
        self.weights, self.portfolio = None, None
        if mode == "portfolio":
            if weights is None:
                weights = [dict(factor=alias) for alias in by_id]
            self.weights = _weights(weights, by_id)
            settings = json_config(portfolio) if portfolio is not None else {}
            if "factors" in settings:
                raise ValueError("Configure factors outside portfolio settings.")
            if default_schedule(self.factors, self.rules) == "daily":
                settings.setdefault("schedule", {"name": "daily"})
            policy = FactorBacktestSpec.from_dict(settings)
            if policy.portfolio.name == "inverse_volatility":
                column = policy.portfolio.config.get("volatility_factor", "volatility")
                if not isinstance(column, str) or column not in by_id:
                    raise ValueError("Inverse volatility requires an explicit volatility factor ID.")
            self.portfolio = policy.to_dict()
            del self.portfolio["factors"]

    @property
    def config(self):
        config = {key: getattr(self, key) for key in (
            "execution_timeframe", "mode", "factors", "rules", "selection", "weights", "portfolio",
            "allow_overnight", "max_holding_days", "stop_loss", "take_profit", "enable_shorts",
            "exit_on_screen_failure")}
        # Preserve the serialized identity of strategies that do not use a trailing stop.
        if self.trailing_stop is not None:
            config["trailing_stop"] = self.trailing_stop
        return deepcopy(config)

    def entry_signal(self, history):
        raise ValueError("Use prepared signals from the unified factor graph.")


def default_config(mode="signals", execution_timeframe="15m"):
    return UnifiedStrategy(mode=mode, execution_timeframe=execution_timeframe).config
