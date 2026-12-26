"""Factor factories are independent of portfolio selection and execution."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
import json
from numbers import Real

import numpy as np
import polars as pl

from .models import FactorSpec, json_config, finite_number
from .windows import batch_threshold, batch_windows, window_plan


@dataclass(frozen=True)
class ComponentDefinition:
    name: str
    version: str
    label: str
    description: str
    default_config: dict
    parameters: dict

    def validate_config(self, config):
        config = json_config(config)
        if set(config) - set(self.parameters):
            raise ValueError(f"Unknown configuration for {self.name}: {sorted(set(config) - set(self.parameters))}.")
        merged = {**deepcopy(self.default_config), **config}
        for name, parameter in self.parameters.items():
            if name not in merged:
                raise ValueError(f"Missing configuration {name} for {self.name}.")
            value = merged[name]
            kind = parameter.get("type")
            if kind == "integer":
                if type(value) is not int:
                    raise ValueError(f"{name} must be an integer.")
            elif kind == "number":
                finite_number(value, name, minimum=parameter.get("minimum", float("-inf")))
            elif kind == "string":
                if not isinstance(value, str):
                    raise ValueError(f"{name} must be a string.")
            elif kind == "boolean":
                if type(value) is not bool:
                    raise ValueError(f"{name} must be a boolean.")
            elif kind != "json":
                raise ValueError(f"Unsupported parameter type for {name}.")
            for bound, compare in (("minimum", lambda x, y: x < y), ("maximum", lambda x, y: x > y)):
                if bound in parameter and compare(value, parameter[bound]):
                    raise ValueError(f"{name} violates its {bound}.")
            if "choices" in parameter and not any(type(value) is type(choice) and value == choice for choice in parameter["choices"]):
                raise ValueError(f"{name} must be one of its registered choices.")
        return merged


class _Registry:
    kind = "component"

    def __init__(self):
        self._factories = {}
        self._definitions = {}

    def register(self, name, version, factory, *, label=None, description="", default_config=None, parameters=None):
        from .models import ComponentSpec
        ComponentSpec(name, version)
        if not callable(factory):
            raise TypeError(f"{self.kind} factory must be callable.")
        key = (name, version)
        if key in self._factories:
            raise ValueError(f"{self.kind} already registered: {key}.")
        definition = ComponentDefinition(name, version, label or name, description,
                                         json_config(default_config or {}), json_config(parameters or {}))
        definition.validate_config(definition.default_config)
        self._factories[key] = factory
        self._definitions[key] = definition

    def definitions(self):
        return tuple(deepcopy(item) for item in self._definitions.values())

    def _resolve(self, spec):
        key = (spec.name, spec.version)
        if key not in self._factories:
            raise ValueError(f"Unknown {self.kind}: {key}.")
        return self._factories[key], self._definitions[key].validate_config(spec.config)


class _PriceFactor:
    def __init__(self, spec):
        self.spec = spec

    def calculate(self, frame):
        lookback = self.spec.lookback
        close = pl.col("close").cast(pl.Float64)
        name = self.spec.name
        if name in {"open", "high", "low", "close", "volume"}:
            value = pl.col(name)
        elif name == "momentum":
            value = close / close.shift(lookback) - 1
        elif name == "volatility":
            returns = close / close.shift(1) - 1
            value = returns.rolling_std(lookback, min_samples=lookback, ddof=0)
        elif name in {"sma", "sma_distance"}:
            from research.analysis.indicators import moving_average
            prices = frame["close"].cast(pl.Float64)
            mean = prices if lookback == 1 else moving_average(frame, period=lookback).frame["value"]
            return (mean if name == "sma" else prices / mean - 1).alias(name)
        elif name == "average_volume":
            value = pl.col("volume").rolling_mean(lookback)
        elif name == "rsi":
            changes = close.diff()
            up = changes.clip(lower_bound=0).rolling_sum(lookback)
            total = changes.abs().rolling_sum(lookback)
            value = pl.when(total == 0).then(50.).otherwise(100 * up / total)
        elif name == "wilder_rsi":
            from research.analysis.indicators import rsi
            return rsi(frame, period=lookback).frame["value"].alias(name)
        elif name == "breakout":
            value = close / pl.col("high").shift().rolling_max(lookback) - 1
        elif name == "breakdown":
            value = close / pl.col("low").shift().rolling_min(lookback) - 1
        elif name == "red_bar_high_percentage":
            red = pl.col("close") < pl.col("open")
            count = red.cast(pl.Float64).rolling_sum(lookback, min_samples=lookback)
            total = pl.when(red).then((pl.col("high") - pl.col("open")) / pl.col("high")).otherwise(0).rolling_sum(
                lookback, min_samples=lookback)
            value = pl.when(count > 0).then(total / count).otherwise(None)
        else:
            raise ValueError(f"No price formula for {name!r}.")
        return frame.select(value.cast(pl.Float64).alias(name)).to_series()


@dataclass
class WindowWork:
    """Per-invocation counts of ready windows, including null callback results."""

    adaptive: bool
    batched: int = 0
    individual: int = 0


class _WindowFactor:
    """Only hand a custom calculation its declared completed history window."""

    def __init__(self, spec, callback, plan=None, batch_from=None):
        self.spec, self.callback, self.plan = spec, callback, plan
        self.batch_from = batch_from if not spec.config else None

    def calculate(self, frame, *, inputs=None, work=None):
        values = self.window_values(frame, inputs, work)
        if isinstance(values, pl.Series):
            return values
        return pl.Series(self.spec.name, values, dtype=pl.Float64)

    def window_values(self, frame, inputs, work):
        """Return a batched Series or an already validated list of scalar outputs."""
        # A Polars reduction can add partial sums in a different order for
        # each physical chunk. Filtering a feed and appending a cached tail
        # can give identical rows different chunks. Give both the batch and
        # scalar paths one contiguous source for each declared window.
        frame = frame.rechunk()
        if inputs and any(value.n_chunks() > 1 for value in inputs.values()):
            inputs = {key: value.rechunk() for key, value in inputs.items()}
        n = self.spec.lookback
        ready = max(0, frame.height - n + 1)
        if (self.plan is not None and self.batch_from is not None and ready
                and (work is None or not work.adaptive or ready >= self.batch_from)
                and self.callback.__code__.co_argcount == 1 + bool(inputs)):
            result = batch_windows(self.plan, frame, inputs, n, self.spec.name)
            if result is not None:
                if work is not None:
                    work.batched += ready
                return result
        if work is not None:
            work.individual += ready
        values = [None] * min(frame.height, n - 1)
        for i in range(n, frame.height + 1):
            window = frame.clone() if n == frame.height else frame.slice(i - n, n).clone()
            if inputs:
                result = self.callback(window, {key: series.slice(i - n, n) for key, series in inputs.items()})
            else:
                result = self.callback(window, **self.spec.config)
            if result is not None and not isinstance(result, (Real, np.bool_)):
                raise ValueError(f"{self.spec.name} must return a numeric value, boolean or None.")
            values.append(None if result is None else float(result))
        return values


@dataclass(frozen=True)
class FactorExecution:
    """History and execution constraints of a resolved calculation."""

    kind: str
    dependencies: tuple[str, ...]
    batch_from: int | None = None

    @classmethod
    def describe(cls, calculation, dependencies, *, builtin, spec):
        inputs = tuple(dependencies)
        # A custom registry can return a built-in with a different period.
        # Only the standard factory guarantees the declared native recurrence.
        if builtin:
            carries = (spec.name in {"wilder_rsi", "rsi", "average_volume", "red_bar_high_percentage"}
                       or (spec.name in {"sma", "sma_distance"} and spec.lookback > 1))
            return cls("stateful" if carries else "native", inputs)
        if type(calculation) is _WindowFactor and calculation.spec == spec:
            return cls("window", inputs, calculation.batch_from)
        # warmup alone does not bound the history visible to a series.
        bounded = getattr(calculation, "window_bounded", False) is True
        return cls("bounded" if bounded else "series", inputs)


class FactorRegistry(_Registry):
    """Register ``factory(FactorSpec) -> object.calculate(frame) -> Series``.

    Factories must create a fresh instance. Calculations must be causal: output
    at a timestamp may depend only on that timestamp and earlier completed bars.
    External/custom code is trusted; the engine cannot enforce its causality.
    """

    kind = "factor"

    def __init__(self, *, include_builtins=True):
        super().__init__()
        self._file_sources = {}
        if include_builtins:
            for name, label, description in (
                ("momentum", "Momentum", "Close-to-close return over lookback bars."),
                ("volatility", "Volatility", "Population standard deviation of lookback one-bar returns."),
                ("red_bar_high_percentage", "Red-bar high percentage", "Mean (high-open)/high over red bars in the lookback window."),
                ("sma", "SMA", "Mean close over the most recent N bars."),
                ("sma_distance", "SMA distance", "Fractional deviation of the close from its N-bar moving average."),
                ("rsi", "RSI", "Simple-window RSI over N price changes. Flat prices produce 50."),
                ("wilder_rsi", "Wilder RSI", "Wilder-smoothed RSI seeded with N changes. Requires at least two periods."),
                ("average_volume", "Average volume", "Mean volume over the most recent N bars."),
                ("breakout", "Breakout", "Fractional distance above the previous N bars’ highest high."),
                ("breakdown", "Breakdown", "Fractional distance from the previous N bars’ lowest low."),
                *((col, col.title(), f"The current completed bar’s {col}.") for col in ("open", "high", "low", "close", "volume")),
            ):
                self.register(name, "1", _PriceFactor, label=label, description=description)

    def _pin_file_sources(self, source):
        """Identify independent imports of the same local alpha library."""
        self._file_sources = {key: source for key, factory in self._factories.items()
                              if factory is not _PriceFactor}

    def calculation_identity(self, spec):
        """Batch-local identity, resolved while all factories live in the parent."""
        key = spec.name, spec.version
        return self._file_sources.get(key, id(self._factories[key]))

    def _builtin(self, spec):
        """Return a stateless implementation only for a resolved built-in."""
        if self._factories[spec.name, spec.version] is _PriceFactor:
            return _PriceFactor(spec)
        return None

    def register_window(self, name, version, callback, **metadata):
        """Register a scalar callback(window, **config). Booleans map to 0/1."""
        if not callable(callback):
            raise TypeError("Window factor callback must be callable.")
        plan = window_plan(callback)
        threshold = batch_threshold(plan)
        self.register(name, version, lambda spec: _WindowFactor(spec, callback, plan, threshold), **metadata)

    def resolve(self, spec):
        """Return the effective specification with all parameter defaults materialized."""
        if isinstance(spec, dict):
            spec = FactorSpec.from_dict(spec)
        if not isinstance(spec, FactorSpec):
            raise ValueError("Factor registry requires a FactorSpec.")
        _, config = self._resolve(spec)
        return FactorSpec(spec.name, spec.lookback, spec.weight, spec.direction, spec.version, config)

    def load(self, spec):
        resolved = self.resolve(spec)
        result = self._factories[resolved.name, resolved.version](resolved)
        if not callable(getattr(result, "calculate", None)):
            raise TypeError("Factor factory must return an object with calculate(frame).")
        return result


def factor_key(graph, factor):
    """In-process identity before binding upstream inputs and a particular feed.

    Both screen checkpoints and account caches must also identify the
    implementations behind the named dependencies, including relative helpers.
    """
    registry = graph.factor_registry
    alias = factor["id"]
    spec = graph.factor_specs[alias]
    # Subclasses may override load(), even for an otherwise built-in factor.
    implementation = (registry.calculation_identity(spec) if type(registry) is FactorRegistry
                      else id(registry))
    return (factor["timeframe"], type(registry), implementation,
            json.dumps(spec.to_dict(), sort_keys=True), graph.observations[alias])
