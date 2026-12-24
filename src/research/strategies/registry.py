"""Versioned strategy construction from explicit JSON configuration."""

from copy import deepcopy
from typing import Callable

from .base import Strategy, strategy_spec
from .definitions import definition
from .unified import UnifiedStrategy


class StrategyRegistry:
    def __init__(self):
        self._factories: dict[tuple[str, str], Callable[[dict], Strategy]] = {}
        self._definitions = {}

    def register(self, name: str, version: str, factory: Callable[[dict], Strategy], *,
                 label=None, description="", default_config=None, parameters=None):
        if not all(isinstance(value, str) and value.strip() for value in (name, version)):
            raise ValueError("Strategy name and version must be nonempty strings.")
        if not callable(factory):
            raise TypeError("Strategy factory must be callable.")
        key = (name, version)
        if key in self._factories:
            raise ValueError(f"Strategy already registered: {key}.")
        entry = definition(name, version, label=label, description=description,
                           default_config=default_config, parameters=parameters)
        self._factories[key] = factory
        self._definitions[key] = entry

    def definitions(self):
        """Return detached descriptions; callers cannot mutate registry metadata."""
        return tuple(deepcopy(item) for item in self._definitions.values())

    def load(self, spec: dict) -> Strategy:
        if not isinstance(spec, dict) or set(spec) != {"name", "version", "config"}:
            raise ValueError("Strategy spec requires exactly name, version, and config.")
        if not isinstance(spec["config"], dict):
            raise ValueError("Strategy config must be an object.")
        if not all(isinstance(spec[key], str) and spec[key].strip() for key in ("name", "version")):
            raise ValueError("Strategy name and version must be nonempty strings.")
        key = (spec["name"], spec["version"])
        if key not in self._factories:
            raise ValueError(f"Unknown strategy: {key}.")
        config = self._definitions[key].validate_config(spec["config"])
        result = self._factories[key](config)
        actual = strategy_spec(result)
        if (actual["name"], actual["version"]) != key:
            raise ValueError("Strategy factory returned a different name or version.")
        return result


def builtin_registry() -> StrategyRegistry:
    registry = StrategyRegistry()
    registry.register(UnifiedStrategy.name, UnifiedStrategy.version, lambda config: UnifiedStrategy(**config),
                      label="Alpha factors and rules", default_config=UnifiedStrategy().config,
                      description="Use factor values for entry and exit signals or portfolio targets.")
    return registry


def load_strategy(spec: dict, *, registry: StrategyRegistry | None = None) -> Strategy:
    return (registry if registry is not None else builtin_registry()).load(spec)
