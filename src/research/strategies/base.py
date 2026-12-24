"""Versioned, serializable research strategies and private templates."""

from __future__ import annotations

from abc import ABC, abstractmethod
from copy import deepcopy
import json


class Strategy(ABC):
    """Every strategy declares a version, required history and deterministic configuration."""

    name: str
    version: str = "1"
    lookback: int

    @property
    @abstractmethod
    def config(self) -> dict:
        """Complete JSON configuration needed to reproduce this strategy."""


class StrategyTemplate(Strategy):
    """Registered presets compile to the same factor graph as the editor."""

    @abstractmethod
    def build(self, timeframe: str):
        """Return a configured UnifiedStrategy for the selected interval."""


def strategy_spec(strategy: Strategy) -> dict:
    if not isinstance(strategy, Strategy):
        raise TypeError("strategy must be a Strategy instance.")
    for field in ("name", "version"):
        value = getattr(strategy, field, None)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Strategy {field} must be a nonempty string.")
    lookback = getattr(strategy, "lookback", None)
    if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 1:
        raise ValueError("Strategy lookback must be a positive integer.")
    config = deepcopy(strategy.config)
    if not isinstance(config, dict):
        raise TypeError("Strategy config must be a JSON object.")
    # Round-tripping detaches nested containers and rejects NaN/Infinity.
    config = json.loads(json.dumps(config, allow_nan=False, sort_keys=True))
    return {"name": strategy.name, "version": strategy.version, "config": config}


def positive_integer(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer.")
    return value
