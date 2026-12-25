"""Immutable views available to strategy callbacks. No source frames or future rows."""

from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Mapping

import polars as pl


@dataclass(frozen=True, slots=True)
class Position:
    ticker: str
    direction: str
    quantity: float
    entry_price: float
    entry_timestamp: datetime
    holding_sessions: int
    unrealized_return: float
    stop_price: float | None = None


@dataclass(frozen=True, slots=True)
class ScreenContext:
    timestamp: datetime
    universe: Mapping
    _histories: Mapping
    _columns: tuple

    @property
    def frame(self):
        """One row per eligible ticker at this completed close."""
        schema = {"ticker": pl.String, **dict.fromkeys(self._columns, pl.Float64)}
        return pl.DataFrame([{"ticker": s, **values} for s, values in self.universe.items()], schema=schema)

    def history(self, ticker, id, n):
        return _history(self._histories[ticker], id, n)

    def top_n(self, id, n, *, prefer="higher"):
        if id not in self._columns or prefer not in {"higher", "lower"} or type(n) is not int or n < 1:
            raise ValueError("Provide a declared alpha ID, a positive count and prefer='higher' or 'lower'.")
        return sorted(self.universe, key=lambda s: self.universe[s][id], reverse=prefer == "higher")[:n]


def _history(series, key, n):
    if key not in series:
        raise ValueError(f"Undeclared alpha {key!r}. Include it in alphas.")
    if type(n) is not int or not 1 <= n <= len(series[key]):
        raise ValueError(f"{key}: requested {n} observations, declared history is {len(series[key])}.")
    return series[key][-n:]


@dataclass(frozen=True, slots=True)
class TradeContext:
    ticker: str
    timestamp: datetime
    positions: Mapping
    cash: float
    equity: float
    _histories: Mapping

    @property
    def position(self):
        return self.positions.get(self.ticker)

    def history(self, id, n):
        """Oldest first. One step is one observation of the alpha's native clock."""
        return _history(self._histories, id, n)

    def alpha(self, id, offset=0):
        if type(offset) is not int or offset < 0:
            raise ValueError("Offset must be a nonnegative integer.")
        # The scalar accessor is called repeatedly within a trade rule.
        # Index the native observations directly instead of slicing a tuple.
        series = self._histories.get(id)
        if series is None or offset >= len(series):
            return self.history(id, offset + 1)[0]  # Same declaration errors as history().
        return series[-1 - offset]

    def _value(self, reference, offset):
        return self.alpha(reference, offset) if isinstance(reference, str) else reference

    def greater_than(self, left, right):
        return self.alpha(left) > self._value(right, 0)

    def cross_above(self, left, right):
        return (self.alpha(left, 1) <= self._value(right, 1)
                and self.alpha(left) > self._value(right, 0))

    def cross_below(self, left, right):
        return (self.alpha(left, 1) >= self._value(right, 1)
                and self.alpha(left) < self._value(right, 0))


def screen_context(stamp, data, columns):
    universe = {ticker: MappingProxyType({k: v[-1] for k, v in values.items()})
                for ticker, values in data.items()}
    return ScreenContext(stamp, MappingProxyType(universe), MappingProxyType(data), tuple(columns))
