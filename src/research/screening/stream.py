"""Resumable native alpha calculations for a single ticker and timeframe."""

from copy import copy

import numpy as np
import polars as pl

from ..strategies.rules import FactorCalculator


def _sma(prices, period, state):
    from ..analysis.indicators.windows import repair_average

    # TA-Lib adds the incoming close, emits the mean, then removes the
    # outgoing close. Summing just the last N prices changes rounding at
    # exact crossover thresholds. Accumulate in the original operation order.
    carry, tail, peak = state if state is not None else (0., np.empty(0), 0.)
    warmup = min(len(prices), period - 1 - len(tail))
    window = np.concatenate((tail, prices))
    updates = np.empty(1 + 2 * len(prices) - warmup)
    updates[0] = carry
    updates[1:warmup + 1] = prices[:warmup]
    updates[warmup + 1::2] = prices[warmup:]
    updates[warmup + 2::2] = -window[:len(prices) - warmup]
    np.cumsum(updates, out=updates)
    result = np.full(len(prices), np.nan)
    result[warmup:] = updates[warmup + 1::2] / period
    peak = repair_average(window, period, result, prefix=len(tail), peak=peak)
    return result, (updates[-1], window[1 - period:].copy(), peak)


def _wilder(prices, period, state):
    # RSI itself is not a sufficient checkpoint. Retain the two smoothed
    # averages (or their partial sums until the first N changes arrive).
    previous, count, gain, loss = state if state is not None else (None, 0, 0., 0.)
    # TA-Lib applies a precomputed reciprocal at the seed and on each step.
    weight = 1. / period
    result = np.full(len(prices), np.nan)
    for index, price in enumerate(prices.tolist()):
        if previous is not None:
            change = price - previous
            if count == period:
                gain *= period - 1
                loss *= period - 1
            else:
                count += 1
            if change < 0:
                loss -= change
            else:
                gain += change
            if count == period:
                gain *= weight
                loss *= weight
                total = gain + loss
                result[index] = 100. * (gain / total) if total else 0.
        previous = price
    return result, (previous, count, gain, loss)


def _rolling_sum(values, period, state):
    """Continue Polars' distinct Kahan corrections for eviction and insertion."""
    total, plus, minus, tail = state if state is not None else (0., 0., 0., ())
    window = tail + tuple(values.tolist())
    result = np.full(len(values), np.nan)
    for i in range(len(tail), len(window)):
        if i >= period:
            delta = -window[i - period] - minus
            next_total = total + delta
            minus = (next_total - total) - delta
            total = next_total
        delta = window[i] - plus
        next_total = total + delta
        plus = (next_total - total) - delta
        total = next_total
        if i >= period - 1:
            result[i - len(tail)] = total
    return result, (total, plus, minus, window[-period:])


def _rolling(frame, name, period, state):
    if name == "average_volume":
        total, carry = _rolling_sum(frame["volume"].to_numpy(), period, state)
        return total / period, carry
    if name == "red_bar_high_percentage":
        opened, high = frame["open"].to_numpy(), frame["high"].to_numpy()
        red = frame["close"].to_numpy() < opened
        count, n = _rolling_sum(red.astype(float), period, state[0] if state else None)
        value = np.divide(high - opened, high, where=red, out=np.zeros(len(high)))
        total, t = _rolling_sum(value, period, state[1] if state else None)
        return np.divide(total, count, where=count > 0, out=np.full(len(high), np.nan)), (n, t)
    # Simple RSI uses a fixed window of changes, unlike Wilder RSI.
    close = frame["close"].to_numpy()
    changes = np.diff(close, prepend=state[0]) if state else np.diff(close)
    gain, g = _rolling_sum(np.maximum(changes, 0.), period, state[1] if state else None)
    total, t = _rolling_sum(np.abs(changes), period, state[2] if state else None)
    rsi = np.divide(100. * gain, total, where=total != 0, out=np.full(len(total), 50.))
    return (rsi if state else np.r_[np.nan, rsi]), (close[-1], g, t)


def _continue(frame, available, spec, state):
    """Restart a numerical accumulator at each unavailable observation."""
    name, period = spec.name, spec.lookback

    def update(part, state):
        if name in {"sma", "sma_distance", "wilder_rsi"}:
            close = part["close"].to_numpy().astype(float, copy=False)
            fn = _wilder if name == "wilder_rsi" else _sma
            segment, state = fn(close, period, state)
            if np.isinf(segment).any():
                raise ValueError(f"{name} produced non-finite values.")
            if name == "sma_distance":
                segment = close / segment - 1
            return segment, state
        return _rolling(part, name, period, state)

    if available.all():
        return update(frame, state)
    values = np.full(frame.height, np.nan)
    edges = np.flatnonzero(np.diff(available, prepend=False, append=False))
    for first, last in edges.reshape(-1, 2):
        part = frame.slice(int(first), int(last - first))
        values[first:last], state = update(part, None if first else state)
    return values, state if available[-1] else None


class AlphaStream:
    """One append-only calculation graph. Fork before publishing a new checkpoint.

    Native indicators keep numerical carries. Scalar windows and explicitly
    bounded vectors receive only the context for the first new output. For an
    opaque vector the declared warm-up says nothing about earlier dependencies,
    so replay that alias's uninterrupted input stretch and report it to callers.
    """

    def __init__(self, calculator: FactorCalculator, tf: str, *, only=None):
        self.calculator = calculator
        plan = calculator.strategy
        self._windows = {}
        self._stateful = {}
        self._states = {}
        self._counts = {}
        self._retained = {}
        self._past = {}
        self._tail = None
        self._age = 0
        self.fallbacks = set()
        self.replays = {}
        self.output_count = self.replayed_outputs = 0
        for alias, source in plan.timeframes.items():
            if source != tf or (only is not None and alias not in only):
                continue
            spec = plan.factor_specs[alias]
            kind = calculator.execution[alias].kind
            if kind == "stateful":
                self._stateful[alias] = spec
            elif kind == "native":
                self._windows[alias] = plan.observations[alias] - 1
            else:
                self._windows[alias] = None if kind == "series" else spec.lookback - 1

    def export_state(self):
        """Only numeric state and input rows. Factories are always resolved afresh."""
        return {key: getattr(self, key) for key in
                ("_states", "_counts", "_retained", "_past", "_tail", "_age", "output_count")}

    @classmethod
    def from_state(cls, payload):
        stream = cls.__new__(cls)
        stream.calculator = None
        stream._states = payload["_states"]
        stream._counts = payload["_counts"]
        stream._retained = payload["_retained"]
        stream._past = payload["_past"]
        stream._tail = payload["_tail"]
        stream._age = payload["_age"]
        stream.output_count = payload["output_count"]
        stream.fallbacks = set()
        stream.replays = {}
        stream.replayed_outputs = 0
        if (not all(isinstance(d, dict) for d in
                    (stream._states, stream._counts, stream._retained, stream._past))
                or not all(type(n) is int and n >= 0 for n in
                           (*stream._counts.values(), *stream._retained.values(), stream._age, stream.output_count))
                or stream.output_count != sum(stream._counts.values())
                or not (stream._states.keys() | stream._retained.keys() | stream._past.keys()) <= stream._counts.keys()
                or (stream._tail is not None and not isinstance(stream._tail, pl.DataFrame))
                or max(stream._retained.values(), default=0) > (stream._tail.height if stream._tail is not None else 0)):
            raise ValueError("Invalid cached alpha state.")
        return stream

    def adopt(self, prior, bindings):
        """Copy reusable state onto a fresh graph. Keep forks transactionally isolated."""
        for alias, name in bindings.items():
            if name in prior._states:
                self._states[alias] = prior._states[name]
            if name in prior._retained:
                self._retained[alias] = prior._retained[name]
            if name in prior._counts:
                self._counts[alias] = prior._counts[name]
            # A newly added window can need more parent context than an
            # existing window. Preserve whichever tail is longer.
            if name in prior._past and len(prior._past[name]) > len(self._past.get(alias, ())):
                self._past[alias] = prior._past[name]
        if prior._tail is not None and (self._tail is None or prior._tail.height > self._tail.height):
            self._tail = prior._tail
        self._age = max(self._age, prior._age)
        self.output_count = sum(self._counts.values())

    def fork(self, calculator=None):
        """Share immutable context until the next successful append replaces it."""
        clone = copy(self)
        if calculator is not None:
            clone.calculator = calculator
        return clone

    def _prefix(self, alias, age):
        window = self._windows[alias]
        if window is None:
            return age
        spec = self.calculator.strategy.factor_specs[alias]
        if spec.name == "volatility" and self.calculator.execution[alias].kind == "native":
            # Polars restarts its rolling variance accumulator every full
            # window. Keep the start of that block on the original phase.
            window += age % spec.lookback
        return min(age, window)

    def _calculate(self, frame, available, alias, values, fallbacks, combined):
        spec = self.calculator.strategy.factor_specs[alias]
        inputs = {k: values[k] for k in self.calculator.execution[alias].dependencies}
        prefix = self._retained.get(alias, 0) if available[0] else 0
        if prefix and self._windows[alias] is None:
            if any(not np.isfinite(dep[0]) for dep in inputs.values()):
                prefix = 0
            elif prefix >= spec.lookback:
                fallbacks.add(alias)
        if frame.height + prefix < spec.lookback:
            return np.full(frame.height, np.nan)
        if prefix:
            # Keep each callback window contiguous across an append boundary.
            frame = (combined.tail(prefix + frame.height) if combined is not None
                     else self._tail.tail(prefix).vstack(frame).rechunk())
            available = np.concatenate((np.ones(prefix, bool), available))
            inputs = {key: np.concatenate((self._past[key][-prefix:], v)) for key, v in inputs.items()}
        output = self.calculator.values(frame, alias, available, inputs)
        if alias in fallbacks:
            self.replays[alias] = int(np.count_nonzero(np.isfinite(output[:prefix])))
            self.replayed_outputs += self.replays[alias]
        return output[prefix:].copy() if prefix else output

    def _retain(self, frame, available, values, combined):
        """Keep exactly the prior input rows needed for the next new bar."""
        gaps = np.flatnonzero(~available)
        age = frame.height + self._age if not len(gaps) else frame.height - int(gaps[-1]) - 1
        retained, lengths = {}, {}
        for alias, window in self._windows.items():
            deps = self.calculator.execution[alias].dependencies
            count = self._prefix(alias, age)
            if window is None and deps:
                # Any bad dependency resets the opaque series. Its previous
                # stretch can be released without rescanning old data.
                count = min(count, self._retained.get(alias, 0) + frame.height)
                for key in deps:
                    invalid = np.flatnonzero(~np.isfinite(values[key]))
                    if len(invalid):
                        count = min(count, frame.height - int(invalid[-1]) - 1)
            if count:
                retained[alias] = count
                for key in deps:
                    lengths[key] = max(lengths.get(key, 0), count)

        # A Polars slice or NumPy view would pin an entire warm-up frame.
        keep = max(retained.values(), default=0)
        tail, past = None, {}
        if keep > frame.height:
            tail = (combined.tail(keep) if combined is not None
                    else self._tail.tail(keep - frame.height).vstack(frame).rechunk())
        elif keep:
            tail = frame.gather(np.arange(frame.height - keep, frame.height))
        for key, count in lengths.items():
            if count > frame.height:
                past[key] = np.concatenate((self._past[key][frame.height - count:], values[key]))
            else:
                past[key] = values[key][-count:].copy()
        self._age, self._retained, self._tail, self._past = age, retained, tail, past

    def advance(self, frame: pl.DataFrame, availability: np.ndarray | None, *, supplied=None):
        """Consume exactly the incoming rows and return one native value per row."""
        self.replayed_outputs = 0
        self.replays = {}
        available = np.ones(frame.height, bool) if availability is None else np.asarray(availability, dtype=bool)
        if available.shape != (frame.height,):
            raise ValueError("Provide one availability flag per incoming bar.")
        if frame.is_empty():
            self.fallbacks = set()
            return {key: np.empty(0) for key in (*self._stateful, *self._windows)}
        values, states, fallbacks = dict(supplied or {}), {}, set()
        if self._stateful:
            self._check_conventions()
        for alias, spec in self._stateful.items():
            values[alias], states[alias] = _continue(frame, available, spec, self._states.get(alias))
        # Combine bounded tails once for all callbacks and the next checkpoint.
        # Never pin a large history through a slice after dropping a series,
        # or build an opaque series' history when its inputs can reset it.
        combined = None
        if (self._tail is not None and available[0] and None not in self._windows.values()
                and self._tail.height == max(self._retained.values(), default=0)):
            combined = self._tail.vstack(frame).rechunk()
        for alias in self._windows:
            try:
                values[alias] = self._calculate(frame, available, alias, values, fallbacks, combined)
            except Exception as exc:
                raise ValueError(f"{alias}: {exc}") from exc
        if self._windows:
            self._retain(frame, available, values, combined)
        else:
            # A dropped window may have shared a parent with a live accumulator.
            self._tail, self._past, self._retained, self._age = None, {}, {}, 0
        self._counts = {k: self._counts.get(k, 0) + int(np.count_nonzero(np.isfinite(v)))
                        for k, v in values.items() if not supplied or k not in supplied}
        self.output_count = sum(self._counts.values())
        self._states, self.fallbacks = states, fallbacks
        return values

    def _check_conventions(self):
        names = {spec.name for spec in self._stateful.values()}
        if names & {"sma", "sma_distance", "wilder_rsi"}:
            import talib
            if talib.get_compatibility() != 0 or ("wilder_rsi" in names and talib.get_unstable_period("RSI")):
                raise ValueError("research.analysis.indicators requires TA-Lib default compatibility and zero unstable periods")
