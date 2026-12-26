"""Evaluate the same completed-bar factor graph for both execution policies."""

from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import UTC, datetime
from fractions import Fraction
from functools import cached_property, lru_cache
import json
import math
import operator
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl

from ..availability import CloseTimes, _DAY, _indices, execution_readiness, ready_mask
from ..factors.panel import weighted_score_expr
from ..factors.registry import FactorExecution, FactorRegistry, _WindowFactor
from ..progress import report_progress
from ..profiling import measure
from .unified import _PRICE_COLUMNS, entry_rules


_NEW_YORK = ZoneInfo("America/New_York")
_COMPARE = {"gt": operator.gt, "gte": operator.ge, "lt": operator.lt, "lte": operator.le,
            "eq": operator.eq, "ne": operator.ne,
            "cross_above": operator.gt, "cross_below": operator.lt}


@lru_cache(maxsize=16384)
def _stamp(value):
    return datetime.fromtimestamp(int(value), UTC).isoformat()


def _number(value):
    return float(value) if math.isfinite(value) else None


def _mask(values):
    """Uniform pass/availability masks need only a single backing value."""
    if not values.any():
        return np.broadcast_to(False, len(values))
    if values.all():
        return np.broadcast_to(True, len(values))
    return values


@dataclass(slots=True)
class _Clock:
    timeframe: str
    closes: np.ndarray
    at_close: bool
    projections: dict = field(default_factory=dict)
    shared: bool = False
    offset: int | None = None  # Verified suffix of this feed's longest clock.
    _last: int | None = None
    _index: int = -1

    def index(self, stamp):
        daily = self.timeframe == "1d"
        if not np.isscalar(stamp):
            return _indices(self.closes, stamp, daily, self.at_close)
        # Many orders on one open refer to the same frozen daily screen.
        key = stamp // _DAY if daily and not self.at_close else stamp
        if self._last != key:
            self._index = _indices(self.closes, stamp, daily, self.at_close)
            self._last = key
        return self._index

    def align(self, values, target, missing):
        if self is target:
            return values
        index = self.projections.get(id(target))
        if index is None:
            index = self.index(target.closes)
            if self.shared and target.shared and len(self.projections) < 8:
                self.projections[id(target)] = index
        return np.where(index >= 0, values[index], missing)


@dataclass(slots=True)
class _Series:
    clock: _Clock
    values: np.ndarray
    observed: np.ndarray | None = None

    def point(self, stamp, index=None):
        i = self.clock.index(stamp) if index is None else index
        if i < 0 or (self.observed is not None and not self.observed[i]):
            return None, None
        return _number(self.values[i]), _stamp(self.clock.closes[i])


@dataclass(slots=True)
class _Result:
    rule: dict
    clock: _Clock
    inputs: dict[str, _Series]
    known: np.ndarray
    passed: np.ndarray
    ranks: np.ndarray | None = None
    scores: np.ndarray | None = None
    _last_screen: tuple | None = None

    def explain(self, i, rows):
        if self.rule["role"] != "filter":
            return self._explain(i, rows)
        if self._last_screen is None or self._last_screen[0] != i:
            self._last_screen = i, self._explain(i, rows)
        return self._last_screen[1]

    def _explain(self, i, rows):
        condition = self.rule["condition"]
        op = condition.get("tree", condition)["op"]
        record = dict(timeframe=self.clock.timeframe, calculation=op, role=self.rule["role"],
                      closed_at=None, value=None, passed=False)
        if self.ranks is not None:
            record.update(rank=None, score=None)
        if i < 0:
            return record
        stamp = self.clock.closes[i]
        record.update(closed_at=_stamp(stamp), passed=bool(self.passed[i]), available=bool(self.known[i]))
        if self.rule["depends_on"]:
            # A failed prerequisite hides its downstream operands regardless of
            # whether the ticker passes later in the backtest. The evaluation
            # shortcut must never alter evidence already available at this bar.
            gates = []
            for name in self.rule["depends_on"]:
                parent = rows[name]
                j = i if self.clock is parent.clock else parent.clock.index(stamp)
                gates.append(j >= 0 and parent.passed[j])
            if not (all(gates) if self.rule["match"] == "all" else any(gates)):
                return record
        factors = {}
        for alias, series in self.inputs.items():
            index = i if series.clock is self.clock else series.clock.index(stamp)
            value, closed_at = series.point(stamp, index)
            point = dict(timeframe=series.clock.timeframe, closed_at=closed_at, value=value)
            count = condition.get("history", {}).get(alias, 1)
            if count > 1 and index + 1 >= count:
                point["history"] = [_number(v) for v in series.values[index + 1 - count:index + 1]]
            factors[alias] = point
        if factors:
            record["factors"] = factors
            record["value"] = next(iter(factors.values()))["value"]
        if self.ranks is not None:
            record["rank"] = int(self.ranks[i]) if self.ranks[i] else None
            record["score"] = _number(self.scores[i])
            if len(factors) > 1:
                record["value"] = record["score"]
        return record


@dataclass(slots=True)
class PreparedSignals:
    long_entry: np.ndarray
    short_entry: np.ndarray
    exit_long: np.ndarray
    exit_short: np.ndarray
    screen_exit: np.ndarray
    _clock: _Clock
    _results: dict[str, _Result]
    _screen: _Result | None

    def explain(self, index, *, role=None):
        """Trace dependencies at each consumer's close, even on non-nested grids."""
        stamp = self._clock.closes[index]
        needed = {name: set() for name in self._results}
        records = {}
        for name, row in reversed(self._results.items()):
            if role is not None and row.rule["role"] != role and not needed[name]:
                continue
            if row.rule["role"] != "filter" or not needed[name]:
                needed[name].add(index if self._clock is row.clock else row.clock.index(stamp))
            for i in sorted(needed[name], reverse=True):
                record = row.explain(i, self._results)
                if name in records:
                    if "other_observations" not in records[name]:
                        # The base screen observation may be reused on a later
                        # order. Other observations belong to this order only.
                        records[name] = dict(records[name], other_observations=[])
                    records[name]["other_observations"].append(record)
                else:
                    records[name] = record
                if i < 0:
                    continue
                for dep in row.rule["depends_on"]:
                    parent = self._results[dep].clock
                    source = i if parent is row.clock else parent.index(row.clock.closes[i])
                    needed[dep].add(source)
        return json.dumps({name: records[name] for name in self._results if name in records},
                          allow_nan=False, separators=(",", ":"))

    def _prior_daily(self, index):
        return _indices(self._screen.clock.closes, self._clock.closes[index], True, False)

    def screen_exit_close(self, index):
        if self._screen is None:
            return None
        i = self._prior_daily(index)
        return datetime.fromtimestamp(int(self._screen.clock.closes[i]), UTC) if i >= 0 else None

    def explain_screen_exit(self, index):
        """Only prior daily data is available at the open."""
        i = self._prior_daily(index)
        return json.dumps({name: row.explain(i, self._results) for name, row in self._results.items()
                           if row.clock.timeframe == "1d"}, allow_nan=False, separators=(",", ":"))


def _prerequisites(rule, previous, clock):
    # Missing inputs must not count as a failed daily screen. A known false
    # dominates an AND and a known true dominates an OR.
    require_all = rule["match"] == "all"
    passed = np.full(len(clock.closes), require_all or not rule["depends_on"])
    known = np.ones(len(clock.closes), bool)
    for name in rule["depends_on"]:
        parent = previous[name]
        available = parent.clock.align(parent.known, clock, False)
        result = parent.clock.align(parent.passed, clock, False)
        if require_all:
            known = (known & available) | (known & ~passed) | (available & ~result)
            passed &= result
        else:
            passed |= result
            known = (known & available) | passed
    return passed, known


def _expression(condition, inputs, clock):
    """Shift on each source's native clock *before* projecting to decision times.

    All referenced histories must be complete, just like a callback declaring
    those inputs. In particular NOT cannot turn a missing observation into a buy.
    """
    available = np.ones(len(clock.closes), dtype=bool)
    values = {}
    for alias, count in condition["history"].items():
        series = inputs[alias]
        valid = np.isfinite(series.values)
        if count == 2:
            valid[1:] &= valid[:-1]
            valid[0] = False
        elif count > 2:
            missing = np.concatenate(([0], np.cumsum(~valid)))
            valid[count - 1:] = missing[count:] == missing[:-count]
            valid[:count - 1] = False
        available &= series.clock.align(valid, clock, False)

    def read(alias, offset):
        if not isinstance(alias, str):
            return alias
        key = alias, offset
        if key not in values:
            series = inputs[alias]
            points = series.values
            if offset:
                shifted = np.full_like(points, np.nan)
                shifted[offset:] = points[:-offset]
                points = shifted
            values[key] = series.clock.align(points, clock, np.nan)
        return values[key]

    return evaluate_expression(condition["tree"], read), available


def evaluate_expression(tree, read):
    """Compare native observations in time order or across one screened universe."""
    def evaluate(node):
        op = node["op"]
        if op == "not":
            return ~evaluate(node["operand"])
        if op == "and":
            return evaluate(node["left"]) & evaluate(node["right"])
        if op == "or":
            return evaluate(node["left"]) | evaluate(node["right"])
        a, b = node["factor"], node["value"]
        i, j = node["offset"], node.get("value_offset", 0)
        result = _COMPARE[op](read(a, i), read(b, j))
        if op == "cross_above":
            result &= read(a, i + 1) <= read(b, j + 1)
        if op == "cross_below":
            result &= read(a, i + 1) >= read(b, j + 1)
        return result

    return evaluate(tree)


def _eligible_for_rank(row, execution, symbol):
    """Exclude symbols without joint warm-up before computing any percentiles."""
    start = execution.effective_starts.get(symbol)
    if start is None:
        return
    epoch = int(start.timestamp())
    initial = start.isoformat() == execution.manifest.get("first_execution_open")
    if row.clock.timeframe == "1d":
        local = start.astimezone(_NEW_YORK)
        # Daily execution clocks label the session at UTC midnight.
        ready_for_screen = initial or epoch % _DAY == 0 or (local.hour, local.minute) <= (9, 30)
        first = np.searchsorted(row.clock.closes, epoch - epoch % _DAY) - int(ready_for_screen)
    else:
        first = np.searchsorted(row.clock.closes, epoch - epoch % _DAY if initial else epoch)
        if row.clock.at_close:
            # A portfolio starting at the session open can rebalance on the
            # preceding session's final close, including its intraday ranks.
            bars = execution.bars[symbol]
            i = bisect_left(bars, start, key=operator.attrgetter("open"))
            if i and bars[i - 1].close.date() < start.date():
                cutoff = int(bars[i - 1].close.timestamp())
                first = min(first, np.searchsorted(row.clock.closes, cutoff))
    row.passed[:max(0, first)] = False
    row.known[:max(0, first)] = False


def _freeze_membership(rows, execution):
    """Match file callbacks, including when every ticker finishes warm-up late.

    The first active open admits the initial cohort. A later entrant can
    participate only in screens whose next execution open is at or after its
    effective start, i.e. screens closed strictly after the preceding open.
    """
    starts = execution.effective_starts
    if not starts:
        return
    first = min(starts.values())
    grid = max(execution.bars.values(), key=len)
    cutoffs = {}
    for symbol, row in rows.items():
        start = starts.get(symbol)
        if start is None or start <= first:
            continue
        if start not in cutoffs:
            index = bisect_left(grid, start, key=operator.attrgetter("open"))
            cutoffs[start] = int(grid[index - 1].open.timestamp())
        before = np.searchsorted(row.clock.closes, cutoffs[start], side="right")
        row.known[:before] = False
        row.passed[:before] = False


def _rank(rows, condition):
    """Rank complete candidates in bounded blocks, preserving symbol order for ties."""
    distinct = {id(r.clock): r.clock.closes for r in rows.values()}
    timestamps = max(distinct.values(), key=len)
    for other in distinct.values():
        if not np.array_equal(other, timestamps[-len(other):]):
            timestamps = np.union1d(timestamps, other)
    for row in rows.values():
        row.ranks = np.zeros(len(row.passed), dtype=np.int32)
        row.scores = np.full(len(row.passed), np.nan)

    weights = condition["weights"]
    names = [item["factor"] for item in weights]
    score = weighted_score_expr((f"x{i}", item["weight"], item["direction"]) for i, item in enumerate(weights))
    width = max(1, 500_000 // len(rows))
    for offset in range(0, len(timestamps), width):
        block = timestamps[offset:offset + width]
        columns = {"timestamp": [], **{f"x{i}": [] for i in range(len(names))}}
        locations = []
        for symbol in sorted(rows):
            row = rows[symbol]
            times = row.clock.closes
            first = np.searchsorted(times, block[0])
            last = np.searchsorted(times, block[-1], side="right")
            selected = np.flatnonzero(row.passed[first:last]) + first
            if not len(selected):
                continue
            stamps = times[selected]
            columns["timestamp"].append(stamps)
            for i, alias in enumerate(names):
                source = row.inputs[alias]
                indices = selected if source.clock is row.clock else source.clock.index(stamps)
                columns[f"x{i}"].append(source.values[indices])
            locations.append((row, selected))
        if not locations:
            continue
        data = pl.DataFrame({name: np.concatenate(parts) for name, parts in columns.items()})
        ranked = data.select("timestamp", score.alias("score")).select(
            "score", pl.col("score").rank("ordinal", descending=True).over("timestamp").alias("rank"),
            pl.len().over("timestamp").alias("count"))
        scores, ranks = ranked["score"].to_numpy(), ranked["rank"].to_numpy()
        limit = condition["value"]
        if condition["op"] == "percentile":
            # Keep exactly seven out of a hundred for 0.07, even though its
            # binary product with 100 is slightly larger than seven.
            fraction = Fraction(str(limit))
            counts = ranked["count"].to_numpy()
            limits = np.array([math.ceil(n * fraction) for n in range(len(rows) + 1)])
            limit = limits[counts]
        passing = ranks <= limit
        start = 0
        for row, indices in locations:
            end = start + len(indices)
            row.ranks[indices] = ranks[start:end]
            row.scores[indices] = scores[start:end]
            row.passed[indices] = passing[start:end]
            start = end


class FactorCalculator:
    """Shared native-bar calculations, independent of order and account clocks."""

    def __init__(self, strategy, *, window_work=None):
        self.strategy = strategy
        self.window_work = window_work
        self.keys = {f["id"]: (f["timeframe"], f["name"], f["version"], f["lookback"],
                               json.dumps(f["config"], sort_keys=True)) for f in strategy.factors}
        self.dependencies = {f["id"]: f["depends_on"] for f in strategy.factors if f.get("depends_on")}
        # A gappy ticker can have thousands of short stretches. Resolve
        # immutable built-ins once. Custom factories and registry overrides
        # still receive a fresh calculation for each independent stretch.
        registry = strategy.factor_registry
        self._builtins = ({alias: registry._builtin(spec) for alias, spec in strategy.factor_specs.items()}
                          if type(registry) is FactorRegistry else {})
        self._resolved = self._builtins.copy()

    @cached_property
    def execution(self):
        """Resolve once per graph, never probe callbacks or share user factory state."""
        registry = self.strategy.factor_registry
        result = {}
        for alias, spec in self.strategy.factor_specs.items():
            builtin = self._builtins.get(alias)
            calc = builtin or registry.load(spec)
            info = FactorExecution.describe(calc, self.dependencies.get(alias, ()),
                                            builtin=builtin is not None, spec=spec)
            if type(registry) is FactorRegistry and info.kind == "window" and not spec.config:
                # The default registry's strict wrapper has no per-ticker state.
                self._resolved[alias] = calc
            result[alias] = info
        return result

    def _calculate(self, frame, alias, inputs, required, start=0):
        spec = self.strategy.factor_specs[alias]
        calculation = self._resolved.get(alias) or self.strategy.factor_registry.load(spec)
        series = ({name: pl.Series(name, values[start:start + frame.height]) for name, values in inputs.items()}
                  if inputs else None)
        window = self.window_work is not None and type(calculation) is _WindowFactor
        if window:
            values = calculation.window_values(frame, series, self.window_work)
        elif inputs:
            values = calculation.calculate(frame.clone(), inputs=series)
        else:
            values = calculation.calculate(frame.clone())
        if window and isinstance(values, list):
            # Scalar callbacks already yielded one checked float or None per
            # row. Skip constructing a Series just to convert it to NumPy.
            values = np.asarray(values, dtype=np.float64)
        else:
            if (not isinstance(values, pl.Series) or len(values) != frame.height
                    or not (values.dtype.is_numeric() or values.dtype == pl.Null)):
                raise ValueError(f"{alias} must return one numeric value per input bar.")
            values = values.cast(pl.Float64).to_numpy()
        warmup = required - 1
        if warmup and np.isfinite(values[:warmup]).any():
            values = values.copy()
            values[:warmup] = np.nan
        return values

    def values(self, frame, alias, available, inputs):
        """Apply warm-up and gap policy to one alpha and its ready dependencies."""
        required = self.strategy.observations[alias]
        builtin = self._builtins.get(alias)
        if builtin is not None and builtin.spec.name in _PRICE_COLUMNS and not inputs:
            # A direct field has no rolling state. Keep valid observations,
            # including approved fills, and mask all valuation-only bars.
            values = frame[builtin.spec.name].cast(pl.Float64).to_numpy()
            return values if available is None or available.all() else np.where(available, values, np.nan)
        if inputs:
            # Input histories are already warm wherever all inputs are finite.
            required = self.strategy.factor_specs[alias].lookback
            available = np.ones(frame.height, dtype=bool) if available is None else available.copy()
            for values in inputs.values():
                available &= np.isfinite(values)
            if frame.height < required:
                return np.full(frame.height, np.nan)
        if available is None or available.all():
            return self._calculate(frame, alias, inputs, required)
        # Restart stateful indicators at every break. A placeholder
        # for marking a holding must never enter a calculation.
        edges = np.flatnonzero(np.diff(available, prepend=False, append=False))
        stretches = edges.reshape(-1, 2)
        if (builtin is not None and builtin.spec.name == "sma" and not inputs
                and required > 1 and len(stretches) > 1):
            from ..analysis.indicators.api import _sma_stretches
            return _sma_stretches(frame, required, stretches)
        values = np.full(frame.height, np.nan)
        for start, end in stretches:
            if end - start >= required:
                part = frame.slice(int(start), int(end - start))
                values[start:end] = self._calculate(part, alias, inputs, required, start)
        return values


class FactorStore(FactorCalculator):
    """Lazy per-symbol factor values and shared native clocks for both rule APIs."""

    def __init__(self, strategy, snapshots, *, alpha_cache=None):
        if set(strategy.lookbacks) - snapshots.keys():
            raise ValueError("Missing a required timeframe for unified calculations.")
        super().__init__(strategy)
        self.snapshots = snapshots
        self.execution = snapshots[strategy.execution_timeframe]
        self.symbols = sorted(self.execution.frames)
        if not self.symbols:
            raise ValueError("At least one ticker is required.")
        self.clocks, shared = {}, {}
        for tf in strategy.lookbacks:
            feed = snapshots[tf]
            close_times = CloseTimes(feed.bars.get(s) or () for s in self.symbols)
            for symbol in self.symbols:
                bars = feed.bars.get(symbol)
                if not bars or symbol not in feed.frames or feed.frames[symbol].height != len(bars):
                    raise ValueError(f"{symbol}: missing or misaligned {tf} history.")
                key = tf, id(bars)
                if key not in shared:
                    closes, offset = close_times(bars)
                    at_close = strategy.mode == "portfolio" or strategy.execution_timeframe == "1d"
                    shared[key] = _Clock(tf, closes, at_close, offset=offset)
                else:
                    shared[key].shared = True
                self.clocks[symbol, tf] = shared[key]
        self.cache = {s: {} for s in self.symbols}
        self.alpha_cache = alpha_cache
        self.readiness = execution_readiness(snapshots, strategy.lookbacks, strategy.execution_timeframe,
                                              portfolio=strategy.mode == "portfolio")
        self._rule_masks = {}
        if self.readiness:
            # Exit-only rules must still work when an unrelated entry input
            # goes missing. Find filters that screen the entry universe.
            self._entry_rules = entry_rules(strategy)

    def rule_readiness(self, symbol, rule):
        """Return point-in-time eligibility on the rule's own completed clock."""
        if not self.readiness:
            return None
        tf = rule["timeframe"]
        screening = rule["name"] in self._entry_rules
        if screening and tf == self.strategy.execution_timeframe:
            return self.readiness.get(symbol)
        key = symbol, rule["name"]
        if key not in self._rule_masks:
            # A daily ranking freezes at its own close. Intraday gaps cannot
            # change its membership, even if they delay an individual entry.
            cond = rule["condition"]
            steps = 2 if cond["op"] in ("cross_above", "cross_below") else 1
            needs = {tf: self.strategy.lookbacks[tf] if screening else steps}
            for alias in self.strategy.rule_inputs[rule["name"]]:
                source = self.keys[alias][0]
                count = cond.get("history", {}).get(alias, steps)
                n = self.strategy.observations[alias] + count - 1
                needs[source] = max(needs.get(source, 0), n)
            mask = None
            for source, n in needs.items():
                ready = ready_mask(self.snapshots[source], symbol, n)
                if ready is not None:
                    aligned = self.clocks[symbol, source].align(ready, self.clocks[symbol, tf], False)
                    mask = aligned if mask is None else mask & aligned
            self._rule_masks[key] = mask
        return self._rule_masks[key]

    def unavailable_portfolio_row(self, symbol, index):
        ready = self.readiness.get(symbol)
        if ready is not None and not ready[index]:
            # Null selection freezes an existing holding. False would sell it.
            return {**dict.fromkeys(self.keys), "__closed_at": {}, "__selected": None}
        return None

    def factor(self, symbol, alias):
        key = self.keys[alias]
        cache = self.cache[symbol]
        if key not in cache:
            feed = self.snapshots[key[0]]
            frame = feed.frames[symbol]
            available = getattr(feed, "availability", {}).get(symbol)
            # Resolve upstream series before taking any shared cache lock. Two
            # different alphas can use the same non-reentrant lock.
            inputs = {name: self.factor(symbol, name).values for name in self.dependencies.get(alias, ())}
            with measure("alphas"):
                if self.alpha_cache is None:
                    values = self.values(frame, alias, available, inputs)
                else:
                    values = self.alpha_cache.values(
                        symbol, alias, frame.height, lambda: self.values(frame, alias, available, inputs))
            observed = getattr(feed, "observed", {}).get(symbol)
            cache[key] = _Series(self.clocks[symbol, key[0]], values, observed)
        return cache[key]


class _Graph(FactorStore):
    def __init__(self, strategy, snapshots, progress, *, alpha_cache=None):
        super().__init__(strategy, snapshots, alpha_cache=alpha_cache)
        self.results = {s: {} for s in self.symbols}
        total = len(self.symbols) * (len(strategy.rules) + int(strategy.mode == "portfolio"))
        completed = 0
        shared = getattr(alpha_cache, "signals", None)

        def advance(symbol):
            nonlocal completed
            report_progress(progress, "preparation", completed=completed, total=total,
                            strategy=strategy.name, symbol=symbol, unit="calculations")
            completed += 1

        for rule in strategy.ordered_rules:
            name = rule["name"]
            if shared is None or name not in shared.blocks:
                rows = self._rule_rows(rule, advance)
            else:
                def restore(symbol, has_inputs):
                    advance(symbol)
                    inputs = ({key: self.factor(symbol, key) for key in strategy.rule_inputs[name]}
                              if has_inputs else {})
                    return _Result(rule, self.clocks[symbol, rule["timeframe"]], inputs, None, None)

                rows = shared.evaluate(name, self.symbols, lambda: self._rule_rows(rule, advance), restore)
            for symbol, row in rows.items():
                row.passed, row.known = _mask(row.passed), _mask(row.known)
                self.results[symbol][name] = row
        if strategy.mode == "portfolio":
            for symbol in self.symbols:
                advance(symbol)
                for alias in self.keys:
                    self.factor(symbol, alias)
        report_progress(progress, "preparation", completed=completed, total=total,
                        strategy=strategy.name, unit="calculations")
        for clock in self.clocks.values():
            clock.projections.clear()

    def _rule_rows(self, rule, advance):
        rows = {}
        for symbol in self.symbols:
            advance(symbol)
            rows[symbol] = self.evaluate(symbol, rule)
        ranked = rule["condition"]["op"] in {"top_n", "percentile"}
        if rule["role"] == "filter" and getattr(self.strategy, "freeze_membership", False):
            _freeze_membership(rows, self.execution)
        elif ranked:
            for symbol, row in rows.items():
                _eligible_for_rank(row, self.execution, symbol)
        if ranked:
            _rank(rows, rule["condition"])
        return rows

    def evaluate(self, symbol, rule):
        clock = self.clocks[symbol, rule["timeframe"]]
        passed, known = _prerequisites(rule, self.results[symbol], clock)
        ready = self.rule_readiness(symbol, rule)
        if ready is not None:
            passed &= ready
            known &= ready
        cond = rule["condition"]
        op = cond["op"]
        inputs = {}
        if op != "always" and passed.any():
            # A symbol which never passes its gate needs no downstream factor.
            inputs = {key: self.factor(symbol, key) for key in self.strategy.rule_inputs[rule["name"]]}
            if op == "expression":
                result, valid = _expression(cond, inputs, clock)
                known &= ~passed | valid
                passed &= known & result
                return _Result(rule, clock, inputs, known, passed)
            values = {key: source.clock.align(source.values, clock, np.nan) for key, source in inputs.items()}
            for series in values.values():
                known[passed & ~np.isfinite(series)] = False
            passed &= known
            if op in _COMPARE:
                left = values[cond["factor"]]
                right = cond["value"]
                if isinstance(right, str):
                    right = values[right]
                result = _COMPARE[op](left, right)
                if op in {"cross_above", "cross_below"}:
                    current = left - right
                    valid = np.isfinite(current[:-1])
                    known[1:] &= valid | ~passed[1:]
                    known[0] = known[0] and not passed[0]
                    before = current[:-1] <= 0 if op == "cross_above" else current[:-1] >= 0
                    result[1:] &= valid & before
                    result[0] = False
                passed &= result
        return _Result(rule, clock, inputs, known, passed)

    def signals(self, symbol):
        clock = self.clocks[symbol, self.strategy.execution_timeframe]
        inactive = np.broadcast_to(False, len(clock.closes))
        actions = {}
        rows = self.results[symbol]
        for result in rows.values():
            role = result.rule["role"]
            if role != "filter":
                actions[role] = actions[role] | result.passed if role in actions else result.passed
        screen = rows.get(self.strategy.exit_on_screen_failure)
        screen_exit = inactive
        if screen is not None:
            previous = _indices(screen.clock.closes, clock.closes, True, False)
            available = previous >= self.strategy.lookbacks["1d"] - 1
            screen_exit = available & screen.known[previous] & ~screen.passed[previous]
        return PreparedSignals(actions.get("entry", inactive), actions.get("short_entry", inactive),
                               actions.get("exit", inactive), actions.get("short_exit", inactive),
                               screen_exit, clock, rows, screen)

    def portfolio(self, symbol, index):
        """Materialize point-in-time values only on actual rebalance decisions."""
        unavailable = self.unavailable_portfolio_row(symbol, index)
        if unavailable is not None:
            return unavailable
        clock = self.clocks[symbol, self.strategy.execution_timeframe]
        stamp = clock.closes[index]
        values, closes = {}, {}
        for alias in self.keys:
            values[alias], closes[alias] = self.factor(symbol, alias).point(stamp)
        selection = self.results[symbol].get(self.strategy.selection)
        selected = True
        if selection is not None:
            i = selection.clock.index(stamp)
            selected = bool(selection.passed[i]) if i >= 0 and selection.known[i] else None
        return {**values, "__closed_at": closes, "__selected": selected}


def prepare_signals(strategy, snapshots, *, progress=None, alpha_cache=None):
    if strategy.mode != "signals":
        raise ValueError("Signal preparation requires signals mode.")
    if hasattr(strategy, "functions"):
        from ..files.runtime import LiveSignals
        factors = signals = LiveSignals(strategy, snapshots, alpha_cache=alpha_cache)
    else:
        factors = None

        def build():
            nonlocal factors
            factors = _Graph(strategy, snapshots, progress, alpha_cache=alpha_cache)
            return {symbol: factors.signals(symbol) for symbol in factors.symbols}

        shared = getattr(alpha_cache, "signals", None)
        signals = shared.prepare(strategy, build) if shared is not None else build()

    from ..files.library import entry_policy_for

    if entry_policy_for(strategy) is None:
        return signals
    from ..portfolio.entries import EntryManager, ManagedSignals

    # A cached graph can serve different policies. Bind a private, lazy reader
    # to this account's alpha definitions when the graph build was skipped.
    if factors is None:
        factors = FactorStore(strategy, snapshots, alpha_cache=alpha_cache)
    return ManagedSignals(signals, EntryManager(factors))


def prepare_portfolio(strategy, snapshots, *, progress=None, alpha_cache=None):
    if strategy.mode != "portfolio":
        raise ValueError("Portfolio preparation requires portfolio mode.")
    if hasattr(strategy, "functions"):
        from ..files.runtime import Evaluator
        return Evaluator(strategy, snapshots, alpha_cache=alpha_cache).portfolio
    return _Graph(strategy, snapshots, progress, alpha_cache=alpha_cache).portfolio
