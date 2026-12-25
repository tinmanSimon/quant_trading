"""Evaluate trusted callbacks against completed observations on the shared account clock."""

from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import UTC, datetime
import json
import math
from types import MappingProxyType

import numpy as np

from ..strategies.rules import FactorStore, _Clock, _stamp, evaluate_expression
from .context import Position, TradeContext, screen_context


@dataclass(frozen=True, slots=True)
class Screen:
    rule: dict
    stamp: int | None
    passed: frozenset
    unknown: frozenset
    parents: tuple

    def includes(self, ticker):
        if self.stamp is None or ticker in self.unknown:
            return None
        return ticker in self.passed


def _invoke(fn, ctx, rule):
    try:
        return fn(ctx)
    except Exception as exc:
        ticker = getattr(ctx, "ticker", "universe")
        raise ValueError(f"{rule['name']} · {ticker} at {ctx.timestamp.isoformat()}: {exc}") from exc


def select_tickers(function, rule, timestamp, data):
    """Apply the same immutable universe and output checks to both filter APIs."""
    name = rule["name"]
    selected = frozenset()
    if data:
        ctx = screen_context(timestamp, data, rule["condition"]["alphas"])
        output = _invoke(function, ctx, rule)
        try:
            if isinstance(output, (str, bytes, dict)):
                raise TypeError
            items = tuple(output)
            if not all(isinstance(s, str) for s in items):
                raise TypeError
            selected = frozenset(items)
        except TypeError as exc:
            raise ValueError(f"{name}: return a collection of eligible ticker strings.") from exc
        if len(items) != len(selected):
            raise ValueError(f"{name}: duplicate tickers in filter result.")
        if missing := selected - data.keys():
            raise ValueError(f"{name}: filter returned ineligible tickers {sorted(missing)}.")
    return selected


def _observation(timeframe, closed_at, values):
    observation = dict(timeframe=timeframe, closed_at=closed_at, value=values[-1])
    if len(values) > 1:
        observation["history"] = list(values)
    return observation


def _points(array, end, count):
    if end < count:
        return None
    values = (array[end - 1],) if count == 1 else tuple(array[end - count:end])
    return values if all(map(math.isfinite, values)) else None


@dataclass(slots=True)
class _History:
    """One ticker's immutable inputs on a common native clock."""

    clock: _Clock
    inputs: tuple[tuple[str, int, memoryview], ...]
    index: int
    values: MappingProxyType

    def at(self, index):
        # A 15m callback may read the same completed hourly bar four times.
        # Reuse only its observations, never a callback's decision or account.
        if index != self.index:
            result = {}
            for alias, count, array in self.inputs:
                values = _points(array, index + 1, count)
                if values is None:
                    return None
                result[alias] = values
            self.values = MappingProxyType(result)
            self.index = index
        return self.values


class Evaluator(FactorStore):
    """Reuse the engine's per-ticker lazy series. Keep screens only for the latest decisions."""

    def __init__(self, strategy, feeds, *, alpha_cache=None):
        super().__init__(strategy, feeds, alpha_cache=alpha_cache)
        self.rules = {r["name"]: r for r in strategy.ordered_rules}
        self.screens = {}
        self.histories = {}
        # Bound retained Python floats per ticker. Mixed-clock and long
        # histories keep using independent native lookups.
        self.cacheable = set()
        self.lengths = {}
        for name, rule in self.rules.items():
            lengths = rule["condition"].get("history")
            if lengths is None:  # A structured rank or a conjunction of other filters.
                lengths = dict.fromkeys(strategy.rule_inputs[name], 1)
            self.lengths[name] = lengths
            if sum(lengths.values()) <= 64 and len({self.keys[a][0] for a in lengths}) == 1:
                self.cacheable.add(name)
        self.indices = {}
        self.axes = {}
        for tf in strategy.lookbacks:
            longest = max(self.symbols, key=lambda s: len(feeds[tf].bars[s]))
            self.axes[tf] = self.clocks[longest, tf]
        self.tf = strategy.execution_timeframe
        bars = max(self.execution.bars.values(), key=len)
        self.opens = tuple(int(bar.open.timestamp()) for bar in bars)
        # Admission is time-dependent (a newly listed stock may lack warm-up).
        # Never include a later entrant in an earlier cross-sectional ranking.
        self.starts = {s: int(t.timestamp()) for s, t in self.execution.effective_starts.items()}
        self.pending = sorted(((t, s) for s, t in self.starts.items()), reverse=True)
        self.active = set()
        self.latest_open = None

    def _activate(self, cutoff):
        while self.pending and self.pending[-1][0] <= cutoff:
            self.active.add(self.pending.pop()[1])
        self.latest_open = cutoff

    def _index(self, clock, stamp, *, include_daily):
        # A daily filter reads its own completed close. Intraday consumers
        # freeze the daily screen throughout the session, even on its last bar.
        offset = clock.offset
        if offset:
            clock = self.axes[clock.timeframe]
        key = id(clock), include_daily
        cached = self.indices.get(key)
        if cached is not None and cached[0] == stamp:
            i = cached[1]
        else:
            if include_daily and clock.timeframe == "1d":
                i = clock.closes.searchsorted(stamp, side="right") - 1
            else:
                i = clock.index(stamp)
            i = int(i)
            self.indices[key] = (stamp, i)
        return max(-1, i - offset) if offset else i

    def _read(self, symbol, rule, stamp, *, audit=False):
        tf = rule["timeframe"]
        rule_clock = self.clocks[symbol, tf]
        current = None
        if self.readiness:
            ready = self.rule_readiness(symbol, rule)
            if ready is not None:
                current = self._index(rule_clock, stamp, include_daily=tf == "1d")
                if current < 0 or not ready[current]:
                    return None
        name = rule["name"]
        history = self.histories.get((symbol, name))
        if history is not None:
            clock = history.clock
            i = (current if clock is rule_clock and current is not None else
                 self._index(clock, stamp, include_daily=tf == "1d"))
            values = history.at(i)
            if not audit or values is None:
                return values
            closed = _stamp(clock.closes[i])
            return {alias: _observation(clock.timeframe, closed, points) for alias, points in values.items()}

        # Bind only after a successful read. A gap or a missing prerequisite
        # must still short-circuit before the next custom factor is requested.
        result = {}
        inputs = [] if name in self.cacheable and not audit else None
        for alias, count in self.lengths[name].items():
            try:
                series = self.factor(symbol, alias)
            except Exception as exc:
                raise ValueError(f"{symbol} · {alias}: {exc}") from exc
            clock = series.clock
            i = self._index(clock, stamp, include_daily=tf == "1d")
            # All factor series are Float64. A view returns native Python
            # floats directly, without allocating a NumPy slice and a list.
            array = memoryview(series.values)
            values = _points(array, i + 1, count)
            if values is None:
                return None
            if audit:
                result[alias] = _observation(clock.timeframe, _stamp(clock.closes[i]), values)
            else:
                result[alias] = values
                if inputs is not None:
                    inputs.append((alias, count, array))
        if audit:
            return result
        values = MappingProxyType(result)
        if inputs:
            self.histories[symbol, name] = _History(clock, tuple(inputs), i, values)
        return values

    def _parents(self, rule, stamp):
        return tuple(self._screen(dep, stamp, rule["timeframe"]) for dep in rule["depends_on"])

    @staticmethod
    def _eligible(rule, parents, universe):
        if not parents:
            return universe
        if rule["match"] == "all":
            return min((p.passed for p in parents), key=len).intersection(
                *(p.passed for p in parents), universe)
        if mandatory := rule["condition"].get("mandatory"):
            # Shared filters must pass even when any one local filter suffices.
            matches = frozenset().union(*(p.passed for p in parents if p.rule["name"] not in mandatory))
            return matches.intersection(*(p.passed for p in parents if p.rule["name"] in mandatory), universe)
        return frozenset().union(*(p.passed for p in parents)).intersection(universe)

    def _screen(self, name, decision, consumer):
        rule = self.rules[name]
        tf = rule["timeframe"]
        clock = self.axes[tf]
        i = self._index(clock, decision, include_daily=consumer == "1d")
        if i < 0:
            return Screen(rule, None, frozenset(), frozenset(self.active), ())
        stamp = int(clock.closes[i])
        previous = self.screens.get(name)
        if previous is not None and previous.stamp == stamp:
            return previous
        parents = self._parents(rule, stamp)
        # The first eligible open after this screen, even for a mid-session
        # test start. A ticker that starts later cannot displace an early leader.
        next_index = bisect_left(self.opens, stamp)
        cutoff = self.opens[next_index] if next_index < len(self.opens) else stamp
        cutoff = max(cutoff, self.first_open)
        eligible = self._eligible(rule, parents, self.active)
        unknown = set()
        if parents:
            for parent in parents:
                unknown.update(parent.unknown)
            if rule["match"] == "all":
                unknown = {s for s in unknown if all(p.includes(s) is not False for p in parents)}
            else:
                unknown.difference_update(eligible)
        data = {}
        for symbol in sorted(eligible):
            values = self._read(symbol, rule, stamp) if self.starts[symbol] <= cutoff else None
            if values is None:
                unknown.add(symbol)
            else:
                data[symbol] = values
        if rule["condition"]["op"] == "always":
            selected = frozenset(data)
        elif rule["condition"]["op"] == "python":
            selected = select_tickers(self.strategy.functions[name], rule, datetime.fromtimestamp(stamp, UTC), data)
        else:
            # A structured filter in a Python graph sees exactly the same
            # eligible cohort, completed observations and tie order.
            from ..screening.engine import _select
            passed, _, _ = _select(self.strategy, rule, datetime.fromtimestamp(stamp, UTC), data)
            selected = frozenset(passed)
        screen = Screen(rule, stamp, selected, frozenset(unknown), parents)
        self.screens[name] = screen
        return screen

    def begin(self, cutoff):
        if self.latest_open is None:
            self.first_open = cutoff
        if self.latest_open != cutoff:
            self._activate(cutoff)

    def portfolio(self, symbol, index):
        stamp = int(self.clocks[symbol, self.tf].closes[index])
        axis = self.axes[self.tf]
        i = self._index(axis, stamp, include_daily=True) + 1
        self.begin(self.opens[i] if i < len(self.opens) else stamp)
        unavailable = self.unavailable_portfolio_row(symbol, index)
        if unavailable is not None:
            return unavailable
        selection = self.strategy.selection
        passed = True if selection is None else self._screen(selection, stamp, self.tf).includes(symbol)
        values, closes = {}, {}
        for alias in self.keys:
            series = self.factor(symbol, alias)
            j = self._index(series.clock, stamp, include_daily=True)
            values[alias], closes[alias] = series.point(stamp, j)
        return {**values, "__closed_at": closes, "__selected": passed}

    def evidence(self, symbol, rule, stamp, passed):
        values = self._read(symbol, rule, stamp, audit=True) if stamp is not None else None
        condition = rule["condition"]
        return dict(role=rule["role"], calculation=condition.get("tree", condition)["op"], timeframe=rule["timeframe"],
                    closed_at=_stamp(stamp) if stamp is not None else None,
                    available=passed is not None, passed=bool(passed), factors=values or {})


@dataclass(slots=True)
class Decision:
    runtime: Evaluator
    symbol: str
    buy: bool = False
    short: bool = False
    exit_reason: str | None = None
    screen_close: datetime | None = None
    traces: list = field(default_factory=list)

    def explain(self):
        evidence = {}

        def add(screen):
            name = screen.rule["name"]
            if name in evidence:
                return
            for parent in screen.parents:
                add(parent)
            evidence[name] = self.runtime.evidence(
                self.symbol, screen.rule, screen.stamp, screen.includes(self.symbol))

        for rule, stamp, passed, parents in self.traces:
            for parent in parents:
                add(parent)
            if rule is not None:
                evidence[rule["name"]] = self.runtime.evidence(self.symbol, rule, stamp, passed)
        return json.dumps(evidence, allow_nan=False, separators=(",", ":"))


class LiveSignals(Evaluator):
    """Run ticker callbacks before the next open, with one pre-order account snapshot."""

    def __init__(self, strategy, feeds, *, alpha_cache=None):
        super().__init__(strategy, feeds, alpha_cache=alpha_cache)
        self.actions = [r for r in self.rules.values() if r["role"] != "filter"]
        self.sessions = {day: i for i, day in enumerate(sorted(
            {datetime.fromtimestamp(t, UTC).date() for t in self.opens}))}

    def _positions(self, positions, prices, stamp):
        views = {}
        for ticker, held in positions.items():
            entry = held["entry_timestamp"]
            price = float(held["entry_price_exact"])
            side = held["direction"]
            change = (float(prices[ticker]) / price - 1) * (-1 if side == "short" else 1)
            views[ticker] = Position(ticker, side, float(held["quantity"]), price, entry,
                                     self.sessions[stamp.date()] - self.sessions[entry.date()] + 1, change,
                                     stop_price=held.get("stop_price"))
        return MappingProxyType(views)

    def decide(self, closed, opened, positions, prices, cash, equity):
        self.begin(int(opened.timestamp()))
        stamp = int(closed.timestamp())
        account = self._positions(positions, prices, closed)
        available_cash = float(cash)
        decisions = {s: Decision(self, s) for s in positions}
        for rule in self.actions:
            role = rule["role"]
            entering = role in ("entry", "short_entry")
            if entering and self.tf != "1d" and closed != opened:
                continue
            if not entering and not account:
                continue
            parents = self._parents(rule, stamp)
            eligible = self._eligible(rule, parents, self.active if entering else account.keys())
            for s in sorted(eligible):
                if entering:
                    if s in account:
                        continue
                elif (account[s].direction == "short") != (role == "short_exit"):
                    continue
                history = self._read(s, rule, stamp)
                if history is None:
                    continue
                if rule["condition"]["op"] == "expression":
                    # Preserve NumPy boolean semantics for negation on scalar operands.
                    def read(alias, offset):
                        return np.float64(history[alias][-1 - offset]) if isinstance(alias, str) else alias

                    passed = evaluate_expression(rule["condition"]["tree"], read)
                else:
                    ctx = TradeContext(s, closed, account, available_cash, equity, history)
                    passed = _invoke(self.strategy.functions[rule["name"]], ctx, rule)
                if not isinstance(passed, (bool, np.bool_)):
                    raise ValueError(f"{rule['name']} · {s}: a trade rule must return True or False.")
                if not passed and s not in decisions:
                    continue
                if s not in decisions:
                    decisions[s] = Decision(self, s)
                decision = decisions[s]
                decision.traces.append((rule, stamp, bool(passed), parents))
                if passed:
                    if role == "entry":
                        decision.buy = True
                    elif role == "short_entry":
                        decision.short = True
                    else:
                        decision.exit_reason = "signal"
        # A session-open exit uses yesterday's *final* screen. Resolve it
        # after signals on the prior bar, which may use an older frozen screen.
        # Retry an unfilled exit throughout the session, always pinning the
        # original close, and never force out a new same-session position.
        screen_id = self.strategy.exit_on_screen_failure
        if screen_id and positions:
            for s, held in account.items():
                if held.entry_timestamp.date() == opened.date():
                    continue
                screen = self._screen(screen_id, int(opened.timestamp()), self.tf)
                if screen.includes(s) is False:
                    decisions[s].exit_reason = "screen_failure"
                    decisions[s].screen_close = datetime.fromtimestamp(screen.stamp, UTC)
                    decisions[s].traces = [(None, None, None, (screen,))]
        return decisions
