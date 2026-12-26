"""Account-local selection of signal entries, before any next-open execution."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
import math
from numbers import Real
from types import MappingProxyType

import numpy as np

from ..files.context import Position, position_views, session_indices


_EMPTY = MappingProxyType({})


def _score(value):
    if isinstance(value, bool) or not isinstance(value, (Real, Decimal)) or not math.isfinite(float(value)):
        raise ValueError("Entry scores must be finite numbers.")
    return float(value)


def _reason(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 1024:
        raise ValueError("Entry reasons must be nonempty strings of at most 1024 characters.")
    return value


def _limit(name, value):
    if value is not None and (type(value) is not int or not 1 <= value < 2**63):
        raise ValueError(f"{name} must be a positive Int64 or None.")


@dataclass(frozen=True, slots=True)
class EntryRanking:
    """Rank a shortlist by one completed alpha before applying the successful fill limit."""

    alpha: str
    prefer: str = "higher"
    top_n: int | None = None
    max_fills: int | None = None

    def __post_init__(self):
        if not isinstance(self.alpha, str) or not self.alpha or self.alpha.strip() != self.alpha:
            raise ValueError("Ranking alpha must be a nonempty alpha ID without surrounding spaces.")
        if not isinstance(self.prefer, str) or self.prefer not in ("higher", "lower"):
            raise ValueError("prefer must be 'higher' or 'lower'.")
        _limit("top_n", self.top_n)
        _limit("max_fills", self.max_fills)

    @property
    def parameters(self):
        return {key: value for key, value in (("prefer", self.prefer), ("top_n", self.top_n),
                                               ("max_fills", self.max_fills)) if value is not None}


@dataclass(frozen=True, slots=True, eq=False)
class EntryCandidate:
    """One eligible signal. Identity binds it to this account and decision."""

    ticker: str
    direction: str
    _alphas: Mapping[str, float]

    def alpha(self, id: str) -> float:
        try:
            return self._alphas[id]
        except KeyError:
            raise ValueError(f"Undeclared alpha {id!r}. Include it in alphas.") from None


@dataclass(frozen=True, slots=True)
class EntryPlan:
    """Omitted entries expire. Only successful entries count toward max_fills."""

    candidates: tuple[EntryCandidate, ...]
    max_fills: int | None = None
    scores: Mapping[str, float] = field(default_factory=lambda: _EMPTY)
    reasons: Mapping[str, str] = field(default_factory=lambda: _EMPTY)

    def __post_init__(self):
        if not isinstance(self.candidates, tuple):
            raise ValueError("EntryPlan requires an ordered tuple of candidates.")
        _limit("max_fills", self.max_fills)
        for name, mapping, validate in (("scores", self.scores, _score), ("reasons", self.reasons, _reason)):
            if mapping is _EMPTY:
                continue
            if not isinstance(mapping, Mapping) or not all(isinstance(s, str) for s in mapping):
                raise ValueError(f"{name} must be a mapping keyed by ticker.")
            object.__setattr__(self, name, MappingProxyType({s: validate(v) for s, v in mapping.items()}))


@dataclass(frozen=True, slots=True)
class PortfolioContext:
    """Read-only snapshot at the signal close, before next-open exits or fills."""

    timestamp: datetime
    candidates: tuple[EntryCandidate, ...]
    positions: Mapping[str, Position]
    cash: float
    equity: float
    available_slots: int | None
    parameters: Mapping = field(default_factory=lambda: _EMPTY)

    def prioritize(self, candidates: Sequence[EntryCandidate], *, max_fills: int | None = None,
                   scores: Mapping[str, float] = _EMPTY, reasons: Mapping[str, str] = _EMPTY) -> EntryPlan:
        """Return entries in funding order. Optional annotations can include excluded tickers."""
        if not isinstance(candidates, Sequence) or isinstance(candidates, (str, bytes)):
            raise ValueError("prioritize requires an ordered sequence of entry candidates.")
        return EntryPlan(tuple(candidates), max_fills, scores, reasons)


EntryPolicy = Callable[[PortfolioContext], EntryPlan]


@dataclass(frozen=True, slots=True)
class _Selection:
    ordered: tuple[tuple[str, int, str], ...]
    max_fills: int | None
    missing: frozenset[str]
    scores: Mapping[str, float]
    reasons: Mapping[str, str]
    alpha_values: Mapping[str, dict]


class EntryManager:
    """Resolve only requested, completed observations for actual candidates."""

    def __init__(self, factors):
        self.factors = factors
        self.policy: EntryPolicy | EntryRanking = factors.strategy.entry_policy
        self.ranking = self.policy if isinstance(self.policy, EntryRanking) else None
        if self.ranking is not None:
            return
        self.parameters = MappingProxyType(factors.strategy.entry_policy_parameters.copy())
        self.sessions = factors.sessions if hasattr(factors, "sessions") else session_indices(factors.execution)

    def native_scores(self, schedule):
        """One score per raw signal bit, before the native account filters held names.

        Project only signal closes onto the factor's own clock. Daily values for
        intraday entries use the same frozen session as the Python point lookup.
        """
        tf = self.factors.strategy.execution_timeframe
        for column, symbol in enumerate(schedule.symbols):
            bits = np.unpackbits(schedule.entries[:, column], bitorder="little", count=len(schedule.steps))
            steps = np.flatnonzero(bits)
            if not len(steps):
                yield np.empty(0, dtype=np.float64)
                continue
            previous = steps + schedule.offsets[symbol] - 1
            clock = self.factors.clocks[symbol, tf]
            series = self.factors.factor(symbol, self.ranking.alpha)
            indices = previous if series.clock is clock else series.clock.index(clock.closes[previous])
            scores = np.asarray(series.values[indices], dtype=np.float64)
            missing = (indices < 0) | ~np.isfinite(scores)
            if series.observed is not None:
                missing |= ~series.observed[indices]
            scores[missing] = np.nan
            yield scores

    def _ranked(self, candidates, scores, *, include_alphas, presorted):
        ranking = self.ranking
        missing = frozenset(item[0] for item in candidates if item[0] not in scores)
        ordered = [item for item in candidates if item[0] in scores]
        if not presorted:
            # The signal clock emits ticker order. A stable sort preserves ties.
            ordered.sort(key=lambda item: scores[item[0]], reverse=ranking.prefer == "higher")
        if ranking.top_n is not None:
            del ordered[ranking.top_n:]
        values = {s: {ranking.alpha: scores.get(s)} for s, _, _ in candidates} if include_alphas else _EMPTY
        # A decision with no finite inputs has no applied fill limit, as for a callback.
        return _Selection(tuple(ordered), ranking.max_fills if scores else None, missing, scores, _EMPTY, values)

    def replay(self, rows, *, include_alphas):
        """Rebuild the audit view from native decisions without re-reading any market data."""
        candidates, scores = [], {}
        for symbol, index, direction, score in rows:
            candidates.append((symbol, index, direction))
            if score is not None:
                scores[symbol] = score
        if not candidates:
            return (), None
        plan = self._ranked(candidates, scores, include_alphas=include_alphas, presorted=True)
        # Audit rows after the ranked prefix are always in ticker order.
        if len(plan.ordered) < len(candidates):
            candidates.sort()
        return candidates, plan

    def select(self, candidates, *, closed, positions, prices, snapshot, include_alphas=False):
        stamp = int(closed.timestamp())
        if self.ranking is not None:
            scores = {}
            for symbol, _, _ in candidates:
                value, _ = self.factors.factor(symbol, self.ranking.alpha).point(stamp)
                if value is not None:
                    scores[symbol] = value
            return self._ranked(candidates, scores, include_alphas=include_alphas, presorted=False)
        strategy = self.factors.strategy
        entries = {}
        missing = set()
        alpha_values = {}
        for item in candidates:
            symbol, _, direction = item
            values = {}
            for alias in strategy.entry_policy_alphas:
                value, _ = self.factors.factor(symbol, alias).point(stamp)
                values[alias] = value
                if value is None:
                    missing.add(symbol)
                    break
            else:
                entries[EntryCandidate(symbol, direction, MappingProxyType(values))] = item
            if include_alphas:
                alpha_values[symbol] = values
        if not entries:
            return _Selection((), None, frozenset(missing), _EMPTY, _EMPTY, alpha_values)

        account = position_views(positions, prices, closed, self.sessions)
        # Use the same completed account values already converted for the equity ledger.
        ctx = PortfolioContext(closed, tuple(entries), account, snapshot["cash"], snapshot["equity"],
                               snapshot.get("available_holdings"), self.parameters)
        try:
            plan = self.policy(ctx)
            if not isinstance(plan, EntryPlan):
                raise ValueError("Return an EntryPlan using ctx.prioritize(...).")
            if plan.scores or plan.reasons:
                unknown = (plan.scores.keys() | plan.reasons.keys()) - {c.ticker for c in ctx.candidates}
                if unknown:
                    raise ValueError(f"Scores and reasons reference ineligible tickers {sorted(unknown)}.")
            ordered = []
            for candidate in plan.candidates:
                if not isinstance(candidate, EntryCandidate) or candidate not in entries:
                    raise ValueError("Select only candidates from the current decision, without duplicates.")
                ordered.append(entries.pop(candidate))
            return _Selection(tuple(ordered), plan.max_fills, frozenset(missing), plan.scores, plan.reasons,
                              alpha_values)
        except Exception as exc:
            raise ValueError(f"Entry policy {strategy.entry_policy_id} at {closed.isoformat()}: {exc}") from exc


@dataclass(frozen=True, slots=True)
class ManagedSignals:
    """Wrap shared market signals without attaching account state to their cache."""

    signals: object
    entry_manager: EntryManager
