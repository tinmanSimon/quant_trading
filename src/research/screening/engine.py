"""One market-only decision across the selected universe, without any account state."""

from dataclasses import dataclass, field
from datetime import datetime
from fractions import Fraction
import math
from time import perf_counter
from types import MappingProxyType

import numpy as np
import polars as pl

from ..files.context import screen_context
from ..files.runtime import select_tickers
from ..progress import report_progress
from ..strategies.rules import evaluate_expression
from .feeds import prepare_observations
from .incremental import definition_key
from .library import ScreenPlan


def _describe(node):
    """Render the compiled rule without evaluating it again."""
    op = node["op"]
    if op == "expression":
        return _describe(node["tree"])
    if op == "python":
        return "Python filter"
    if op in ("top_n", "percentile"):
        weight, = node["weights"]
        prefer = "highest" if weight["direction"] > 0 else "lowest"
        size = node["value"] if op == "top_n" else f'{100 * node["value"]:g}%'
        return f'{weight["factor"]} · {prefer} {size}'
    if op == "not":
        return f'not ({_describe(node["operand"])})'
    if op in ("and", "or"):
        return f'({_describe(node["left"])} {op} {_describe(node["right"])})'

    def operand(value, lag):
        return f"{value}.lag({lag})" if lag else str(value)

    left = operand(node["factor"], node["offset"])
    right = operand(node["value"], node.get("value_offset", 0))
    operator = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<=", "eq": "==", "ne": "!=",
                "cross_above": "crosses above", "cross_below": "crosses below"}[op]
    return f"{left} {operator} {right}"


def _comparisons(node, negated=False):
    """Keep the leaves in display order, distributing enclosing negations."""
    if node["op"] == "not":
        yield from _comparisons(node["operand"], not negated)
    elif node["op"] in ("and", "or"):
        yield from _comparisons(node["left"], negated)
        yield from _comparisons(node["right"], negated)
    else:
        leaf = MappingProxyType(node.copy())
        yield MappingProxyType(dict(op="not", operand=leaf)) if negated else leaf


@dataclass(frozen=True)
class _RuleDetail:
    """One eligible universe per decision, shared with the incremental rule cache."""

    name: str
    timeframe: str
    closed_at: datetime | None
    condition: str
    requires: tuple[str, ...]
    match: str
    sources: tuple
    outcomes: MappingProxyType
    blocked: frozenset[str]
    universe: MappingProxyType
    ranks: MappingProxyType
    cutoff: int | None
    comparisons: tuple

    def explain(self, ticker):
        passed, reason = self.outcomes[ticker]
        status = {True: "passed", False: "failed", None: "unavailable"}[passed]
        if ticker in self.blocked:
            status = "blocked"
        inputs = {k: list(map(float, v)) for k, v in self.universe.get(ticker, {}).items()}

        def read(alias, offset):
            # Keep NumPy's boolean inversion semantics for negated comparisons.
            return np.float64(inputs[alias][-1 - offset]) if isinstance(alias, str) else alias

        comparisons = [dict(condition=_describe(node), passed=bool(evaluate_expression(node, read)))
                       for node in self.comparisons] if inputs else []
        return dict(rule=self.name, timeframe=self.timeframe, closed_at=self.closed_at,
                    status=status, condition=self.condition, inputs=inputs, comparisons=comparisons,
                    sources={key: dict(timeframe=tf, closed_at=stamp) for key, tf, stamp, _ in self.sources},
                    rank=self.ranks.get(ticker), cutoff=self.cutoff, eligible=len(self.universe),
                    reason=reason, requires=list(self.requires), match=self.match)


@dataclass(frozen=True)
class ScreenResult:
    screen_id: str
    frame: pl.DataFrame
    as_of: datetime
    closed_at: datetime | None
    simulation_id: str | None
    feed_closes: dict[str, datetime | None]
    stats: dict
    details: tuple[_RuleDetail, ...] = field(default=(), repr=False)
    definition: str = field(default="", repr=False)

    def explain(self, ticker):
        """Return recorded rule decisions, with native input histories oldest first."""
        return [row.explain(ticker) for row in self.details if ticker in row.outcomes]


def _select(plan, rule, stamp, universe):
    if not universe:
        return set(), {}, None
    name = rule["name"]
    condition = rule["condition"]
    if condition["op"] == "python":
        return select_tickers(plan.functions[name], rule, stamp, universe), {}, None
    if condition["op"] == "expression":
        # Vectorize over tickers at a single instant. Offsets still index each
        # input's native observations, exactly as they do in a time series.
        columns = {}

        def read(alias, offset):
            if not isinstance(alias, str):
                return alias
            key = alias, offset
            if key not in columns:
                columns[key] = np.array([row[alias][-1 - offset] for row in universe.values()])
            return columns[key]

        passed = evaluate_expression(condition["tree"], read)
        return {s for s, ok in zip(universe, passed, strict=True) if ok}, {}, None
    # Alpha.top_n and Alpha.percentile each rank one unlagged series. Universe
    # order is alphabetical, which also gives deterministic ties in callbacks.
    weight, = condition["weights"]
    limit = condition["value"]
    if condition["op"] == "percentile":
        limit = math.ceil(len(universe) * Fraction(str(limit)))
    ctx = screen_context(stamp, universe, (weight["factor"],))
    prefer = "higher" if weight["direction"] > 0 else "lower"
    ordered = ctx.top_n(weight["factor"], len(universe), prefer=prefer)
    return set(ordered[:limit]), {s: i for i, s in enumerate(ordered, 1)}, limit


def _combine(outcomes, require_all=True):
    """Known false dominates AND, known true dominates OR. Keep the deciding reason."""
    unknown = None
    for value, reason in outcomes:
        if value is not None and value != require_all:
            return value, reason
        if value is None:
            unknown = reason
    if unknown is not None:
        return None, unknown
    return (True, "") if require_all else (False, "No prerequisite passed.")


def _missing(data, symbol, tf):
    return f"{tf} · " + data.issues.get((symbol, tf), "No observed bar at the required close.")


def _evaluate(plan, data, refresh):
    rules = {rule["name"]: rule for rule in plan.rules}
    results = {}
    details = []
    # A ticker with no current primary bar cannot be a candidate, even
    # when a prerequisite ranks it on a slower, otherwise healthy feed.
    candidates = tuple(s for s in data.symbols if (s, plan.timeframe, data.closed_at) in data.histories)
    unavailable = {s: (None, _missing(data, s, plan.timeframe)) for s in data.symbols
                   if (s, plan.timeframe, data.closed_at) not in data.histories}

    def evaluate(name, cutoff):
        rule = rules[name]
        tf = rule["timeframe"]
        stamp = data.at(tf, cutoff)
        if (name, stamp) in results:
            return results[name, stamp]
        parents = [evaluate(parent, stamp) for parent in rule["depends_on"]]
        history = rule["condition"].get("history", {})
        inputs = [(a, plan.timeframes[a], data.at(plan.timeframes[a], stamp), history.get(a, 1))
                  for a in plan.rule_inputs[name]]
        outcome, universe, blocked = unavailable.copy(), {}, set()
        for symbol in candidates:
            if parents:
                gate = _combine((p[symbol] for p in parents), rule["match"] == "all")
                if gate[0] is not True:
                    outcome[symbol] = gate
                    blocked.add(symbol)
                    continue
            if (symbol, tf, stamp) not in data.histories:
                outcome[symbol] = None, _missing(data, symbol, tf)
                continue
            row = {}
            for alias, source, close, count in inputs:
                observations = data.histories.get((symbol, source, close))
                if observations is None:
                    outcome[symbol] = None, _missing(data, symbol, source)
                    break
                values = observations.get(alias, ())[-count:]
                if len(values) < count or not all(map(math.isfinite, values)):
                    outcome[symbol] = None, f"{alias} · Need {count} finite {source} observations."
                    break
                row[alias] = values
            else:
                universe[symbol] = MappingProxyType(row)
        if refresh is None:
            selected, ranks, cutoff_rank = _select(plan, rule, stamp, universe)
        else:
            selected, ranks, cutoff_rank = refresh.select(
                (name, stamp), universe, lambda: _select(plan, rule, stamp, universe))
        failed = (False, f"Failed {name}.")
        for symbol in universe:
            outcome[symbol] = (True, "") if symbol in selected else failed
        results[name, stamp] = outcome
        tree = rule["condition"].get("tree")
        details.append(_RuleDetail(name, tf, stamp, _describe(rule["condition"]), tuple(rule["depends_on"]),
                                   rule["match"], tuple(inputs), MappingProxyType(outcome), frozenset(blocked),
                                   MappingProxyType(universe), MappingProxyType(ranks), cutoff_rank,
                                   tuple(_comparisons(tree)) if tree else ()))
        return outcome

    terminals = [evaluate(name, data.closed_at) for name in plan.terminals]
    rows = []
    for symbol in data.symbols:
        matched, reason = _combine(p[symbol] for p in terminals)
        row = dict(ticker=symbol, matched=matched, reason=reason)
        for alias in plan.show:
            tf = plan.timeframes[alias]
            values = data.histories.get((symbol, tf, data.at(tf, data.closed_at)), {}).get(alias)
            row[alias] = float(values[-1]) if values and math.isfinite(values[-1]) else None
        rows.append(row)
    schema = {"ticker": pl.String, "matched": pl.Boolean, "reason": pl.String,
              **dict.fromkeys(plan.show, pl.Float64)}
    return pl.DataFrame(rows, schema=schema), tuple(details)


def new_stats(incremental):
    stats = dict(loaded_bars=0, prepared_bars=0, parent_rows=0, full_feeds=0,
                 new_bars=0, reused_bars=0, reused_rules=0, fallbacks=[],
                 new_alpha_outputs=0, reused_alpha_outputs=0, replayed_alpha_outputs=0,
                 batched_windows=0, scalar_windows=0, alpha_seconds=0.)
    if incremental:
        stats.update(verification_seconds=0., verified_files=0, reused_schemas=0,
                     restored_feeds=0, restored_alphas=0, cache_load_seconds=0.,
                     cache_write_seconds=0., cache_status="memory", cache_bytes_written=0,
                     cache_reasons=[], backfilled_alpha_outputs=0)
    return stats


def evaluate_prepared(plan, data, refresh, stats):
    """Evaluate one plan's own decision clock and cohort without publishing state."""
    started = perf_counter()
    frame, details = _evaluate(plan, data, refresh)
    definition = definition_key(plan)
    stats["filter_seconds"] = stats.get("filter_seconds", 0.) + (perf_counter() - started)
    return ScreenResult(plan.id, frame, data.as_of, data.closed_at, data.simulation_id,
                        {tf: data.at(tf, data.closed_at) for tf in plan.lookbacks}, stats, details, definition)


def run_screen(research, plan, *, progress=None, incremental=True, **options):
    if not isinstance(plan, ScreenPlan):
        raise TypeError("Resolve a screen with load_screens(...).resolve(screen_id) before screening.")
    if type(incremental) is not bool:
        raise TypeError("incremental must be a boolean.")
    if incremental:
        from .batch import run_batch
        return run_batch(research, [plan], progress=progress, **options)[plan.id]
    stats = new_stats(False)
    started = perf_counter()
    data = prepare_observations(research, plan, progress=progress, refresh=None, stats=stats, **options)
    prepared = perf_counter()
    stats["data_seconds"] = prepared - started - stats["alpha_seconds"]
    result = evaluate_prepared(plan, data, None, stats)
    total = len(data.symbols) * len(plan.lookbacks)
    report_progress(progress, "screening", completed=total, total=total, unit="ticker intervals")
    return result
