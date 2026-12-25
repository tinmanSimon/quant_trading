"""Replay completed screening decisions in bounded, shared market windows."""

from bisect import bisect_left, bisect_right
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from time import perf_counter

from ..errors import ResearchError
from ..instruments import Instrument, expected_bars
from ..multi_timeframe import validate_feed_basis
from ..progress import report_progress
from ..strategies.rules import FactorCalculator
from .batch import _Calculator, _Rules, decision_inputs, native_graph
from .engine import evaluate_prepared, new_stats
from .feeds import Observations, _load, _requests, catalog_session, market_request
from .incremental import Refresh
from .library import ScreenPlan


def _calendar(timeframes, start, end):
    """Include the preceding session for slower prerequisites and daily lags."""
    return {tf: tuple(b.close for b in expected_bars(Instrument("XNYS"), timeframe=tf,
                                                    start=start - timedelta(days=14), end=end)
                      if b.close <= end)
            for tf in timeframes}


def _split_at_listing(stamps, clocks, series):
    # A ticker first listed inside the interval would otherwise get a
    # different missing-data diagnostic at earlier decisions.
    stop = len(stamps)
    if stop > 1:
        for tf, closes in clocks.items():
            for item in series(tf):
                first = bisect_right(closes, item.first_timestamp)
                if first < len(closes):
                    index = bisect_left(stamps, closes[first])
                    if index:
                        stop = min(index, stop)
    return stamps[:stop]


def _requests_for_window(plans, request, clocks, events, stamps, series):
    """Resolve each prerequisite at its consumer's actual decision time."""
    views, groups, counts = {}, {}, {}
    for plan in plans:
        tf = plan.timeframe
        due = [t for t in stamps if tf in events[t]]
        if not due or not any(i.first_timestamp < due[0] for i in series(tf)):
            continue
        view = views[plan.id] = Observations(request.symbols, request.as_of, request.simulation_id,
                                            closes={key: clocks[key] for key in plan.lookbacks})
        for stamp in due:
            view.closed_at = stamp
            needs, counts[plan.id] = _requests(plan, view)
            for feed, times in needs.items():
                if times:
                    groups.setdefault(feed, {}).setdefault(plan, set()).update(times)
    return views, groups, counts


def _prepare(research, plans, request, selections, source, clocks, events, stamps, refresh, stats):
    started = perf_counter()
    # The first decision caps RAM reuse, including when a newer live screen
    # has populated this Research instance since the previous replay.
    refresh.begin(replace(request, as_of=stamps[0]), selections, source)
    bases = {}
    with catalog_session(research, request, selections, source, refresh.verification) as series:
        stamps = _split_at_listing(stamps, clocks, series)
        request.as_of = refresh.after.cutoff = stamps[-1]
        views, groups, counts = _requests_for_window(plans, request, clocks, events, stamps, series)
        # A later import can fill an entirely absent primary feed. Keep
        # evidence of that absence even when no decision was emitted for it.
        for stamp in stamps:
            for tf in events[stamp] - groups.keys():
                stats["proof_ends"][tf] = stamp
        for tf in stats["proof_ends"]:
            stats["source_proof"][tf] = dict.fromkeys(request.symbols, frozenset())
        for tf, members in groups.items():
            needs = set().union(*members.values())
            end = max(needs)
            stats["proof_ends"][tf] = end
            stats["source_proof"][tf] = dict.fromkeys(request.symbols, frozenset())
            items = series(tf)
            if not items or (first := min(i.first_timestamp for i in items)) >= end:
                continue
            graph, required = native_graph(tf, members, counts)
            native = Observations(request.symbols, request.as_of, request.simulation_id)
            # Disk restoration must also precede the first requested close.
            child = refresh.feed(native, graph, (tf, 0), (selections[tf],), min(stamps[0], end))
            child.projection_span = bisect_right(clocks[tf], end) - bisect_right(clocks[tf], min(needs))
            basis = _load(research, graph, native, {tf: (first, end)}, {tf: needs}, required,
                          selections, None, child, stats, calculator_factory=_Calculator, **source)
            for plan in members:
                if basis is not None:
                    validate_feed_basis(bases.setdefault(plan.id, basis), basis, plan.timeframe, tf)
                graph.project(plan, views[plan.id], native)
    stats["data_seconds"] = perf_counter() - started - stats["alpha_seconds"]
    return stamps, views


class _CurrentRules(_Rules):
    """Keep only the most recent decision's cohorts in the V4 rule cache."""

    def __init__(self, refresh, plan):
        super().__init__(refresh, plan)
        self.previous, self.current = set(), set()

    def select(self, key, universe, evaluate):
        self.current.add((self.definition, key))
        return super().select(key, universe, evaluate)

    def finish(self):
        for key in self.previous - self.current:
            self.refresh.after.rules.pop(key)
        self.previous, self.current = self.current, set()


def _accumulate(stats, window):
    for key, value in window.items():
        if key == "unverified":
            stats[key] = True
        elif isinstance(value, (int, float)):
            stats[key] = stats.get(key, 0) + value
        elif isinstance(value, list):
            stats[key] = sorted(set(stats.get(key, ())) | set(value))
        elif key == "cache_status":
            stats[key] = "restored" if stats["restored_feeds"] else value


def _update_proof(stats, window):
    """A later chunk cannot certify earlier decisions from a replaced revision."""
    if window.get("unverified"):
        stats["unverified"] = True
    for tf, end in window["proof_ends"].items():
        previous = stats["proof_ends"].get(tf)
        if previous is not None and end < previous:
            continue
        current = window["source_proof"][tf]
        for symbol, old in stats["source_proof"].get(tf, {}).items():
            if not old <= current[symbol] and not stats["unverified"]:
                raise ResearchError("Market data changed during historical screening. Retry the study.")
        stats["source_proof"][tf] = current
        stats["proof_ends"][tf] = end


def iter_history(research, plans, *, start, end, tickers, provider=None, layer=None,
                 pipeline_ids=None, research_mode="strict", progress=None, stats=None, inputs=None):
    """Yield (close, results by ID) for each primary close in the inclusive range.

    A shared work report is complete after the iterator is exhausted. An optional
    input sink receives only the declared rows for one decision, never a later bar.
    """
    plans = tuple(plans)
    if not plans or not all(isinstance(p, ScreenPlan) for p in plans):
        raise ValueError("Provide at least one resolved screen.")
    if len({p.id for p in plans}) != len(plans):
        raise ValueError("Screen IDs must be unique within a replay.")
    if any(not isinstance(t, datetime) or t.utcoffset() is None for t in (start, end)):
        raise ResearchError("Screen history requires timezone-aware start and end times.")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if start > end:
        raise ResearchError("Screen history start must not exceed its end.")
    if (simulation := getattr(research, "simulation", None)) and start < simulation.start:
        raise ResearchError("Screen history cannot start before the simulation.")
    required = {tf: 1 for p in plans for tf in p.lookbacks}
    request, selections, source, _ = market_request(
        research, required, tickers=tickers, provider=provider, layer=layer,
        pipeline_ids=pipeline_ids, as_of=end, research_mode=research_mode)
    if stats is None:
        stats = {}
    stats.update(new_stats(True), replay_chunks=0, source_proof={}, proof_ends={}, unverified=False,
                 filter_seconds=0., data_seconds=0.)
    clocks = _calendar(required, start, end)
    events = {}
    for tf in dict.fromkeys(plan.timeframe for plan in plans):
        for stamp in clocks[tf]:
            if start <= stamp <= end:
                events.setdefault(stamp, set()).add(tf)
    timeline = sorted(events)
    # Full-series callbacks may inspect the entire supplied stretch. Restrict
    # them to the actual prefix at each decision, even if a callback violates
    # its causal contract. Scalar callbacks already receive fixed windows.
    opaque = any(info.kind == "series" for plan in plans
                 for info in FactorCalculator(plan).execution.values())
    size = 1 if opaque else max(1, min(256, 65536 // len(request.symbols)))
    cursor = 0
    while cursor < len(timeline):
        window = new_stats(True)
        window.update(source_proof={}, proof_ends={})
        refresh = Refresh(research, None, window)
        stamps = timeline[cursor:cursor + size]
        stamps, views = _prepare(research, plans, replace(request, as_of=stamps[-1]), selections,
                                  source, clocks, events, stamps, refresh, window)
        stats["replay_chunks"] += 1
        _update_proof(stats, window)
        rules = {p.id: _CurrentRules(refresh, p) for p in plans if p.id in views}
        for stamp in stamps:
            results = {}
            for plan in plans:
                if plan.id not in views or plan.timeframe not in events[stamp]:
                    continue
                view = replace(views[plan.id], as_of=stamp, closed_at=stamp)
                # The next hourly close can introduce a missing-source
                # diagnostic which does not apply to an earlier fast decision.
                if inputs or view.issues:
                    view = decision_inputs(plan, view)
                current = rules[plan.id]
                result = evaluate_prepared(plan, view, current, stats)
                current.finish()
                if inputs:
                    inputs(stamp, plan, view)
                results[plan.id] = result
            if results:
                yield stamp, results
        refresh.publish()
        _accumulate(stats, window)
        cursor += len(stamps)
        report_progress(progress, "screening", completed=cursor, total=len(timeline), unit="decisions")
