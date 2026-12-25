"""Share native market work across screens and keep each decision independent."""

from dataclasses import replace
from hashlib import sha256
import json
from time import perf_counter
from uuid import uuid4

from ..factors.registry import FactorRegistry, factor_key
from ..multi_timeframe import validate_feed_basis
from ..progress import report_progress
from ..strategies.rules import FactorCalculator
from .engine import evaluate_prepared, new_stats
from .feeds import Observations, _load, _requests, catalog_session, market_request, schedule
from .incremental import Refresh, definition_key
from .library import ScreenPlan


_PROCESS = uuid4().hex


def _identity(plan, factor, parents):
    """Bind the backtest factor key to named, stable upstream calculations."""
    tf, registry, implementation, spec, observations = factor_key(plan, factor)
    if registry is FactorRegistry and plan.factor_registry._builtin(plan.factor_specs[factor["id"]]):
        implementation = "builtin"
    elif isinstance(implementation, int):
        # A dynamically registered factory has no pinned source or helpers.
        # Object identity is meaningful only during the originating process.
        implementation = (_PROCESS, implementation)
    terms = (tf, implementation, spec, observations, parents)
    return sha256(json.dumps(terms, sort_keys=True).encode()).hexdigest()


class _Graph:
    """Intern the ordered subgraphs that consume one verified native feed."""

    def __init__(self, tf, plans):
        self.timeframe = tf
        self.lookbacks = {tf: max(p.lookbacks[tf] for p in plans)}
        self.aliases, self.owners, self.identities = {}, {}, {}
        self.timeframes, self.factor_specs, self.observations = {}, {}, {}
        identities = {}
        for plan in sorted(plans, key=lambda p: p.id):
            aliases = self.aliases[plan.id] = {}
            for factor in plan.factors:
                if factor["timeframe"] != tf:
                    continue
                alias = factor["id"]
                # Parents precede children. Bind both the names seen inside
                # the callback and the calculations supplying those names.
                inputs = tuple((dep, aliases[dep]) for dep in factor.get("depends_on", ()))
                identity = _identity(plan, factor, [(name, self.identities[key]) for name, key in inputs])
                if identity not in identities:
                    # Preserve user-facing names when possible. Compiled
                    # factor IDs cannot start with a double underscore.
                    key = alias if alias not in self.owners else f"__{len(identities)}_{alias}"
                    identities[identity] = key
                    self.identities[key] = identity
                    self.owners[key] = plan, alias, inputs
                    self.timeframes[key] = tf
                    self.factor_specs[key] = plan.factor_specs[alias]
                    self.observations[key] = plan.observations[alias]
                aliases[alias] = identities[identity]
        self.names = {name: name for name in self.identities}

    def project(self, plan, data, native):
        """Only remap names for a screen whose aliases differ from the graph."""
        aliases = self.aliases[plan.id]
        if all(name == key for name, key in aliases.items()):
            data.histories.update(native.histories)
        else:
            for point, row in native.histories.items():
                data.histories[point] = {a: row[k] for a, k in aliases.items() if k in row}
        data.issues.update(native.issues)


class _Calculator:
    """Delegate windows to the original registries, including custom factories."""

    def __init__(self, graph, *, window_work):
        self.strategy = graph
        self.execution, self.dependencies, self.owners = {}, {}, {}
        calculators = {}
        for key, (plan, alias, inputs) in graph.owners.items():
            if plan.id not in calculators:
                calculators[plan.id] = FactorCalculator(plan, window_work=window_work)
            calculator = calculators[plan.id]
            self.owners[key] = calculator, alias, inputs
            deps = tuple(source for _, source in inputs)
            self.dependencies[key] = deps
            self.execution[key] = replace(calculator.execution[alias], dependencies=deps)

    def values(self, frame, key, available, inputs):
        calculator, alias, names = self.owners[key]
        original = {name: inputs[source] for name, source in names} if names else inputs
        return calculator.values(frame, alias, available, original)


class _Rules:
    """Namespace a filter by its screen, even for equal rule names and inputs."""

    def __init__(self, refresh, plan):
        self.refresh = refresh
        self.definition = definition_key(plan)

    def select(self, key, universe, evaluate):
        return self.refresh.select((self.definition, key), universe, evaluate)


def native_graph(tf, members, counts):
    """Share only compatible calculations and reserve native rule histories."""
    graph = _Graph(tf, members)
    required = {}
    for plan in members:
        for alias, key in graph.aliases[plan.id].items():
            if alias in counts[plan.id]:
                required[key] = max(required.get(key, 0), counts[plan.id][alias])
    # Each dependency edge can move an input back by at most one
    # native interval. Keep spare history for newly edited lags.
    lag = max(len(plan.rules) + 1 for plan in members)
    graph.depths = {name: max(64, required.get(name, 1) + lag) for name in graph.identities}
    graph.depth = max(lag + 1, max(graph.depths.values(), default=0))
    return graph, required


def _groups(plans, views, series, latest_local, incremental):
    """An older latest-local decision must not see a newer feed's data or errors."""
    groups, counts = {}, {}
    for plan in plans:
        needs, counts[plan.id] = schedule(views[plan.id], plan, series(plan.timeframe),
                                          latest_local, incremental)
        for tf, stamps in needs.items():
            end = max(stamps, default=None)
            groups.setdefault(tf, {}).setdefault(end, {})[plan] = stamps
    for tf, requests in groups.items():
        # A slower clock may have no close this session. Keep its tail in
        # the checkpoint so the first new decision can resume incrementally.
        ends = sorted((end for end in requests if end is not None), reverse=True)
        if None in requests:
            ends.append(None)
        for index, end in enumerate(ends):
            members = requests[end]
            graph, required = native_graph(tf, members, counts)
            yield (tf, index), graph, members, required


def decision_inputs(plan, data):
    """Expose just this screen's declared observations through this decision."""
    view = Observations(data.symbols, data.as_of, data.simulation_id, data.closed_at)
    if data.closed_at is None:
        return view
    needs, counts = _requests(plan, data)
    for tf, stamps in needs.items():
        latest = data.at(tf, data.closed_at)
        view.closes[tf] = tuple(sorted(stamps | ({latest} if latest else set())))
        for stamp in stamps:
            for ticker in data.symbols:
                point = ticker, tf, stamp
                if (values := data.histories.get(point)) is not None:
                    view.histories[point] = {a: seq[-counts[a]:] for a, seq in values.items() if a in counts}
    view.issues = {k: v for k, v in data.issues.items() if needs.get(k[1])}
    return view


def _prepare(research, plans, refresh, stats, progress, **options):
    required = {tf: 1 for plan in plans for tf in plan.lookbacks}
    request, selections, source, latest = market_request(research, required, **options)
    if refresh:
        refresh.begin(request, selections, source)
    verification = refresh.verification if refresh else None
    views = {p.id: Observations(request.symbols, request.as_of, request.simulation_id) for p in plans}
    bases = {}
    with catalog_session(research, request, selections, source, verification) as series:
        groups = list(_groups(plans, views, series, latest, refresh is not None))
        size = len(request.symbols)
        total = len(groups) * size
        for number, (slot, graph, members, counts) in enumerate(groups):
            tf = graph.timeframe
            native = Observations(request.symbols, request.as_of, request.simulation_id)
            stamps = set().union(*members.values())
            if stamps and "proof_ends" in stats:
                stats["proof_ends"].setdefault(tf, max(stamps))
                stats["source_proof"].setdefault(tf, dict.fromkeys(request.symbols, frozenset()))
            child = None
            if refresh:
                child = refresh.feed(native, graph, slot, (selections[tf],), max(stamps, default=None))
            if not stamps or not (items := series(tf)):
                continue
            first, end = min(i.first_timestamp for i in items), max(stamps)
            if first >= end:
                continue

            def notify(event):
                progress(replace(event, completed=number * size + event.completed, total=total))

            basis = _load(research, graph, native, {tf: (first, end)}, {tf: stamps}, counts,
                          selections, notify if progress else None, child, stats,
                          calculator_factory=_Calculator, **source)
            for plan in members:
                if basis is not None:
                    validate_feed_basis(bases.setdefault(plan.id, basis), basis, plan.timeframe, tf)
                graph.project(plan, views[plan.id], native)
    return views, total


def run_batch(research, plans, *, progress=None, incremental=True, inputs=None, **options):
    plans = tuple(plans)
    if not plans:
        raise ValueError("Provide at least one screen.")
    if not all(isinstance(plan, ScreenPlan) for plan in plans):
        raise TypeError("Resolve each screen with load_screens(...).resolve(screen_id) before screening.")
    if len({plan.id for plan in plans}) != len(plans):
        raise ValueError("Screen IDs must be unique within a batch.")
    if type(incremental) is not bool:
        raise TypeError("incremental must be a boolean.")
    stats = new_stats(incremental)
    if inputs and incremental:
        stats.update(source_proof={}, proof_ends={})
    refresh = Refresh(research, None, stats) if incremental else None
    started = perf_counter()
    views, total = _prepare(research, plans, refresh, stats, progress, **options)
    prepared = perf_counter()
    stats["data_seconds"] = prepared - started - stats["alpha_seconds"]
    results = {}
    for plan in plans:
        rules = _Rules(refresh, plan) if refresh else None
        results[plan.id] = evaluate_prepared(plan, views[plan.id], rules, stats)
        if inputs and results[plan.id].closed_at is not None:
            inputs(results[plan.id].closed_at, plan, decision_inputs(plan, views[plan.id]))
    report_progress(progress, "screening", completed=total, total=total, unit="ticker intervals")
    if refresh:
        refresh.publish()
    return results
