"""Combine verified incremental feeds with immutable, inspectable screen decisions."""

from copy import copy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from tempfile import SpooledTemporaryFile
from time import perf_counter

from data_pipeline import DataPipelineError, DataQuery
from data_pipeline.security_master import is_security_id, load_master, raw_master_id
from data_pipeline.storage.verification import SourceVerification

from ..errors import ResearchError
from .archive import ScreenHistory, _affected, list_histories
from .batch import _Graph, run_batch
from .engine import ScreenResult, _RuleDetail, evaluate_prepared, new_stats
from .feeds import Observations, catalog_session, market_request, schedule
from .incremental import definition_key
from .library import ScreenPlan
from .market import day_grid, local_series, selection
from .storage import _decode, _encode, _version


_TICK = timedelta(microseconds=1)


def _digest(obj):
    return sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()


def screen_master_id(research, source):
    """Resolve one verified master for display without changing the screen universe."""
    if getattr(research, "simulation", None) is not None or source.get("provider") != "massive":
        return None
    symbols = source.get("tickers")
    if not symbols or not all(is_security_id(s) for s in symbols):
        return None
    pipeline = research.pipeline
    try:
        if source.get("layer") == "processed" and (pipelines := source.get("pipeline_ids")):
            with pipeline.read_session():
                masters = [pipeline.security_master(key) for key in set(pipelines.values())]
            if any(m is None for m in masters) or len({m.checksum for m in masters}) != 1:
                return None
            master = masters[0]
        elif source.get("layer") == "raw":
            verification = SourceVerification({})
            symbols = set(symbols)
            items = local_series(pipeline, DataQuery(provider="massive"), symbols, verification)
            keys = {raw_master_id(item) for item in items}
            if len(keys) != 1 or None in keys or {item.request.symbol for item in items} != symbols:
                return None
            # Old raw histories have no pipeline fingerprint. A new generation
            # of the same IDs must not supply names for replaced source rows.
            if proof := source.get("source_proof"):
                current = {row.digest for row in verification.decoded.values()}
                if any(digest not in current for feed in proof.values() for rows in feed.values()
                       for _, (digest, _) in rows):
                    return None
            master = load_master(pipeline.store.data_dir, keys.pop())
        else:
            return None
        return master.checksum if all(s in master.by_id for s in symbols) else None
    except (DataPipelineError, OSError, ValueError, TypeError, KeyError):
        # Optional labels must not prevent inspecting an archived decision.
        return None


def _input_key(plan):
    """Match the shape of the required inputs, independently of threshold values."""
    feeds = {}
    for tf in plan.lookbacks:
        graph = _Graph(tf, [plan])
        feeds[tf] = {alias: graph.identities[node] for alias, node in graph.aliases[plan.id].items()}
    structure = [(r["name"], r["timeframe"], r["depends_on"], plan.rule_inputs[r["name"]],
                  r["condition"].get("history")) for r in plan.ordered_rules]
    return (plan.timeframe, feeds, structure, plan.show)


def _prepare(research, plans, options, start=None):
    plans = (plans,) if isinstance(plans, ScreenPlan) else tuple(plans)
    if not plans or not all(isinstance(p, ScreenPlan) for p in plans):
        raise ValueError("Provide at least one resolved ScreenPlan.")
    if len({p.id for p in plans}) != len(plans):
        raise ValueError("Screen IDs must be unique within a batch.")
    required = {tf: 1 for p in plans for tf in p.lookbacks}
    request, pipelines, source, latest = market_request(research, required, **options)
    # Normalize iterables once. In particular a ticker generator is now exhausted.
    options["tickers"] = request.symbols
    if not latest:
        options["as_of"] = request.as_of
    ordered = sorted(plans, key=lambda p: p.id)
    identity = {p.id: definition_key(p) for p in ordered}
    inputs = {p.id: _input_key(p) for p in ordered}
    common = [source, pipelines, request.symbols, request.simulation_id, start, _version()]
    input_key = _digest([common, inputs])
    key = _digest([input_key, identity])
    metadata = dict(**source, tickers=request.symbols, pipeline_ids=pipelines if source["layer"] == "processed" else None,
                    timeframes={p.id: p.timeframe for p in ordered}, names={p.id: p.name for p in ordered},
                    files={p.id: dict(alpha_file=p.alpha_file, screen_file=p.screen_file,
                                      version=p.version, fingerprints=p.fingerprints) for p in ordered},
                    definition=_digest(identity), input_key=input_key, requested_start=start,
                    kind="study" if start else "recording")
    history = ScreenHistory(research, key, metadata=metadata)
    info = history.info()
    if not info["generation"] and (master_id := screen_master_id(research, metadata)):
        info["metadata"]["security_master"] = master_id
    return plans, history, info, request, pipelines, source, latest


def _inputs(data):
    # All requested inputs, including tickers excluded by the current thresholds.
    # Do not keep a whole chunk's calendar or any future bars.
    return dict(symbols=data.symbols, as_of=data.as_of, simulation_id=data.simulation_id,
                closed_at=data.closed_at, closes=data.closes,
                histories=tuple((*key, row) for key, row in data.histories.items()),
                issues=tuple((*key, reason) for key, reason in data.issues.items()))


def _restore(inputs):
    data = inputs.copy()
    data["histories"] = {(s, tf, t): row for s, tf, t, row in inputs["histories"]}
    data["issues"] = {(s, tf): reason for s, tf, reason in inputs["issues"]}
    return Observations(**data)


def _verify(research, metadata, request, pipelines, source, stats):
    """Revalidate the archive's former boundary, including deleted or replaced sources."""
    proof = metadata.get("source_proof", {})
    ends = metadata.get("proof_ends", {})
    if not proof or not ends:
        return False
    verification = SourceVerification({})
    started = perf_counter()
    with catalog_session(research, request, pipelines, source, verification):
        for tf, end in ends.items():
            query = DataQuery(timeframe=tf, end=end, layer=source["layer"],
                              provider=source["provider"], pipeline_id=pipelines[tf])
            live, _ = selection(research.pipeline, query, request.symbols, verification)
            if live is None:
                raise ResearchError("Cannot verify the original market files. The saved history is unchanged.")
            if any(live.get(s, frozenset()) != proof.get(tf, {}).get(s, frozenset()) for s in request.symbols):
                return False
    stats["verified_files"] += len(verification.verified)
    stats["verification_seconds"] += perf_counter() - started
    return True


def _evidence(metadata, stats, *, extending=False):
    if stats.pop("unverified", False):
        raise ResearchError("Could not verify the market data. The saved history is unchanged.")
    proof = stats.pop("source_proof", {})
    ends = stats.pop("proof_ends", {})
    if proof:
        if extending and metadata.get("source_proof"):
            changes = _affected(metadata["source_proof"], proof)
            if any(first < metadata["proof_ends"][tf] for tf, first in changes.items()):
                raise ResearchError("Market data changed while extending this study. Retry the calculation.")
        metadata["source_proof"] = {**metadata.get("source_proof", {}), **proof}
        metadata["proof_ends"] = {**metadata.get("proof_ends", {}), **ends}


def _reuse(other, plans, stats):
    """Evaluate edited rules on stored native observations. No indicator or price reads."""
    by_id = {p.id: p for p in plans}
    for row in other.decisions.iter_rows(named=True):
        key, stamp = row["screen_id"], row["closed_at"]
        evidence = other.inputs(key, stamp, revision=row["revision"])
        if evidence is None:
            raise ResearchError("Saved inputs are unavailable. Rebuild this study to read fresh market data.")
        result = evaluate_prepared(by_id[key], _restore(evidence), None, stats)
        stats["reused_decisions"] += 1
        yield stamp, {key: result}, "replay", {key: evidence}


def _range(research, plans, start, end, options, progress, stats):
    from .replay import iter_history

    captured = {}

    def capture(stamp, plan, observations):
        captured[stamp, plan.id] = _inputs(observations)

    for stamp, results in iter_history(research, plans, start=start, end=end, stats=stats,
                                       inputs=capture, progress=progress, **options):
        inputs = {key: captured.pop((stamp, key)) for key in results}
        yield stamp, results, "replay", inputs


def replay(research, plans, *, start, end, progress, rebuild, **options):
    if not all(isinstance(d, datetime) and d.utcoffset() is not None for d in (start, end)) or start > end:
        raise ResearchError("Choose timezone-aware start and end instants with start at or before end.")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    run = getattr(research, "simulation", None)
    if run and start < run.start:
        raise ResearchError("The study cannot begin before the simulation starts.")
    options["as_of"] = end
    plans, history, info, request, pipelines, source, _ = _prepare(research, plans, options, start)
    options.pop("as_of")
    metadata = info["metadata"].copy()
    through = metadata.get("through")
    if through and end < through:
        # Keep the older request independent of the longer study's decisions.
        return _bounded_replay(research, plans, start, end, options, progress, rebuild, request,
                               pipelines, source, history, metadata)
    return _extend(research, plans, history, info, request, pipelines, source, start, end, options, progress, rebuild)


def _bounded_replay(research, plans, start, end, options, progress, rebuild, request, pipelines, source, history, metadata):
    key = _digest([history.history_id, end])
    fresh = {k: v for k, v in metadata.items() if k not in ("through", "source_proof", "proof_ends")}
    earlier = ScreenHistory(research, key, metadata=fresh)
    return _extend(research, plans, earlier, earlier.info(), request, pipelines, source,
                   start, end, options, progress, rebuild)


def _extend(research, plans, history, info, request, pipelines, source, start, end, options, progress, rebuild):
    stats = history.stats = dict(new_stats(True), history_id=history.history_id, history_written=0,
                                 reused_decisions=0, replay_chunks=0)
    metadata = info["metadata"].copy()
    through = metadata.get("through")
    begin = start
    donor = None
    if through and not rebuild and _verify(research, metadata, request, pipelines, source, stats):
        stats["reused_decisions"] = info["decisions"]
        if through == end:
            return history
        begin = through + _TICK
    elif not through and not rebuild:
        for record in list_histories(research):
            previous = record["metadata"]
            if (previous.get("input_key") == metadata["input_key"] and previous.get("through") == end
                    and _verify(research, previous, request, pipelines, source, stats)):
                donor = record
                for key in ("source_proof", "proof_ends"):
                    metadata[key] = previous[key]
                break

    def rows():
        if donor:
            previous_study = ScreenHistory(research, donor["history_id"])
            yield from _reuse(previous_study, plans, stats)
            if previous_study.info()["generation"] != donor["generation"]:
                raise ResearchError("The study supplying saved inputs changed. Retry the calculation.")
        else:
            scoped = copy(research)
            scoped._screen_cache = research._screen_history_cache
            work = {}
            yield from _range(scoped, plans, begin, end, options, progress, work)
            _evidence(metadata, work, extending=begin > start)
            for key, value in work.items():
                if key in ("verification_seconds", "verified_files"):
                    stats[key] += value
                else:
                    stats[key] = value
        metadata["through"] = end

    stats["history_written"] = history.append(rows(), metadata=metadata, expected_generation=info["generation"],
                                              full_rebuild=through is not None and begin == start)
    return history


def _gaps(research, plans, prior, request, pipelines, source, latest):
    """Only revisit intermediate decisions. The live evaluator owns each final close."""
    if not prior:
        return {}
    ends = {}
    if latest:
        with catalog_session(research, request, pipelines, source, SourceVerification({})) as series:
            for plan in plans:
                data = replace(request, closes={})
                schedule(data, plan, series(plan.timeframe), True, True)
                ends[plan.id] = data.closed_at
    else:
        for plan in plans:
            ends[plan.id] = next((b.close for b in reversed(day_grid(plan.timeframe, request.as_of.date()))
                                  if b.close <= request.as_of), None)
    windows = {}
    for plan in plans:
        last, current = prior.get(plan.id), ends[plan.id]
        if not last or not current or last >= current:
            continue
        if current - last > timedelta(days=14) or any(
                last < b.close < current for b in day_grid(plan.timeframe, current.date())):
            lower = last + _TICK
            if run := getattr(research, "simulation", None):
                lower = max(lower, run.start)
            if lower < current:
                windows[plan.id] = lower, current - _TICK
    return windows


class _Recording:
    """Hold gap rows off the UI thread until the dashboard accepts this job."""

    def __init__(self, history, info):
        self.history = history
        self.generation = info["generation"]
        self.metadata = info["metadata"].copy()
        self.pending = None
        self.observed = None

    def __del__(self):
        # A newer request can supersede a staged dashboard refresh.
        if self.pending is not None:
            self.pending.close()

    def stage(self, stamp, results, inputs):
        if self.pending is None:
            self.pending = SpooledTemporaryFile(max_size=4 << 20)
        payload = _encode((stamp, {key: dict(vars(item), stats={}, details=tuple(vars(d) for d in item.details))
                                   for key, item in results.items()}, inputs))
        self.pending.write(len(payload).to_bytes(8, "little"))
        self.pending.write(payload)

    def _rows(self):
        if self.pending:
            self.pending.seek(0)
            while size := self.pending.read(8):
                stamp, rows, inputs = _decode(self.pending.read(int.from_bytes(size, "little")))
                yield stamp, {key: ScreenResult(**dict(row, details=tuple(_RuleDetail(**d) for d in row["details"])))
                              for key, row in rows.items()}, "replay", inputs
        yield self.observed

    def commit(self):
        stats = next(iter(self.observed[1].values())).stats
        started = perf_counter()
        try:
            stats["history_written"] = self.history.append(self._rows(), metadata=self.metadata,
                                                           expected_generation=self.generation)
        finally:
            if self.pending:
                self.pending.close()
        stats["history_write_seconds"] = perf_counter() - started


def prepare_recording(research, plans, *, progress=None, **options):
    """Compute a batch and defer journaling until successful publication."""
    params = dict(provider=None, layer=None, pipeline_ids=None, as_of=None, research_mode="strict")
    params.update(options)
    plans, history, info, request, pipelines, source, latest = _prepare(research, plans, params)
    pending = _Recording(history, info)
    metadata = pending.metadata
    prior = metadata.get("last_closes", {})
    windows = _gaps(research, plans, prior, request, pipelines, source, latest)
    work = {}
    if windows:
        subset = [p for p in plans if p.id in windows]
        gap_options = {k: v for k, v in params.items() if k != "as_of"}
        if params["pipeline_ids"]:
            gap_options["pipeline_ids"] = {tf: pipelines[tf] for p in subset for tf in p.lookbacks}
        begin = min(lower for lower, _ in windows.values())
        end = max(upper for _, upper in windows.values())
        for stamp, results, _, inputs in _range(research, subset, begin, end, gap_options, None, work):
            due = {k: v for k, v in results.items() if windows[k][0] <= stamp <= windows[k][1]}
            if due:
                pending.stage(stamp, due, {k: inputs[k] for k in due})
        _evidence(metadata, work)

    captured = {}

    def capture(stamp, plan, observations):
        captured[plan.id] = _inputs(observations)

    results = run_batch(research, plans, progress=progress, inputs=capture, **params)
    primary = next(iter(results.values()))
    stats = primary.stats
    if any(prior.get(k) and (not item.closed_at or item.closed_at < prior[k]) for k, item in results.items()):
        raise ResearchError("Recording cannot move backwards. Run historical screening for an earlier cutoff.")
    _evidence(metadata, stats, extending=bool(windows))
    for k, value in work.items():
        if isinstance(value, (int, float)):
            stats[k] = stats.get(k, 0) + value
        elif isinstance(value, list):
            stats[k] = sorted(set(stats.get(k, ())) | set(value))
    stats.update(history_id=history.history_id, history_written=0)
    metadata["last_closes"] = {**prior, **{k: result.closed_at for k, result in results.items() if result.closed_at}}
    pending.observed = primary.as_of, results, "observed", captured
    return results, pending
