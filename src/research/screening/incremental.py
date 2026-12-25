"""In-memory, transactionally published screen checkpoints. No future market rows."""

from bisect import bisect_right
from dataclasses import dataclass, field, replace
from datetime import datetime
import json
from time import perf_counter

import numpy as np
import polars as pl

from data_pipeline import DataQuery
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.storage.verification import SourceVerification

from ..errors import ResearchError
from ..multi_timeframe import validate_feed_basis
from ..processed import AdjustmentValidation
from . import persistence
from .market import extends, prepare_delta, selection
from .prefix import extend as _extend_digest
from .stream import AlphaStream


@dataclass(frozen=True)
class _History:
    proof: frozenset | None
    digest: object
    size: int
    price: float
    stream: AlphaStream
    closes: tuple
    observed: np.ndarray
    values: dict
    identities: dict
    restored: bool = False

    def matches(self, frame, available, observed):
        """A merge or replacement can have an unchanged historical prefix."""
        return self.size <= frame.height and self.digest.matches(frame, available, observed)

    def bindings(self, graph):
        """Alias changes and removal of a screen do not change a calculation."""
        if self.identities == graph.identities:
            return graph.names
        previous = {identity: name for name, identity in self.identities.items()}
        return {key: previous[node] for key, node in graph.identities.items() if node in previous}

    def missing(self, graph):
        bindings = self.bindings(graph)
        return {a for a, n in graph.depths.items() if a not in bindings
                or len(self.values[bindings[a]]) < min(n, self.size)}

    def project(self, data, symbol, tf, stamps, counts, bindings):
        for stamp in stamps:
            i = bisect_right(self.closes, stamp) - 1
            if i < 0 or self.closes[i] != stamp or not self.observed[i]:
                continue
            row = data.histories[symbol, tf, stamp] = {}
            for name, count in counts.items():
                values = self.values[bindings[name]]
                # Each alpha retains its own requested history depth.
                end = max(0, len(values) + i + 1 - len(self.closes))
                row[name] = tuple(values[max(0, end - count):end])


@dataclass
class _Checkpoint:
    key: tuple
    cutoff: datetime
    histories: dict = field(default_factory=dict)
    revisions: dict = field(default_factory=dict, repr=False)
    bases: dict = field(default_factory=dict)
    recipes: dict = field(default_factory=dict)
    rules: dict = field(default_factory=dict)
    feeds: dict = field(default_factory=dict)
    dirty: set = field(default_factory=set)


def definition_key(plan):
    return json.dumps([plan.id, plan.version, plan.timeframe, plan.fingerprints,
                       plan.factors, plan.rules, plan.show], sort_keys=True)


class Refresh:
    """Stage only new state. A failed calculation never advances the checkpoint."""

    def __init__(self, research, plan, stats):
        self.research, self.plan, self.stats = research, plan, stats
        simulation = getattr(research, "simulation", None) is not None
        self.slot = ("batch", simulation)
        self.before = None
        self.after = None
        self.basis = None
        self.fallbacks = set()
        self.projection_span = 0

    def begin(self, data, selections, source):
        self.store = persistence.open_store(self.research, self.stats)
        simulation = getattr(self.research, "simulation", None)
        key = (str(self.research.pipeline.store.data_dir), data.simulation_id,
               simulation.start if simulation else None, source)
        old = self.research._screen_cache.get(self.slot)
        self._start(data, old, key)
        self.after.recipes = {key: value for key, value in self.after.recipes.items() if key in selections.values()}
        if self.before:
            # A temporarily disabled screen may own the only use of a feed.
            # Hold its last checkpoint dormant until the feed is requested.
            self.after.feeds = {slot: replace(feed, dirty=set()) for slot, feed in self.before.feeds.items()}
        self.verification = SourceVerification(self.before.revisions if self.before else {})

    def _start(self, data, old, key):
        self.after = _Checkpoint(key, data.as_of)
        if old is not None and old.key == key and old.cutoff <= data.as_of:
            self.before = old
            # At the start of a new session a slower intraday clock may
            # temporarily have no decision. Keep its tail for the first close,
            # but reverify the source before it is ever projected again.
            wanted = set(data.symbols)
            self.after.histories = {k: v for k, v in old.histories.items() if k[0] in wanted}
            self.after.bases = old.bases.copy()
            self.after.recipes = {key: replace(value) for key, value in old.recipes.items()}

    def feed(self, data, graph, slot, key, end):
        """Stage a batch's native graph under the same verification and commit."""
        child = Refresh(self.research, graph, self.stats)
        child.verification, child.fallbacks = self.verification, self.fallbacks
        old = self.before and self.before.feeds.get(slot)
        if old is not None and old.key != key:
            old = None
        if self.store and end:
            tf = graph.timeframe
            missing = (tuple(s for s in data.symbols if (s, tf) not in old.histories)
                       if old else data.symbols)
            if missing:
                cached = persistence.restore_feed(self.store, self.after.key, slot, key,
                                                  replace(data, symbols=missing), end, graph, self.stats)
                if old is None:
                    old = cached
                elif cached and old.bases == cached.bases:
                    old = replace(old, histories=old.histories | cached.histories)
        child._start(data, old, key)
        # Two timeframes can use the same large, immutable adjustment
        # snapshot. Share its validated recipe, never per-ticker coverage.
        pipeline_id = key[0]
        if pipeline_id:
            recipe = child.after.recipes.get(pipeline_id)
            if recipe and pipeline_id not in self.after.recipes:
                self.after.recipes[pipeline_id] = recipe
            child.after.recipes = {pipeline_id: self.receipts(pipeline_id)}
        self.after.feeds[slot] = child.after
        return child

    def basis_for(self, tf, manifest):
        if self.basis is not None:
            validate_feed_basis(self.basis, manifest, self.plan.timeframe, tf)
        self.basis = self.after.bases[tf] = {k: manifest.get(k) for k in
            ("price_basis", "corporate_action_adjustment", "price_transformations")}

    def receipts(self, pipeline_id):
        # Only immutable processors verified by the shared backtest validator
        # populate this cache. Calendar grids and source coverage are per call.
        if pipeline_id not in self.after.recipes:
            self.after.recipes[pipeline_id] = AdjustmentValidation()
        return self.after.recipes[pipeline_id]

    def verify(self, tf, end, batch, *, provider, layer, pipeline_id):
        query = DataQuery(timeframe=tf, end=end, provider=provider, layer=layer, pipeline_id=pipeline_id)
        started = perf_counter()
        selected = selection(self.research.pipeline, query, batch, self.verification)
        self.stats["verification_seconds"] += perf_counter() - started
        if "source_proof" in self.stats:
            proof = selected[0]
            if proof is None:
                # Larger groups retry in isolation. Only a failed single
                # revision makes the archive's proof incomplete.
                if len(batch) == 1:
                    self.stats["unverified"] = True
            elif end == self.stats["proof_ends"][tf]:
                self.stats["source_proof"][tf].update(proof)
        return selected

    def windows(self, data, tf, end, batch, stamps, counts, *, research_mode, verified=None, **source):
        """Project unchanged feeds, read new closes, and isolate unproven prefixes."""
        proof, sources = verified if verified is not None else self.verify(tf, end, batch, **source)
        if proof is None:
            # Isolate a bad file so unrelated warm tickers keep their range
            # reads. The ordinary preflight generates the original diagnostic.
            if len(batch) == 1:
                yield batch, None, {}
            else:
                middle = len(batch) // 2
                for part in (batch[:middle], batch[middle:]):
                    yield from self.windows(data, tf, end, part, stamps, counts,
                                            research_mode=research_mode, **source)
            return
        append, full = {}, []
        for symbol in batch:
            self.after.histories.pop((symbol, tf), None)
            old = self.before and self.before.histories.get((symbol, tf))
            if (old is None or end < old.closes[-1]
                    or not extends(old.proof, proof.get(symbol), old.closes[-1])
                    or old.missing(self.plan) or len(old.closes) < min(old.size, self.plan.depth)):
                full.append(symbol)
            elif old.closes[-1] == end:
                self.basis_for(tf, self.before.bases[tf])
                self._keep(data, symbol, tf, old, stamps, counts, old.size)
            else:
                append.setdefault(old.closes[-1], {})[symbol] = sources[symbol]
        for start, revisions in append.items():
            try:
                delta = prepare_delta(self.research.pipeline, tf, start, end, revisions, self.before.histories,
                                      self.before.bases[tf], self.receipts(source["pipeline_id"]),
                                      research_mode, self.stats)
            except (DataPipelineError, ResearchError, OSError, ValueError, pl.exceptions.PolarsError):
                # Full preflight owns diagnostics for invalid or ambiguous data.
                full.extend(revisions)
            else:
                yield tuple(revisions), delta, proof
        if full:
            yield tuple(sorted(full)), None, proof

    def _keep(self, data, symbol, tf, history, stamps, counts, reused, *, new_outputs=0, replayed=0,
              backfilled=(), repeated=0):
        previous = self.before and self.before.histories.get((symbol, tf))
        if history is not previous:
            self.after.dirty.add((symbol, tf))
        if reused and previous.restored:
            self.stats["restored_feeds"] += 1
            self.stats["restored_alphas"] += len(self.plan.identities) - len(backfilled)
            if history.restored:
                history = replace(history, restored=False)
        self.after.histories[symbol, tf] = history
        bindings = history.bindings(self.plan)
        history.project(data, symbol, tf, stamps, counts, bindings)
        self.stats["reused_bars"] += reused
        self.stats["new_bars"] += history.size - reused
        self.stats["new_alpha_outputs"] += new_outputs
        self.stats["replayed_alpha_outputs"] += replayed
        total = history.stream.output_count
        if len(history.identities) != len(bindings):
            total = sum(history.stream._counts[name] for name in bindings.values())
        # A series initialized on the prefix can immediately replay the same
        # values on advance. Count both operations, subtract each output once.
        self.stats["reused_alpha_outputs"] += total - new_outputs - replayed + repeated

    def _backfill(self, old, frame, available, observed, bars, calculator, tf):
        """Warm missing nodes on a verified prefix. Retain unaffected carries."""
        graph = self.plan
        bindings = old.bindings(graph)
        needed = old.missing(graph)
        # A new derived alpha may require an input's entire series. A cached
        # full series can seed it directly. Otherwise include just that input
        # and its missing ancestors in the backfill.
        supplied = {}
        for alias in reversed(graph.identities):
            if alias not in needed:
                continue
            for name in calculator.dependencies[alias]:
                if name in bindings and len(old.values[bindings[name]]) == old.size:
                    supplied[name] = old.values[bindings[name]]
                else:
                    needed.add(name)
        n = old.size
        worker = AlphaStream(calculator, tf, only=needed)
        points = worker.advance(frame.head(n), available[:n], supplied=supplied)
        stream = AlphaStream(calculator, tf)
        identities = graph.identities.copy()
        # Park unused nodes at this close. An advance only adopts nodes of
        # the active graph, so disabled callbacks cannot run in the background.
        used = set(bindings.values())
        for name, identity in old.identities.items():
            if name not in used and name not in identities:
                bindings[name] = name
                identities[name] = identity
        stream.adopt(old.stream, bindings)
        stream.adopt(worker, graph.names)
        values = {a: old.values[name] for a, name in bindings.items()}
        values.update({a: points[a][-graph.depths[a]:].copy() for a in needed})
        start = max(0, n - max(graph.depth, len(old.closes)))
        patched = replace(old, stream=stream, identities=identities, values=values,
                          closes=tuple(b.close for b in bars[start:n]), observed=observed[start:n].copy())
        new = sum(worker._counts[name] for name in needed if name not in bindings)
        self.stats["backfilled_alpha_outputs"] += worker.output_count
        return patched, new, worker.output_count - new, needed

    def _resume(self, old, calculator, tf):
        stream = old.stream
        if stream.calculator is not None and stream.calculator.strategy.identities == self.plan.identities:
            return stream.fork(calculator)
        active = AlphaStream(calculator, tf)
        active.adopt(stream, old.bindings(self.plan))
        return active

    def reduce(self, data, feed, tf, stamps, counts, calculator, append, proof):
        self.basis_for(tf, feed.manifest)
        for symbol, reason in feed.manifest.get("skipped_tickers", {}).items():
            data.issues[symbol, tf] = reason
        for symbol, frame in feed.frames.items():
            bars = feed.bars[symbol]
            available, observed = feed.availability[symbol], feed.observed[symbol]
            old = self.before and self.before.histories.get((symbol, tf))
            new_outputs = replayed = 0
            backfilled = ()
            if append:
                offset = 0
            elif old and old.matches(frame, available, observed):
                offset = old.size
                if old.missing(self.plan) or len(old.closes) < min(old.size, self.plan.depth):
                    try:
                        old, new_outputs, replayed, backfilled = self._backfill(
                            old, frame, available, observed, bars, calculator, tf)
                    except Exception as exc:
                        raise ValueError(f"{symbol} · {tf}: {exc}") from exc
            else:
                old, offset = None, 0
            # Retain missing and stale slots as unobserved. They still
            # reset or contribute to history at subsequent closes.
            stop = len(bars)
            if stop == offset:
                if old:
                    unchanged = old if old.proof == proof.get(symbol) else replace(old, proof=proof.get(symbol))
                    self._keep(data, symbol, tf, unchanged, stamps, counts, old.size,
                               new_outputs=new_outputs, replayed=replayed, backfilled=backfilled)
                continue
            chunk = frame.slice(offset, stop - offset)
            valid, real = available[offset:stop], observed[offset:stop]
            stream = self._resume(old, calculator, tf) if old else AlphaStream(calculator, tf)
            previous = sum(stream._counts[a] for a in self.plan.identities) if old else 0
            try:
                new = stream.advance(chunk, valid)
            except Exception as exc:
                raise ValueError(f"{symbol} · {tf}: {exc}") from exc
            self.fallbacks.update(stream.fallbacks)
            depth = self.plan.depth + self.projection_span

            def tail(prior, delta, length):
                if len(delta) >= length or prior is None:
                    return delta[-length:].copy()
                return np.concatenate((prior[len(delta) - length:], delta))

            bindings = old.bindings(self.plan) if old else {}
            values = {a: tail(old.values[bindings[a]] if old else None, points,
                              self.plan.depths[a] + self.projection_span)
                      for a, points in new.items()}
            closes = (old.closes if old else ()) + tuple(b.close for b in bars[max(offset, stop - depth):stop])
            reused = old.size if old else 0
            history = _History(proof.get(symbol), _extend_digest(old.digest if old else None, chunk, valid, real),
                               reused + chunk.height, chunk["close"][-1], stream, closes[-depth:],
                               tail(old.observed if old else None, real, depth), values, self.plan.identities)
            project = stamps
            if self.projection_span:
                # Project the entire replay window before trimming this
                # symbol's outputs to the standard V4 checkpoint budget.
                history.project(data, symbol, tf, stamps, counts, self.plan.names)
                project = ()
                depth = self.plan.depth
                history = replace(history, closes=history.closes[-depth:], observed=history.observed[-depth:].copy(),
                                  values={a: v[-self.plan.depths[a]:].copy() for a, v in values.items()})
            self._keep(data, symbol, tf, history, project, counts, reused,
                       new_outputs=new_outputs + stream.output_count - previous,
                       replayed=replayed + stream.replayed_outputs, backfilled=backfilled,
                       repeated=sum(stream.replays.get(a, 0) for a in backfilled))

    def select(self, key, universe, evaluate):
        # A rank or callback sees the entire eligible cohort. Reuse its answer
        # only if the clock, membership and every declared input are unchanged.
        old = self.after.rules.get(key) or (self.before and self.before.rules.get(key))
        if old and old[0] == universe:
            selected = old[1]
            self.stats["reused_rules"] += 1
        else:
            selected = evaluate()
        self.after.rules[key] = universe, selected
        return selected

    def publish(self):
        self.stats["fallbacks"] = sorted(self.fallbacks)
        self.after.revisions = self.verification.verified
        self.stats["verified_files"] = len(self.after.revisions)
        self.stats["reused_schemas"] = sum(self.verification.schema_verified(row.item)
                                           for row in self.after.revisions.values())
        for checkpoint in (self.after, *self.after.feeds.values()):
            checkpoint.recipes = {
                key: AdjustmentValidation(r.text, r.pipeline_id, r.registry, r.specs, r.processors,
                                          adjustment_digest=r.adjustment_digest)
                for key, r in checkpoint.recipes.items() if r.processors or r.adjustment_digest
            }
        persistence.publish(self.store, self.before, self.after, self.stats)
        self.research._screen_cache[self.slot] = self.after
