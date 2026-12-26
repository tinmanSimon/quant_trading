"""Plan completed observations, then reduce verified feeds to native alpha histories."""

from bisect import bisect_right
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import batched
from operator import attrgetter
from time import perf_counter

import numpy as np

from data_pipeline import DataQuery
from data_pipeline.storage.recipes import recipe_session

from ..datasets import NoUsableHistory, normalize_tickers, prepare_snapshot, resolve_histories
from ..errors import PreflightError, ResearchError
from ..factors.registry import WindowWork
from ..instruments import Instrument, expected_bars
from ..modes import validate_research_mode
from ..multi_timeframe import _feed_pipelines, validate_feed_basis
from ..processed import AdjustmentValidation
from ..progress import report_progress
from ..snapshot_cache import SnapshotCache
from ..strategies.rules import FactorCalculator
from .market import day_grid, local_series


_BATCH_SIZE = 128
_SHORT_ADVANCE_BARS = 16


@dataclass
class Observations:
    symbols: tuple[str, ...]
    as_of: datetime
    simulation_id: str | None
    closed_at: datetime | None = None
    closes: dict[str, tuple[datetime, ...]] = field(default_factory=dict)
    histories: dict[tuple[str, str, datetime], dict[str, tuple[float, ...]]] = field(default_factory=dict)
    issues: dict[tuple[str, str], str] = field(default_factory=dict)

    def at(self, timeframe, cutoff):
        """Use the last daily close, or an intraday bar from the decision session."""
        closes = self.closes.get(timeframe, ())
        if cutoff is None or not closes:
            return None
        index = bisect_right(closes, cutoff) - 1
        if index < 0 or (timeframe != "1d" and closes[index].date() != cutoff.date()):
            return None
        return closes[index]


def _schedule(data, plan, last_label, *, incremental):
    # Only the decision instants need a short calendar. Indicator histories are
    # read separately from each feed's first available observation.
    def completed(tf, end):
        if incremental:
            return tuple(b.close for b in day_grid(tf, end.date())
                         if b.timestamp < end and b.close <= data.as_of)
        bars = expected_bars(Instrument(data.symbols[0]), start=end - timedelta(days=14),
                             end=end, timeframe=tf)
        return tuple(b.close for b in bars if b.close <= data.as_of)

    end = min(data.as_of, last_label + timedelta(microseconds=1))
    data.closes[plan.timeframe] = completed(plan.timeframe, end)
    data.closed_at = data.closes[plan.timeframe][-1]
    for tf in plan.lookbacks:
        if tf != plan.timeframe:
            data.closes[tf] = completed(tf, data.closed_at)


def _requests(plan, data):
    """Project prerequisites at their consumers' closes, even for non-nested grids."""
    needs = {tf: set() for tf in plan.lookbacks}
    counts = dict.fromkeys(plan.show, 1)
    needs[plan.timeframe].add(data.closed_at)
    for alias in plan.show:
        tf = plan.timeframes[alias]
        needs[tf].add(data.at(tf, data.closed_at))
    decisions = {r["name"]: set() for r in plan.rules}
    for name in plan.terminals:
        decisions[name].add(data.closed_at)
    for rule in reversed(plan.ordered_rules):
        name, tf = rule["name"], rule["timeframe"]
        # A slower rule may not have closed yet this session. Keep the
        # declared history of its inputs even when only a display needs them.
        for alias in plan.rule_inputs[name]:
            count = rule["condition"].get("history", {}).get(alias, 1)
            counts[alias] = max(counts.get(alias, 0), count)
        for cutoff in decisions[name]:
            stamp = data.at(tf, cutoff)
            if stamp is None:
                continue
            needs[tf].add(stamp)
            for parent in rule["depends_on"]:
                decisions[parent].add(stamp)
            for alias in plan.rule_inputs[name]:
                source = plan.timeframes[alias]
                needs[source].add(data.at(source, stamp))
    for stamps in needs.values():
        stamps.discard(None)
    return needs, counts


def _reduce(data, feed, tf, stamps, counts, calculator, stats):
    aliases = [a for a, source in calculator.strategy.timeframes.items() if source == tf]
    for symbol, reason in feed.manifest.get("skipped_tickers", {}).items():
        data.issues[symbol, tf] = reason
    for symbol, frame in feed.frames.items():
        bars = feed.bars[symbol]
        indices = {}
        for stamp in stamps:
            i = bisect_right(bars, stamp, key=attrgetter("close")) - 1
            if i >= 0 and bars[i].close == stamp and feed.observed[symbol][i]:
                indices[i] = {}
                data.histories[symbol, tf, stamp] = indices[i]
        if not indices:
            continue
        stats["new_bars"] += frame.height
        # The file compiler topologically orders the dependencies. Each series
        # is evaluated once per symbol, including shared and display-only alphas.
        series = {}
        for alias in aliases:
            deps = calculator.dependencies.get(alias, ())
            if frame.height < calculator.strategy.observations[alias] or any(key not in series for key in deps):
                continue
            inputs = {key: series[key] for key in deps}
            try:
                values = calculator.values(frame, alias, feed.availability[symbol], inputs)
            except Exception as exc:
                raise ValueError(f"{symbol} · {alias} ({tf}): {exc}") from exc
            series[alias] = values
            stats["new_alpha_outputs"] += int(np.count_nonzero(np.isfinite(values)))
            if alias in counts:
                for index, history in indices.items():
                    # Copy only what's needed. A view would retain the full series.
                    end = index + 1
                    history[alias] = tuple(values[max(0, end - counts[alias]):end])


def market_request(research, required, *, tickers, provider, layer, pipeline_ids, as_of, research_mode):
    pipeline = research.pipeline
    simulation = getattr(research, "simulation", None)
    limit = simulation.now if simulation else datetime.now(UTC)
    latest_local = as_of is None and not simulation
    if as_of is None:
        as_of = limit
    if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
        raise ResearchError("as_of must be a timezone-aware datetime.")
    if as_of > limit:
        raise ResearchError("Screen cutoff exceeds the simulation clock." if simulation
                            else "as_of cannot be in the future.")
    as_of = as_of.astimezone(UTC)
    if provider is None:
        provider = simulation.provider if simulation else "yahoo"
    if layer is None:
        layer = simulation.layer if simulation else "raw"
    provider = DataQuery(provider=provider, layer=layer).provider
    validate_research_mode(research_mode, layer=layer)
    symbols = normalize_tickers(tickers, provider=provider, start=as_of - timedelta(days=1),
                                end=as_of, timeframe=next(iter(required)))
    if simulation:
        pipeline.check_selection(layer, provider, symbols)
    selections = _feed_pipelines(layer, required, None, pipeline_ids)
    if layer == "processed" and pipeline_ids is None:
        raise ResearchError("Choose a processed pipeline in pipeline_ids for each required timeframe.")
    instruments = research.instruments
    if not simulation and layer == "processed":
        symbols, instruments = resolve_histories(
            pipeline, symbols, provider=provider, pipeline_id=next(iter(selections.values())),
            start=as_of, end=as_of + timedelta(microseconds=1), instruments=instruments,
        )
    if any(s in instruments and instruments[s].calendar != "XNYS" for s in symbols):
        raise ResearchError("Screens require the XNYS regular session calendar.")
    data = Observations(tuple(sorted(symbols)), as_of, simulation.run_id if simulation else None)
    source = dict(provider=provider, layer=layer, research_mode=research_mode)
    return data, selections, source, latest_local


@contextmanager
def catalog_session(research, data, selections, source, verification):
    pipeline = research.pipeline
    wanted = set(data.symbols)
    catalog = {}

    def series(tf):
        if tf not in catalog:
            query = DataQuery(layer=source["layer"], timeframe=tf, provider=source["provider"],
                              pipeline_id=selections[tf], end=data.as_of)
            catalog[tf] = (pipeline.choices(query, tickers=wanted) if data.simulation_id is not None
                           else local_series(pipeline, query, wanted, verification))
        return catalog[tf]

    # Hold a single bounded catalog view across proof and materialization.
    # Large jobs release it between batches, like backtest preflight.
    single_batch = verification is not None and len(data.symbols) <= _BATCH_SIZE
    with recipe_session(), pipeline.read_session() if single_batch else nullcontext():
        yield series


def schedule(data, plan, primary, latest_local, incremental):
    if not primary:
        return {}, {}
    _schedule(data, plan, max(i.last_timestamp for i in primary) if latest_local else data.as_of,
              incremental=incremental)
    if not any(i.first_timestamp < data.closed_at for i in primary):
        data.closed_at = None
        return {}, {}
    return _requests(plan, data)


def prepare_observations(research, plan, *, progress, refresh, stats, **options):
    data, selections, source, latest_local = market_request(research, plan.lookbacks, **options)
    if refresh:
        refresh.begin(data, selections, source)
    verification = refresh.verification if refresh else None
    with catalog_session(research, data, selections, source, verification) as series:
        needs, counts = schedule(data, plan, series(plan.timeframe), latest_local, refresh is not None)
        if not needs:
            return data
        bounds = {}
        for tf, stamps in needs.items():
            if not stamps:
                continue
            items = series(tf)
            if items:
                first, end = min(i.first_timestamp for i in items), max(stamps)
                if first < end:
                    bounds[tf] = first, end
        _load(research, plan, data, bounds, needs, counts, selections, progress, refresh, stats, **source)
    return data


def _verification_batch_size(refresh, data, tf, end):
    if not refresh or not refresh.before:
        return _BATCH_SIZE
    # Amortize catalog queries for short advances over pinned inputs. Size
    # by completed native bars, independent of the simulation's step unit.
    # Keep shorter lock spans for large jumps or substantial backfills.
    regular = 4 * _BATCH_SIZE
    if data.simulation_id is None or len(data.symbols) <= regular:
        return regular
    closes = [bar.close for bar in day_grid(tf, end.date()) if bar.close <= end]
    recent = set(closes[-(_SHORT_ADVANCE_BARS + 1):])
    rebuilds = 0
    for symbol in data.symbols:
        old = refresh.before.histories.get((symbol, tf))
        if old is None or old.closes[-1] not in recent or old.missing(refresh.plan):
            rebuilds += 1
            if rebuilds > _BATCH_SIZE:
                return regular
    return 16 * _BATCH_SIZE


def _load(research, plan, data, bounds, needs, counts, selections, progress, refresh, stats,
          *, calculator_factory=FactorCalculator, **source):
    """Bound peak memory to one batch of a single timeframe, then rank globally."""
    work = WindowWork(adaptive=refresh is not None)
    calculator = calculator_factory(plan, window_work=work)
    receipts = AdjustmentValidation()
    size = len(data.symbols)
    # A snapshot holds one universe per timeframe. Never overwrite it with
    # individual batches, or reuse active data in a pinned simulation.
    cache = (SnapshotCache(research.runs_dir / "screening")
             if data.simulation_id is None and size <= _BATCH_SIZE else None)
    basis = None

    def load_batch(tf, batch, completed, verified):
        nonlocal basis
        first, end = bounds[tf]
        if refresh:
            windows = refresh.windows(data, tf, end, batch, needs[tf], counts,
                                      research_mode=source["research_mode"], verified=verified,
                                      provider=source["provider"], layer=source["layer"],
                                      pipeline_id=selections[tf])
        else:
            windows = [(batch, None, None)]

        def notify(event):
            report_progress(progress, "screening", total=len(plan.lookbacks) * size,
                            completed=completed + event.completed, symbol=event.symbol, unit="ticker intervals")

        for group, feed, proof in windows:
            append = feed is not None
            try:
                if not append:
                    stats["full_feeds"] += len(group)
                    feed = prepare_snapshot(
                        research.pipeline, tickers=group, start=first, end=end, timeframe=tf, lookback=0,
                        instruments=research.instruments, as_of=data.as_of, pipeline_id=selections[tf],
                        signal_feed=True, skip_problematic_tickers=True, trade_valid_stretches=True,
                        feed_validation=refresh.receipts(selections[tf]) if refresh else receipts,
                        snapshot_cache=cache if group == batch else None,
                        progress=notify if progress else None, **source)
                    # Full snapshots include a placeholder for each missing
                    # slot. Count the price rows accepted by preflight separately.
                    stats["loaded_bars"] += sum(int(mask.sum()) for mask in feed.availability.values())
            except (NoUsableHistory, PreflightError) as exc:
                if group != batch:
                    # All healthy tickers may already be accounted for by a
                    # cached group. Preserve V1's per-ticker skip explanations.
                    for symbol, reason in exc.skipped_tickers.items():
                        data.issues[symbol, tf] = reason
                elif isinstance(exc, PreflightError):
                    for issue in exc.report.issues:
                        data.issues[issue.ticker, tf] = issue.message
                continue
            finally:
                completed += len(group)
            stats["prepared_bars"] += sum(frame.height for frame in feed.frames.values())
            started = perf_counter()
            if refresh:
                refresh.reduce(data, feed, tf, needs[tf], counts, calculator, append, proof)
            else:
                if basis is None:
                    basis = {k: feed.manifest.get(k) for k in
                             ("price_basis", "corporate_action_adjustment", "price_transformations")}
                else:
                    validate_feed_basis(basis, feed.manifest, plan.timeframe, tf)
                _reduce(data, feed, tf, needs[tf], counts, calculator, stats)
            stats["alpha_seconds"] += perf_counter() - started
            del feed

    # Amortize catalog setup for verified advances. Keep the price and
    # alpha batches bounded, including when a correction needs preflight.
    for number, tf in enumerate(bounds):
        lock_size = _verification_batch_size(refresh, data, tf, bounds[tf][1])
        completed = number * size
        for group in batched(data.symbols, lock_size):
            with research.pipeline.read_session() if refresh and size > _BATCH_SIZE else nullcontext():
                verified = None
                if len(group) > _BATCH_SIZE:
                    verified = refresh.verify(tf, bounds[tf][1], group, provider=source["provider"],
                                              layer=source["layer"], pipeline_id=selections[tf])
                    if verified[0] is None:
                        # Reverify smaller groups to isolate a broken source.
                        verified = None
                for batch in batched(group, _BATCH_SIZE):
                    # Projection and delta reads bypass prepare_snapshot's
                    # per-ticker progress notifications.
                    if progress and refresh and refresh.before:
                        report_progress(progress, "screening", total=len(plan.lookbacks) * size,
                                        completed=completed, unit="ticker intervals")
                    load_batch(tf, batch, completed, verified)
                    completed += len(batch)
    stats["batched_windows"] += work.batched
    stats["scalar_windows"] += work.individual
    return refresh.basis if refresh else basis
