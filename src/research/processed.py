"""Verify processed provenance and the availability of derived price bars."""

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from hashlib import sha256
import json
from operator import attrgetter

import polars as pl

from data_pipeline import DataPipeline
from data_pipeline.processing import (
    DataContract, Pipeline, Processor, ProcessorRegistry, ResampleRegularHours1h, ResampleRegularHours4h,
)
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.processing.processors.price_adjustment.processor import AdjustmentTiming
from data_pipeline.processing.processors.suspensions import ExcludeTradingSuspensions
from data_pipeline.storage.models import StoredDataset
from data_pipeline.security_master import adjustment_master_id, raw_master_id

from .errors import ResearchError
from .instruments import ExpectedBar
from .lineage import parent_timestamps, validation_source
from .modes import ADJUSTED_PRICE_BASIS, TRANSFORMED_ADJUSTED_PRICE_BASIS, validate_research_mode
from .timeframes import bar_duration


@dataclass
class AdjustmentValidation:
    """Reuse the current feed's built-in recipe across tickers in one preflight.

    Feeds run sequentially. Keep only one large action snapshot and schedule
    here, and never cache the result of a particular file's validation.
    """

    text: str = ""
    pipeline_id: str = ""
    registry: ProcessorRegistry | None = None
    specs: list | None = None
    processors: tuple[Processor | AdjustmentTiming, ...] = ()
    grid: tuple[ExpectedBar, ...] = ()
    quarters: tuple[tuple[datetime, ...], ...] = ()
    raw_grid: tuple[ExpectedBar, ...] = ()
    raw_duration: timedelta | None = None
    expected: frozenset[datetime] = frozenset()
    adjustment_digest: bytes | None = None

    def timing_digest(self):
        """Only the exact one-step built-in may resume without its full event snapshot."""
        if not self.processors:
            return self.adjustment_digest
        if len(self.processors) == 1:
            step = self.processors[0]
            if type(step) is AdjustCorporateActions:
                step = step.timing
            if type(step) is AdjustmentTiming:
                return sha256(step.adjustment_json.encode()).digest()
        return None


@dataclass(frozen=True)
class SourceCoverage:
    """Output labels, verified against this revision's pinned inputs."""

    fillable: frozenset[datetime] = frozenset()
    partial: frozenset[datetime] = frozenset()
    stale_closes: frozenset[datetime] = frozenset()


def _load_processors(item, registry, cache):
    if (cache is not None and cache.registry is registry and cache.pipeline_id == item.pipeline_id
            and cache.text == item.processors_json):
        return cache.specs, cache.processors
    # A screen can restore the contract of an exact, previously validated
    # adjustment pipeline. Bind it to fresh recipe bytes and output metadata.
    # All per-revision, calendar, registry and raw parent checks still run.
    if (cache is not None and cache.adjustment_digest and cache.pipeline_id == item.pipeline_id
            and item.adjustment_json and sha256(item.adjustment_json.encode()).digest() == cache.adjustment_digest
            and sha256(item.processors_json.encode()).hexdigest() == item.pipeline_id):
        specs = json.loads(item.processors_json)
        if (len(specs) == 1 and specs[0]["name"] == AdjustCorporateActions.name
                and specs[0]["version"] == AdjustCorporateActions.version):
            registry.definition(AdjustCorporateActions.name, AdjustCorporateActions.version)
            cache.registry, cache.text, cache.specs = registry, item.processors_json, specs
            cache.processors = (AdjustmentTiming(item.adjustment_json),)
            return specs, cache.processors
    configured = registry.load(item.processors_json)
    specs = configured.identities
    if not specs or configured.fingerprint != item.pipeline_id:
        raise ResearchError("Processed pipeline fingerprint does not match its effective processor configuration.")
    # Automatic adjustment can follow resampling. Cache both orders without
    # reordering steps or sharing custom processors that may have mutable state.
    # Registry.load already constructed these exact frozen built-ins and
    # checked their config. Avoid parsing the entire action snapshot twice.
    processors = (configured.verified_processors()
                  if type(configured) is Pipeline and configured.canonical_json == item.processors_json else ())
    if tuple(map(type, processors)) not in (
        (AdjustCorporateActions,), (ResampleRegularHours1h,), (ResampleRegularHours4h,),
        (AdjustCorporateActions, ExcludeTradingSuspensions),
        (AdjustCorporateActions, ExcludeTradingSuspensions, ResampleRegularHours1h),
        (AdjustCorporateActions, ExcludeTradingSuspensions, ResampleRegularHours4h),
        (AdjustCorporateActions, ResampleRegularHours1h),
        (AdjustCorporateActions, ResampleRegularHours4h),
        (ResampleRegularHours1h, AdjustCorporateActions),
        (ResampleRegularHours4h, AdjustCorporateActions),
    ):
        processors = tuple(registry.create(s["name"], s["version"], s["config"]) for s in specs)
        return specs, processors
    if cache is not None:
        cache.registry = registry
        cache.pipeline_id = item.pipeline_id
        cache.text = item.processors_json
        cache.specs = specs
        cache.processors = processors
    return specs, processors


def validate_processed_source(
    pipeline: DataPipeline,
    item: StoredDataset,
    *,
    pipeline_id: str,
    registry,
    bars: tuple[ExpectedBar, ...],
    parent_cache: dict,
    research_mode: str = "strict",
    adjustment_cache: AdjustmentValidation | None = None,
    fillable_timestamps: frozenset[datetime] = frozenset(),
    unavailable_timestamps: frozenset[datetime] = frozenset(),
    trade_valid_stretches: bool = False,
    signal_feed: bool = False,
) -> tuple[list[dict], list[StoredDataset], str, SourceCoverage]:
    """Validate exact registered semantics without rerunning a transformation.

    ``causal`` is the processor author's explicit guarantee that output values
    require no observations beyond the output bar's completion. It defaults to
    false. Each processor also owns validation of its output's availability
    against the execution calendar; transformations that change timeframe need
    an explicit implementation of that calendar validation hook. Adjusted-price
    research makes a narrow exception for the built-in retrospective corporate
    action adjustment; it does not grant that processor a causality guarantee.

    Native fills require an isolated hole in both layers. In stretch mode,
    verify that the resampler retained exactly the expected intervals before
    accepting any gaps or using partial signal history.
    """
    validate_research_mode(research_mode, layer="processed")
    if item.layer != "processed" or not item.active or item.pipeline_id != pipeline_id:
        raise ResearchError("Processed revision does not match the selected active pipeline.")
    checked = validation_source(pipeline, item)
    specs, processors = _load_processors(checked, registry, adjustment_cache)
    if not item.parent_ids or len(set(item.parent_ids)) != len(item.parent_ids):
        raise ResearchError("Processed revision requires distinct, exact raw parent revisions.")

    parents = []
    for parent_id in item.parent_ids:
        if parent_id not in parent_cache:
            parent, stamps = parent_timestamps(pipeline, item.dataset_id, parent_id)
            if parent.layer != "raw":
                raise ResearchError("Processed lineage must point to raw source revisions.")
            # Verify the immutable source checksum, even when the parent is
            # historical. Never replace a selected parent with an active query.
            parent_cache[parent_id] = (parent, stamps)
        parents.append(parent_cache[parent_id][0])
    identities = {(parent.request.dataset, parent.request.provider,
                   parent.request.symbol, parent.contract) for parent in parents}
    if len(identities) != 1:
        raise ResearchError("Processed parents have incompatible instrument or source contracts.")
    dataset, provider, symbol, contract = next(iter(identities))
    if (dataset, provider, symbol) != (item.request.dataset, item.request.provider, item.request.symbol):
        raise ResearchError("Processed output instrument does not match its raw source lineage.")
    if checked.adjustment_json and provider == "massive":
        master_id = adjustment_master_id(checked.adjustment_json)
        if any(raw_master_id(parent) != master_id for parent in parents):
            raise ResearchError("Processed adjustment and raw prices use different security histories.")

    price_basis = "vendor_unadjusted"
    adjustment_json = None
    other_price_transformation = False
    native = True
    first = bisect_left(bars, item.first_timestamp, key=attrgetter("timestamp"))
    end = bisect_right(bars, item.last_timestamp, key=attrgetter("timestamp"))
    selected_bars = bars[first:end]
    for spec, processor in zip(specs, processors, strict=True):
        definition = registry.definition(spec["name"], spec["version"])
        built_in_adjustment = (
            type(processor) in (AdjustCorporateActions, AdjustmentTiming)
            and spec["name"] == "adjust_corporate_actions" and spec["version"] == "1"
        )
        if not definition.causal and not (research_mode == "adjusted_price" and built_in_adjustment):
            hint = (" Select Adjusted-price research mode to use this retrospective adjustment."
                    if built_in_adjustment else "")
            raise ResearchError(
                f"Processor {spec['name']!r} version {spec['version']!r} has no declared causality guarantee for backtesting.{hint}"
            )
        if definition.price_basis == "transformed":
            price_basis = "processed_transformed_prices"
            other_price_transformation = other_price_transformation or not built_in_adjustment
        elif definition.price_basis != "preserve":
            raise ResearchError(f"Processor {spec['name']!r} has an unsupported execution price basis.")
        output_contract = getattr(processor, "output_contract", None)
        if not callable(output_contract):
            raise ResearchError(f"Processor {spec['name']!r} must declare its output contract for backtesting.")
        next_contract = output_contract(contract)
        if not isinstance(next_contract, DataContract):
            raise ResearchError("Processor output contract is invalid.")
        if next_contract.timeframe != contract.timeframe:
            # A resampled intermediate bar cannot certify a native gap.
            native = False
            fillable_timestamps = frozenset()
        if built_in_adjustment:
            adjustment_json = next_contract.adjustment_json
        if adjustment_json is not None and next_contract.adjustment_json != adjustment_json:
            raise ResearchError("Processors must preserve the pinned corporate-action adjustment metadata.")
        calendar_validator = getattr(processor, "validate_backtest_calendar", None)
        if not callable(calendar_validator):
            raise ResearchError(f"Processor {spec['name']!r} must declare its backtest calendar validation.")
        calendar_validator(selected_bars, input_contract=contract, output_contract=next_contract)
        contract = next_contract
    if contract != checked.contract:
        raise ResearchError("Processed output timeframe/contract does not match its processor pipeline.")
    # Reconstruct the exact input slots of the built-in suspension filter.
    # A print inside an order cannot make a trading interval complete, and
    # the excluded time must never qualify for an isolated synthetic fill.
    suspensions = tuple(order for p in processors if type(p) is ExcludeTradingSuspensions
                        for order in p.orders if order.security_id == symbol)
    steps = [p for p in processors
             if type(p) not in (AdjustCorporateActions, AdjustmentTiming, ExcludeTradingSuspensions)]
    resampled = (trade_valid_stretches and len(steps) == 1
                 and type(steps[0]) in (ResampleRegularHours1h, ResampleRegularHours4h)
                 and steps[0].incomplete in ("aggregate_available", "drop"))
    if resampled:
        coverage = _resampled_coverage(
            parents, parent_cache, item, bars, unavailable_timestamps,
            drop=steps[0].incomplete == "drop", signal_feed=signal_feed, cache=adjustment_cache,
            suspensions=suspensions,
        )
    else:
        coverage = SourceCoverage(fillable=_validate_parent_coverage(
            parents, selected_bars, item.contract, parent_cache,
            cache=adjustment_cache if selected_bars is bars else None,
            fillable_timestamps=fillable_timestamps,
            unavailable_timestamps=unavailable_timestamps if native else frozenset(),
            suspensions=suspensions,
        ))
    if not native and not resampled and unavailable_timestamps:
        # A late start does not create valuation rows. Any later missing
        # aggregate still fails, even when its entire output label is absent.
        first_observed = next((b.timestamp for b in bars if b.timestamp not in unavailable_timestamps), None)
        if first_observed is not None and max(unavailable_timestamps) > first_observed:
            raise ResearchError("Missing resampled output bars cannot be treated as native data gaps.")
    if research_mode == "adjusted_price":
        if not adjustment_json:
            raise ResearchError(
                "Adjusted-price research requires a pipeline containing the built-in "
                "adjust_corporate_actions version '1' processor."
            )
        price_basis = (TRANSFORMED_ADJUSTED_PRICE_BASIS if other_price_transformation
                       else ADJUSTED_PRICE_BASIS)
    # A simulation verifies the exact recipe privately. Its saved manifest
    # must not publish that recipe's full schedule or future corporate actions.
    public_specs = specs if checked is item else json.loads(item.processors_json)
    return public_specs, parents, price_basis, coverage


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_LABEL_CACHE_SIZE = 131_072


@lru_cache(maxsize=_LABEL_CACHE_SIZE)
def _utc_datetime(milliseconds):
    return _EPOCH + timedelta(milliseconds=milliseconds)


def timestamp_set(series):
    """Share repeated UTC labels, never a ticker's membership in the grid."""
    if series.dtype == pl.Datetime("ms", "UTC") and len(series) <= _LABEL_CACHE_SIZE and not series.null_count():
        return set(map(_utc_datetime, series.to_physical().to_list()))
    return set(series.to_list())


def _during_suspension(stamp, suspensions):
    return any(order.start <= stamp < order.end for order in suspensions)


def _source_timestamps(parents, parent_cache, first, last, suspensions=()):
    actual = set()
    for parent in parents:
        timestamps = parent_cache[parent.dataset_id][1]
        actual.update(timestamp_set(timestamps.filter((timestamps >= first) & (timestamps < last))))
    if suspensions:
        actual = {t for t in actual if not _during_suspension(t, suspensions)}
    return actual


def _quarter_slots(bars, step, cache):
    # The required input times are fixed by the session, including early
    # closes. Only the presence of those times varies between revisions.
    if cache is not None and cache.grid is bars:
        return cache.quarters
    slots = []
    for bar in bars:
        stamp = bar.open
        group = []
        while stamp < bar.close:
            group.append(stamp)
            stamp += step
        slots.append(tuple(group))
    if cache is not None:
        cache.grid, cache.quarters = bars, tuple(slots)
    return slots


def _resampled_coverage(parents, parent_cache, item, bars, absent, *, drop, signal_feed, cache=None,
                        suspensions=()):
    """Check each regular-session interval against its actual 15m slots.

    Check absent labels even beyond the output's endpoints: a shortened
    output cannot hide an observed parent interval. Empty intervals always
    break history. No synthetic source observations enter a resampled bar.
    """
    actual = _source_timestamps(parents, parent_cache, bars[0].open, bars[-1].close, suspensions)
    omitted = {b.timestamp for p in parents for b in p.quality.omitted_bars} - actual
    partial, stale = set(), set()
    step = timedelta(minutes=15)
    for bar, slots in zip(bars, _quarter_slots(bars, step, cache), strict=True):
        label = bar.timestamp
        if label not in absent and not item.first_timestamp <= label <= item.last_timestamp:
            continue  # Present in another output revision.
        any_input, complete = False, True
        for stamp in slots:
            if stamp in actual:
                any_input = True
            elif stamp in omitted:
                raise ResearchError(f"Explicitly omitted 15m source bar at {stamp.isoformat()}.")
            else:
                complete = False
        if any_input and not complete and not signal_feed:
            # A missing first quarter can backdate a fill. Conversely,
            # dropping a bar for a later gap could erase a real open.
            raise ResearchError(f"Execution bar has incomplete raw source coverage at {label.isoformat()}.")
        expected = complete if drop else any_input
        if label in absent:
            if expected:
                raise ResearchError(f"Missing resampled output for observed 15m inputs at {label.isoformat()}.")
            continue
        if not expected:
            raise ResearchError(f"Resampled output lacks required 15m inputs at {label.isoformat()}.")
        if not complete:
            partial.add(label)
            if bar.close - step not in actual:
                stale.add(label)
    return SourceCoverage(partial=frozenset(partial), stale_closes=frozenset(stale))


def _expected_source_times(bars, duration, cache):
    """Reuse only the required calendar, never a parent's actual observations."""
    if cache is not None and cache.raw_grid is bars and cache.raw_duration == duration:
        return cache.expected
    if duration is None:
        expected = frozenset(bar.timestamp for bar in bars)
    else:
        stamps = set()
        for bar in bars:
            stamp = bar.open
            while stamp < bar.close:
                stamps.add(stamp)
                stamp += duration
        expected = frozenset(stamps)
    if cache is not None:
        cache.raw_grid, cache.raw_duration, cache.expected = bars, duration, expected
    return expected


def _validate_parent_coverage(parents, bars, output_contract, parent_cache, *, cache=None, suspensions=(),
                              fillable_timestamps: frozenset[datetime] = frozenset(),
                              unavailable_timestamps: frozenset[datetime] = frozenset()) -> frozenset[datetime]:
    """A complete output grid must not conceal gaps in its actual raw inputs.

    Inspect the immutable parents used to produce this output, not later active
    revisions or a provider's optional omission report. Only the requested
    execution/warm-up bars' source intervals matter: regular-hours aggregates
    do not require pre/post-market bars, nor source history outside this slice.
    """
    if not bars and not unavailable_timestamps:
        return frozenset()
    source_timeframe = parents[0].contract.timeframe
    duration = bar_duration(source_timeframe)
    if duration is None and output_contract.timeframe != "1d":
        raise ResearchError("Cannot verify intraday output coverage from daily raw source bars.")
    if bars:
        first = bars[0].timestamp if duration is None else bars[0].open
        last = bars[-1].close
    if unavailable_timestamps:
        # A hole beyond the output's last timestamp can still have a real
        # pinned input. Check across revision boundaries as well as inside.
        if source_timeframe != output_contract.timeframe:
            raise ResearchError("Only native source gaps can interrupt a trading stretch.")
        lower = min(unavailable_timestamps)
        upper = max(unavailable_timestamps) + (duration or timedelta(days=1))
        first = min(first, lower) if bars else lower
        last = max(last, upper) if bars else upper
    actual = _source_timestamps(parents, parent_cache, first, last, suspensions)
    missing = set(_expected_source_times(bars, duration, cache).difference(actual))
    if not missing and not unavailable_timestamps:
        return frozenset()
    omissions = {bar.timestamp: bar.reason for parent in parents for bar in parent.quality.omitted_bars}
    if unavailable_timestamps:
        mismatch = unavailable_timestamps.intersection(actual)
        if mismatch:
            raise ResearchError(f"Missing processed output for an observed native raw bar at {min(mismatch).isoformat()}.")
        # Explicitly excluded observations still fail, including trailing gaps.
        missing.update(unavailable_timestamps.intersection(omissions))
    eligible = frozenset()
    if fillable_timestamps and duration is not None and source_timeframe == output_contract.timeframe:
        # A processed gap may only stand in for the same gap in its pinned
        # parents. Extended-hours data cannot supply a missing neighbor.
        actual.intersection_update(bar.open for bar in bars)
        eligible = frozenset(
            stamp for stamp in missing.intersection(fillable_timestamps)
            if stamp not in omissions and not _during_suspension(stamp, suspensions)
            and stamp - duration in actual and stamp + duration in actual
        )
        missing.difference_update(eligible)
    if unavailable_timestamps:
        missing.difference_update(unavailable_timestamps.difference(omissions))
    if not missing:
        return eligible
    preview = "; ".join(
        stamp.isoformat() + (f" ({omissions[stamp]})" if stamp in omissions else "")
        for stamp in sorted(missing)[:10]
    )
    raise ResearchError(
        f"Processed data has incomplete raw source coverage: missing {len(missing)} required "
        f"{source_timeframe} source bars within selected trading/warm-up intervals (UTC): {preview}. "
        "A complete processed output grid does not establish complete underlying data."
    )
