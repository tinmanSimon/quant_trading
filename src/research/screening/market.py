"""Read verified, newly completed bars for a screen under the batch's store lock."""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import lru_cache

import numpy as np
import polars as pl

from data_pipeline import DataPipeline, validate_ohlcv
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.processing import discover_processors
from data_pipeline.processing.processors.price_adjustment.processor import AdjustCorporateActions, AdjustmentTiming
from data_pipeline.schemas import OHLCV_SCHEMA
from data_pipeline.security_master import raw_master_id
from data_pipeline.storage.store import LocalDataStore

from ..datasets import _fill_gaps
from ..errors import ResearchError
from ..instruments import Instrument, expected_bars
from ..processed import timestamp_set, validate_processed_source


def local_series(pipeline, query, symbols, verification):
    if verification is not None and type(pipeline) is DataPipeline and type(pipeline.store) is LocalDataStore:
        return pipeline.store._screen_series(query, symbols, verification)
    return [i for i in pipeline.list_datasets(query) if i.request.symbol in symbols]


def selection(pipeline, query, symbols, verification):
    """Check current revisions before projecting a close or reading new bars."""
    try:
        pinned = hasattr(pipeline, "_screen_sources")
        if pinned:
            if type(pipeline._base.store) is not LocalDataStore:
                return {}, {}
            sources = pipeline._screen_sources(query, symbols, verification=verification)
        elif type(pipeline) is DataPipeline and type(pipeline.store) is LocalDataStore:
            sources = pipeline.store.verify_snapshot_sources(query, symbols, prefetch=True,
                                                             verification=verification)
        else:
            return {}, {}
        proofs = {s: frozenset(verification.token(i, pinned=pinned) for i in (*items, *parents))
                  for s, (items, parents) in sources.items()}
        return proofs, sources
    except (DataPipelineError, ResearchError, OSError, ValueError, pl.exceptions.PolarsError):
        return None, None


def extends(previous, current, boundary):
    """Disjoint files may arrive between calls. A replacement needs a prefix check."""
    return (bool(previous) and bool(current) and previous <= current
            and all(first >= boundary for first, _ in current - previous))


@lru_cache(maxsize=32)
def day_grid(tf, day):
    # Exchange hours are public scheduling data. Only market observations
    # are cutoff-sensitive. Keep the decision grid separate from input bars.
    end = datetime.combine(day, datetime.min.time(), UTC) + timedelta(days=1)
    return expected_bars(Instrument("XNYS"), start=end - timedelta(days=15), end=end, timeframe=tf)


@lru_cache(maxsize=32)
def _grid(tf, start, end):
    # Most advances fit in the schedule already used to resolve decision
    # times. A larger jump still needs every intervening session.
    if (end.date() - start.date()).days <= 14:
        bars = tuple(b for b in day_grid(tf, end.date()) if start <= b.timestamp < end)
    else:
        bars = expected_bars(Instrument("XNYS"), start=start, end=end, timeframe=tf)
    if not bars or bars[-1].close != end:
        raise ResearchError("Incomplete session grid for screen update.")
    sessions = None
    if tf != "1d" and bars[0].open.date() != bars[-1].open.date():
        edges = [bars[0].open]
        for left, right in zip(bars, bars[1:]):
            if left.close != right.open:
                edges.extend((left.close, right.open))
        sessions = pl.Series([*edges, end], dtype=OHLCV_SCHEMA["timestamp"])
    return bars, frozenset(b.timestamp for b in bars), sessions


@dataclass
class Delta:
    manifest: dict
    frames: dict = field(default_factory=dict)
    bars: dict = field(default_factory=dict)
    availability: dict = field(default_factory=dict)
    observed: dict = field(default_factory=dict)


def _adjustment_contract(items, parents, frame, timestamps, receipt):
    """Prove one-to-one native coverage on this ticker's verified window.

    The built-in adjustment preserves every label. Only its contract and
    calendar check can be shared across tickers in this batch. Both frames
    have already been clipped to the simulation clock by the range reader.
    """
    if (len(items) != 1 or len(parents) != 1 or len(receipt.processors) != 1
            or type(receipt.processors[0]) not in (AdjustCorporateActions, AdjustmentTiming)):
        return None
    item, parent = items[0], parents[0]
    if (item.layer != "processed" or not item.active or parent.layer != "raw"
            or item.pipeline_id != receipt.pipeline_id or item.processors_json != receipt.text
            or item.parent_ids != (parent.dataset_id,)
            or item.request.dataset != parent.request.dataset
            or item.request.symbol != parent.request.symbol
            or item.request.provider != parent.request.provider
            or item.request.timeframe != parent.request.timeframe):
        return None
    source = timestamps.get(parent.dataset_id)
    if source is None or not frame["timestamp"].equals(source["timestamp"]):
        return None
    return item.pipeline_id, item.request.provider, item.contract, parent.contract, raw_master_id(parent)


def _coverage(pipeline, items, parents, prices, timestamps, bars, absent, registry, receipt, mode):
    """Check the same processing contracts and raw coverage as initial preflight."""
    parent_cache = {}
    for parent in parents:
        frame = timestamps.get(parent.dataset_id)
        stamps = frame["timestamp"] if frame is not None else pl.Series("timestamp", [], dtype=OHLCV_SCHEMA["timestamp"])
        if hasattr(pipeline, "_project"):
            parent = pipeline._project(parent, stamps if len(stamps) else [parent.first_timestamp])
        parent_cache[parent.dataset_id] = parent, stamps

    stale = set()
    for item in items:
        if hasattr(pipeline, "_project"):
            frame = prices.get(item.dataset_id)
            stamps = frame["timestamp"] if frame is not None and frame.height else [item.first_timestamp]
            item = pipeline._project(item, stamps)
        _, _, _, coverage = validate_processed_source(
            pipeline, item, pipeline_id=item.pipeline_id, registry=registry, bars=bars,
            parent_cache=parent_cache, research_mode=mode, adjustment_cache=receipt,
            unavailable_timestamps=absent, trade_valid_stretches=True, signal_feed=True)
        stale.update(coverage.stale_closes)
    return stale


def prepare_delta(pipeline, tf, start, end, sources, histories, basis, receipt, mode, stats):
    """Reuse the previous valuation and advance each ticker on the new XNYS grid."""
    bars, labels, sessions = _grid(tf, start, end)
    lower = bars[0].timestamp
    items = [item for revisions, _ in sources.values() for item in revisions]
    parents = [parent for _, raw in sources.values() for parent in raw]
    read = pipeline._screen_window if hasattr(pipeline, "_screen_window") else pipeline.store._read_verified_window
    prices = read(items, lower, end, sessions=sessions)
    stats["loaded_bars"] += sum(frame.height for frame in prices.values())
    if parents:
        timestamps = read(parents, lower, end, timestamps_only=True, sessions=sessions)
        stats["parent_rows"] += sum(frame.height for frame in timestamps.values())
        registry = receipt.registry or discover_processors()

    delta = Delta(basis)
    validated = None
    for symbol, (revisions, raw) in sources.items():
        prior = histories[symbol, tf]
        parts = [prices[i.dataset_id] for i in revisions if i.dataset_id in prices]
        if parts:
            frame = parts[0] if len(parts) == 1 else pl.concat(parts).sort("timestamp")
        else:
            frame = pl.DataFrame(schema=OHLCV_SCHEMA)
        actual = timestamp_set(frame["timestamp"])
        if not actual <= labels:
            raise ResearchError("Unexpected session labels in screen update.")
        absent = labels - actual
        if absent and any(b.timestamp in absent for i in revisions for b in i.quality.omitted_bars):
            raise ResearchError("Explicitly excluded bar in screen update.")
        stale = set()
        if raw:
            # Validate the first matching contract with the normal preflight.
            # Gaps, resampling, other processors and ambiguous lineage always
            # need the per-revision coverage and omission checks below.
            contract = None
            if not absent and mode == "adjusted_price":
                contract = _adjustment_contract(revisions, raw, frame, timestamps, receipt)
            if contract is None or contract != validated:
                stale = _coverage(pipeline, revisions, raw, prices, timestamps, bars,
                                  absent, registry, receipt, mode)
                if contract is not None:
                    validated = contract
        if absent:
            frame = _fill_gaps(frame, sorted(absent), previous=(symbol, prior.price))
        if frame.height != len(bars) or frame["symbol"][0] != symbol:
            raise ResearchError("Unexpected screen coverage.")
        delta.frames[symbol] = frame
        delta.bars[symbol] = bars
        valid = np.ones(len(bars), dtype=bool)
        if absent:
            valid = np.array([b.timestamp not in absent for b in bars])
        delta.availability[symbol] = valid
        delta.observed[symbol] = (np.array([b.timestamp not in stale for b in bars]) & valid if stale else valid)
    # Validate canonical values and uniqueness once for the sorted batch.
    validate_ohlcv(pl.concat(list(delta.frames.values())))
    return delta
