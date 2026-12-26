"""Strict all-ticker preflight and immutable revision selection."""

from dataclasses import dataclass, field
from contextlib import contextmanager, ExitStack
from hashlib import sha256
from pathlib import Path
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo
import json
from typing import Mapping

import exchange_calendars as xcals
import numpy as np
import polars as pl

from research.progress import report_progress

from data_pipeline import DataPipeline, DataQuery, DataRequest, validate_ohlcv
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.security_master import is_security_id
from data_pipeline.storage.recipes import compact_metadata
from data_pipeline.storage.validation_cache import source_fingerprint

from .availability import resampled_record
from .errors import PreflightError, ResearchError
from .instruments import ExpectedBar, Instrument, expected_bars
from .modes import ADJUSTED_PRICE_NOTE, ADJUSTED_RETURN_BASIS, validate_research_mode
from .processed import AdjustmentValidation, timestamp_set, validate_processed_source


@dataclass(frozen=True)
class DataIssue:
    ticker: str
    code: str
    message: str
    timestamps: tuple[datetime, ...] = ()


@dataclass(frozen=True)
class PreflightReport:
    issues: tuple[DataIssue, ...] = ()
    notes: tuple[str, ...] = ()
    warnings: tuple[dict, ...] = ()

    @property
    def ok(self) -> bool:
        return not self.issues

    def to_frame(self) -> pl.DataFrame:
        return pl.DataFrame([
            {"ticker": issue.ticker, "code": issue.code, "message": issue.message}
            for issue in self.issues
        ], schema={"ticker": pl.String, "code": pl.String, "message": pl.String})


@dataclass(frozen=True)
class DatasetSnapshot:
    frames: Mapping[str, pl.DataFrame]
    bars: Mapping[str, tuple[ExpectedBar, ...]]
    manifest: dict
    report: PreflightReport = field(default_factory=PreflightReport)
    effective_starts: Mapping[str, datetime] = field(default_factory=dict)
    additional_feeds: Mapping[str, "DatasetSnapshot"] = field(default_factory=dict)
    # Aligned with each ticker's frame, after trimming its absent prefix.
    # Availability counts toward history. Observed also requires a real
    # decision close, including the final quarter on a resampled signal feed.
    availability: Mapping[str, np.ndarray] = field(default_factory=dict)
    observed: Mapping[str, np.ndarray] = field(default_factory=dict)
    entry_readiness: Mapping[str, np.ndarray] = field(default_factory=dict)


def resolve_histories(pipeline, symbols, *, provider, pipeline_id, start, end, instruments=None):
    """Translate aliases once, on the execution window and before any warm-up.

    The feed, positions, queued orders, indicators and cache keys then all
    use the same permanent ID. The replay facade never exposes a future
    security master. A pipeline without an identity contract is unchanged.
    """
    lookup = getattr(pipeline, "security_master", None)
    if not pipeline_id or provider != "massive" or lookup is None:
        return symbols, instruments
    try:
        master = lookup(pipeline_id)
        if master is None:
            return symbols, instruments
        begin = start.astimezone(UTC).date()
        last = (end.astimezone(UTC) - timedelta(microseconds=1)).date()
        selected = master.resolve(symbols, start=begin, end=last)
        if instruments:
            instruments = dict(instruments)
            for name in symbols:
                if name in instruments and not is_security_id(name):
                    sid, = master.resolve([name], start=begin, end=last)
                    original = instruments[name]
                    mapped = Instrument(sid, original.calendar, original.currency)
                    if original.symbol != name or instruments.setdefault(sid, mapped) != mapped:
                        raise ResearchError(f"Conflicting instrument definitions for {name} and {sid}.")
        return selected, instruments
    except DataPipelineError as exc:
        raise ResearchError(str(exc)) from exc


def normalize_tickers(tickers, *, provider: str, start: datetime, end: datetime,
                      timeframe: str) -> tuple[str, ...]:
    if isinstance(tickers, (str, bytes)):
        raise ResearchError("Supply a list of ticker symbols, not one string.")
    # Reuse DataRequest post_init validation and symbol normalization
    symbols = tuple(DataRequest(symbol=ticker, provider=provider, start=start, end=end,
                                timeframe=timeframe).symbol for ticker in tickers)
    if not symbols or len(set(symbols)) != len(symbols):
        raise ResearchError("Supply at least one ticker; normalized tickers must be distinct.")
    return symbols


@contextmanager
def _validation_batches(pipeline, symbols, size=64):
    """Reuse catalog setup within bounded batches, releasing the lock between them."""
    with ExitStack() as sessions:
        def entries():
            batch_error = None
            for index, symbol in enumerate(symbols):
                if index % size == 0:
                    sessions.close()
                    batch_error = None
                    try:
                        sessions.enter_context(pipeline.read_session())
                    except Exception as error:
                        # Preserve per-ticker preflight reporting on catalog or
                        # lock failure; never let a broken batch look empty.
                        batch_error = error
                yield index, symbol, batch_error
        yield entries()


def _valid_coverage_receipt(receipt, frame, bars, allow_prefix):
    if not isinstance(receipt, dict) or set(receipt) != {"prefix_count", "row_count"}:
        return False
    prefix = receipt["prefix_count"]
    return (type(prefix) is int and 0 <= prefix < len(bars)
            and (allow_prefix or prefix == 0)
            and type(receipt["row_count"]) is int
            and receipt["row_count"] == frame.height == len(bars) - prefix)


def _regular_sessions(instrument, bars):
    """Sorted UTC intervals on the same millisecond clock as canonical OHLCV."""
    sessions = expected_bars(instrument, start=bars[0].open.replace(hour=0, minute=0),
                             end=bars[-1].close, timeframe="1d")
    return (np.array([int(s.open.timestamp()) * 1000 for s in sessions]),
            np.array([int(s.close.timestamp()) * 1000 for s in sessions]))


def _session_rows(frame, windows):
    # Keep every timestamp inside the actual session, including off-grid
    # timestamps that the subsequent coverage check must flag as unexpected.
    opens, closes = windows
    stamps = frame["timestamp"].cast(pl.Datetime("ms", "UTC")).to_physical().to_numpy()
    session = np.searchsorted(opens, stamps, side="right") - 1
    keep = (session >= 0) & (stamps < closes[session])
    return frame if keep.all() else frame.filter(keep)


def _read_window(pipeline, items, start, end):
    parts = [pipeline.read_dataset(item.dataset_id) for item in items]
    # One verified revision is already a sorted, single-instrument batch.
    frame = parts[0] if len(parts) == 1 else pl.concat(parts).sort("symbol", "timestamp")
    timestamp = pl.col("timestamp").cast(pl.Datetime("us", "UTC"))
    return frame.filter((timestamp >= start) & (timestamp < end))


def _isolated_gaps(bars, actual, items, *, unavailable=None, neighbors=None):
    """Only bridge a single missing slot between observed bars in one session."""
    omitted = {bar.timestamp for item in items for bar in item.quality.omitted_bars}
    if neighbors is not None:
        return frozenset(t for t in unavailable if t not in omitted and t in neighbors
                         and neighbors[t][0] in actual and neighbors[t][1] in actual)
    return frozenset(
        bar.timestamp for prev, bar, following in zip(bars, bars[1:], bars[2:])
        if bar.timestamp not in actual and bar.timestamp not in omitted
        and prev.close == bar.open and bar.close == following.open
        and prev.timestamp in actual and following.timestamp in actual
    )


def _fill_gaps(frame, stamps, *, previous=None):
    """Fill verified holes in an otherwise valid OHLCV frame, never in storage."""
    holes = pl.DataFrame({"timestamp": stamps}, schema={"timestamp": frame.schema["timestamp"]})
    symbol = pl.col("symbol").forward_fill()
    close = pl.col("close").shift(1).forward_fill()
    if previous is not None:
        symbol = symbol.fill_null(previous[0])
        close = close.fill_null(previous[1])
    return (
        pl.concat([frame, holes], how="diagonal").sort("timestamp")
        .with_columns(
            symbol,
            pl.col("open", "high", "low", "close").fill_null(close),
            pl.col("volume").fill_null(0.0),
        )
    )


class NoUsableHistory(ResearchError):
    """All requested instruments were skipped before snapshot construction."""

    def __init__(self, skipped_tickers):
        self.skipped_tickers = skipped_tickers
        super().__init__("No tickers have enough local history for the requested backtest interval and warm-up.")


def prepare_snapshot(pipeline: DataPipeline, *, tickers, start: datetime, end: datetime,
                     timeframe: str, lookback: int, provider: str = "yahoo", calendar: str = "XNYS",
                     instruments: Mapping[str, Instrument] | None = None,
                     as_of: datetime | None = None, layer: str = "raw",
                     pipeline_id: str | None = None,
                     skip_initial_missing_bars: bool = False,
                     skip_problematic_tickers: bool = False,
                     fill_isolated_intraday_bars: bool = False,
                     trade_valid_stretches: bool = False,
                     trading_period: str = "regular",
                     research_mode: str = "strict", progress=None,
                     signal_feed: bool = False,
                     feed_validation: AdjustmentValidation | None = None, snapshot_cache=None) -> DatasetSnapshot:
    validate_research_mode(research_mode, layer=layer)
    if type(skip_initial_missing_bars) is not bool:
        raise ResearchError("skip_initial_missing_bars must be a boolean.")
    if type(skip_problematic_tickers) is not bool:
        raise ResearchError("skip_problematic_tickers must be a boolean.")
    if type(fill_isolated_intraday_bars) is not bool:
        raise ResearchError("fill_isolated_intraday_bars must be a boolean.")
    if type(trade_valid_stretches) is not bool:
        raise ResearchError("trade_valid_stretches must be a boolean.")
    skip_initial_missing_bars = skip_initial_missing_bars or trade_valid_stretches
    symbols = normalize_tickers(tickers, provider=provider, start=start, end=end, timeframe=timeframe)
    if layer == "processed" and pipeline_id is None:
        raise ResearchError("Processed backtests require an explicit pipeline_id and registered processors that meet the selected research mode's causality policy.")
    if layer == "raw" and pipeline_id is not None:
        raise ResearchError("Raw backtests must not specify pipeline_id.")
    query = DataQuery(provider=provider, start=start, end=end, timeframe=timeframe,
                      layer=layer, pipeline_id=pipeline_id)
    pipeline_id = query.pipeline_id
    start, end, timeframe, provider = query.start, query.end, query.timeframe, query.provider
    if pipeline_id and not all(is_security_id(s) for s in symbols):
        symbols, instruments = resolve_histories(
            pipeline, symbols, provider=provider, pipeline_id=pipeline_id,
            start=start, end=end, instruments=instruments,
        )
    fill_gaps = fill_isolated_intraday_bars and timeframe != "1d"
    synthetic_bars = {}
    availability, observed, unavailable_bars = {}, {}, {}
    partial_bars, stale_closes = {}, {}
    timestamp_labels = {}
    if trading_period not in {"regular", "09:00-15:00"}:
        raise ResearchError("Unsupported trading period.")
    if trading_period != "regular" and (timeframe != "1h" or calendar != "XNYS"):
        raise ResearchError("09:00-15:00 trading requires 1h bars on the XNYS calendar.")
    now = datetime.now(UTC)
    if as_of is None:
        as_of = now
    if not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ResearchError("as_of must be a timezone-aware datetime.")
    as_of = as_of.astimezone(UTC)
    if as_of > now:
        raise ResearchError("as_of cannot be in the future.")
    registry = None
    if layer == "processed":
        from data_pipeline.processing import discover_processors
        # A single adjustment recipe can back both daily and intraday bars.
        # Only verified built-ins populate this preflight-local cache. Each
        # revision, parent file, contract and calendar is still checked below.
        registry = (feed_validation.registry
                    if feed_validation is not None and feed_validation.registry is not None
                    and feed_validation.pipeline_id == pipeline_id else discover_processors())
    # Resolve and validate the request before consulting a prepared feed.
    # Common-universe filtering and strategy-specific readiness run after this.
    prepared = None
    if snapshot_cache is not None and feed_validation is not None:
        prepared = snapshot_cache.feed(
            pipeline, query, symbols, instruments, as_of, calendar, lookback, trading_period,
            signal_feed=signal_feed, research_mode=research_mode, trade_valid_stretches=trade_valid_stretches,
            skip_initial_missing_bars=skip_initial_missing_bars, skip_problematic_tickers=skip_problematic_tickers,
            fill_isolated_intraday_bars=fill_gaps)
        if prepared is not None:
            cached = prepared.load(registry, feed_validation)
            if cached is not None:
                report_progress(progress, "validation", completed=len(symbols), total=len(symbols),
                                unit="tickers", reused=len(symbols))
                return cached
    frames, bar_map, sources, instrument_specs = {}, {}, {}, {}
    schedule_cache = {}
    schedule_issues = {}
    session_windows = {}
    grid_labels, neighbors = {}, {}
    schedule_fingerprints = {}
    cache = pipeline.store.validation_cache
    validator_version = source_fingerprint([
        Path(__file__), Path(__file__).with_name("instruments.py"),
        Path(__file__).with_name("timeframes.py"),
        Path(__file__).parents[1] / "data_pipeline/schemas/ohlcv.py",
    ])
    reused = 0
    early_close_cache = {}
    warnings = []
    effective_starts, skipped_tickers = {}, {}
    parent_sources, parent_cache = {}, {}
    processor_specs = None
    adjustment_metadata = None
    price_basis = "vendor_unadjusted"
    issues, notes = [], []
    if research_mode == "adjusted_price":
        notes.append(ADJUSTED_PRICE_NOTE)
        warnings.append({"ticker": "", "code": "adjusted_price_research", "message": ADJUSTED_PRICE_NOTE})
    with _validation_batches(pipeline, symbols) as entries:
        for number, symbol, batch_error in entries:
            report_progress(progress, "validation", completed=number, total=len(symbols), symbol=symbol, unit="tickers", reused=reused)
            try:
                if feed_validation is not None:
                    # Other instruments cannot share this symbol's raw parents.
                    parent_cache.clear()
                if batch_error is not None:
                    raise batch_error
                instrument = (instruments or {}).get(symbol, Instrument(symbol, calendar))
                if instrument.symbol != symbol:
                    raise ResearchError("Instrument configuration symbol does not match the requested ticker.")
                # A snapshot has one interval/timeframe/lookback, and instruments
                # on the same exchange share the immutable expected-bar schedule.
                if instrument.calendar not in schedule_cache:
                    schedule_cache[instrument.calendar] = prepared.grid if prepared else expected_bars(
                        instrument, start=start, end=end, timeframe=timeframe, lookback=lookback,
                        **({"trading_period": trading_period} if trading_period != "regular" else {}),
                    )
                    schedule_fingerprints[instrument.calendar] = sha256(json.dumps([
                        [bar.timestamp.isoformat(), bar.open.isoformat(), bar.close.isoformat()]
                        for bar in schedule_cache[instrument.calendar]
                    ]).encode()).hexdigest()
                    # Check the immutable full schedule once, before applying
                    # any ticker-specific history or gap allowances.
                    grid = schedule_cache[instrument.calendar]
                    cutoff = min(as_of, end)
                    schedule_issues[instrument.calendar] = (
                        tuple(bar.timestamp for bar in grid if bar.close > cutoff),
                        tuple(bar.timestamp for bar in grid
                              if start <= bar.timestamp < end and not start <= bar.open < end),
                    )
                    if trade_valid_stretches:
                        # Reuse the same label for tickers missing the same slot.
                        timestamp_labels.update((b.timestamp, b.timestamp.isoformat())
                                                for b in schedule_cache[instrument.calendar])
                        grid_labels[instrument.calendar] = {b.timestamp: i for i, b in enumerate(grid)}
                        if fill_gaps:
                            neighbors[instrument.calendar] = {
                                bar.timestamp: (prev.timestamp, following.timestamp)
                                for prev, bar, following in zip(grid, grid[1:], grid[2:])
                                if prev.close == bar.open and bar.close == following.open}
                    if feed_validation is not None and timeframe != "1d" and trading_period == "regular":
                        session_windows[instrument.calendar] = _regular_sessions(
                            instrument, schedule_cache[instrument.calendar])
                bars = schedule_cache[instrument.calendar]
                early_closes = ()
                if trading_period != "regular":
                    if instrument.calendar not in early_close_cache:
                        daily = expected_bars(instrument, start=bars[0].timestamp.replace(hour=0, minute=0),
                                              end=end, timeframe="1d")
                        early_close_cache[instrument.calendar] = tuple(
                            bar for bar in daily if bar.close.astimezone(ZoneInfo("America/New_York")).time() < time(16)
                        )
                    early_closes = early_close_cache[instrument.calendar]
                unfinished, invalid_opens = schedule_issues[instrument.calendar]
                if unfinished:
                    issues.append(DataIssue(symbol, "unfinished_bars", "Requested bars are not complete by the interval end/as_of.", unfinished))
                if invalid_opens:
                    issues.append(DataIssue(symbol, "out_of_range_opens", "Requested session opens fall outside the execution interval.", invalid_opens))
                selection = DataQuery(layer=layer, provider=provider, symbol=symbol, timeframe=timeframe,
                                      start=bars[0].timestamp, end=end, pipeline_id=pipeline_id)
                # IDs identify immutable files. Read those exact revisions, never
                # re-run an active-data query after preflight or between strategies.
                items = tuple(pipeline.list_datasets(selection))
                if not items:
                    if skip_initial_missing_bars:
                        reason = "No local data for the required trading and warm-up interval."
                        skipped_tickers[symbol] = reason
                        notes.append(f"{symbol}: skipped. {reason}")
                        continue
                    issues.append(DataIssue(symbol, "no_data", "No local data for the required trading and warm-up interval."))
                    continue
                frame = None
                fillable = set()
                partial, stale = set(), set()
                selected_parents = {}
                if layer == "processed":
                    # Normally reject invalid parents before reading the output.
                    # Repair requires evidence of the same hole in both layers.
                    candidates = frozenset()
                    absent = frozenset()
                    if fill_gaps or trade_valid_stretches:
                        frame = _read_window(pipeline, items, bars[0].timestamp, end)
                        actual = timestamp_set(frame["timestamp"])
                        if trade_valid_stretches:
                            absent = frozenset(grid_labels[instrument.calendar].keys() - actual)
                        if fill_gaps:
                            candidates = _isolated_gaps(bars, actual, items, unavailable=absent,
                                                        neighbors=neighbors.get(instrument.calendar))
                    for item in items:
                        specs, parents, basis, coverage = validate_processed_source(
                            pipeline, item, pipeline_id=pipeline_id, registry=registry,
                            bars=bars, parent_cache=parent_cache,
                            research_mode=research_mode,
                            adjustment_cache=feed_validation,
                            fillable_timestamps=candidates,
                            unavailable_timestamps=absent,
                            trade_valid_stretches=trade_valid_stretches, signal_feed=signal_feed,
                        )
                        fillable.update(coverage.fillable)
                        partial.update(coverage.partial)
                        stale.update(coverage.stale_closes)
                        if processor_specs is not None and (specs != processor_specs or basis != price_basis):
                            raise ResearchError("Cannot combine different processed pipeline specifications or price bases.")
                        processor_specs, price_basis = specs, basis
                        if research_mode == "adjusted_price":
                            adjustment_metadata = json.loads(item.contract.adjustment_json)
                        selected_parents.update({parent.dataset_id: parent for parent in parents})
                if frame is None:
                    frame = _read_window(pipeline, items, bars[0].timestamp, end)
                if trading_period == "09:00-15:00":
                    local_time = pl.col("timestamp").dt.convert_time_zone("America/New_York").dt.time()
                    frame = frame.filter((local_time >= time(9)) & (local_time < time(16)))
                if instrument.calendar in session_windows:
                    windows = session_windows[instrument.calendar]
                    count = frame.height
                    frame = _session_rows(frame, windows)
                    if frame.height != count:
                        warnings.append({"ticker": symbol, "code": "extended_hours",
                                         "timeframe": timeframe, "count": count - frame.height,
                                         "message": f"Excluded {count - frame.height} {timeframe} bars outside regular sessions."})
                # Include selections subsequently excluded for an empty window
                # or too little history. They can change the next eligible set.
                revisions = [compact_metadata(item) if feed_validation is not None else item.to_json()
                             for item in items]
                parent_text = [parent.to_json() for _, parent in sorted(selected_parents.items())]
                if prepared:
                    prepared.record(symbol, revisions, parent_text)
                if frame.is_empty() and skip_initial_missing_bars:
                    reason = "No local bars in the required trading and warm-up interval."
                    skipped_tickers[symbol] = reason
                    notes.append(f"{symbol}: skipped. {reason}")
                    continue
                coverage_key = {
                    "version": validator_version, "polars": pl.__version__, "calendar_version": xcals.__version__,
                    "revisions": revisions, "symbol": symbol, "regular_session_filter": bool(session_windows),
                    "start": start.isoformat(), "end": end.isoformat(), "lookback": lookback,
                    "provider": provider, "timeframe": timeframe, "layer": layer, "pipeline_id": pipeline_id,
                    "calendar": instrument.calendar, "currency": instrument.currency,
                    "schedule": schedule_fingerprints[instrument.calendar], "trading_period": trading_period,
                    "research_mode": research_mode, "skip_initial_missing_bars": skip_initial_missing_bars,
                    "skip_problematic_tickers": skip_problematic_tickers,
                    "fill_isolated_intraday_bars": fill_gaps,
                    "trade_valid_stretches": trade_valid_stretches,
                }
                # Files were freshly checksum-verified above. Never consult receipts
                # before that verification, even for an unchanged catalog revision.
                receipt = cache.get("coverage", coverage_key)
                coverage_cached = _valid_coverage_receipt(receipt, frame, bars, skip_initial_missing_bars)
                if not coverage_cached:
                    frame = validate_ohlcv(frame)
                if frame["symbol"].unique().to_list() != [symbol]:
                    raise ResearchError("Stored data contains the wrong instrument.")
                for session in early_closes:
                    local_close = session.close.astimezone(ZoneInfo("America/New_York"))
                    cutoff = local_close.replace(hour=16, minute=0).astimezone(UTC)
                    outside = (pl.col("timestamp") >= session.close) & (pl.col("timestamp") < cutoff)
                    removed = frame.filter(outside).height
                    frame = frame.filter(~outside)
                    warnings.append({"ticker": symbol, "code": "early_close",
                                     "date": str(local_close.date()),
                                     "message": f"Exchange closed at {local_close:%H:%M} America/New_York; later bars are not required. Excluded {removed} post-close bars."})
                if frame.is_empty():
                    issues.append(DataIssue(symbol, "no_data", "No usable bars remain in the selected trading period."))
                    continue
                prefix_count = receipt["prefix_count"] if coverage_cached else 0
                missing, extra = (), ()
                unavailable = set()
                if coverage_cached:
                    reused += 1
                    bars = bars[prefix_count:]
                else:
                    actual = timestamp_set(frame["timestamp"])
                    if fill_gaps and layer == "raw":
                        fillable = _isolated_gaps(bars, actual, items)
                    if trade_valid_stretches:
                        omitted = {b.timestamp for item in items for b in item.quality.omitted_bars}
                        if omitted:
                            excluded = omitted.intersection(b.timestamp for b in bars) - actual
                            if excluded:
                                raise ResearchError(f"Explicitly omitted bar at {min(excluded).isoformat()}.")
                    if skip_initial_missing_bars:
                        first_available = min(actual)
                        prefix_count = sum(bar.timestamp < first_available for bar in bars)
                        bars = bars[prefix_count:]
                    needed = {bar.timestamp for bar in bars}
                    holes = needed - actual - fillable
                    if trade_valid_stretches:
                        unavailable = holes
                    else:
                        missing = tuple(sorted(holes))
                    extra = tuple(sorted(actual - needed))
                if prefix_count:
                    notes.append(f"{symbol}: skipped {prefix_count} initial missing bars; "
                                 f"available history starts {(bars[0].timestamp if coverage_cached else first_available).isoformat()}.")
                if missing:
                    preview = ", ".join(stamp.isoformat() for stamp in missing[:5])
                    issues.append(DataIssue(symbol, "missing_bars", f"Missing {len(missing)} required trading/warm-up bars (UTC): {preview}", missing))
                if extra:
                    issues.append(DataIssue(symbol, "unexpected_bars", f"Found {len(extra)} bars outside the expected session grid.", extra))
                # Check the entire remaining grid before skipping short histories:
                # insufficient warm-up must never conceal interior/trailing gaps.
                if skip_initial_missing_bars and len(bars) <= lookback:
                    reason = f"Need {lookback} completed warm-up bars and one execution bar; only {len(bars)} available."
                    skipped_tickers[symbol] = reason
                    notes.append(f"{symbol}: skipped. {reason}")
                    continue
                # Insert valuation rows only after the first actual observation.
                # Only approved isolated fills can contribute to indicator history.
                if (fillable or unavailable) and not missing and not extra:
                    frame = _fill_gaps(frame, sorted(fillable | unavailable))
                    if fillable:
                        synthetic_bars[symbol] = [stamp.isoformat() for stamp in sorted(fillable)]
                    if unavailable:
                        unavailable_bars[symbol] = [timestamp_labels[t] for t in sorted(unavailable)]
                elif not coverage_cached and not missing and not extra:
                    # A repaired frame never certifies observed coverage.
                    cache.put("coverage", coverage_key, {"prefix_count": prefix_count, "row_count": frame.height})
                if trade_valid_stretches and not extra:
                    # Most clocks are complete or have only a few missing
                    # slots. Mark those indices directly on the trimmed grid.
                    indices = grid_labels[instrument.calendar]
                    usable = availability[symbol] = np.ones(len(bars), dtype=bool)
                    for stamp in unavailable:
                        usable[indices[stamp] - prefix_count] = False
                    real = observed[symbol] = usable.copy()
                    for stamp in fillable | stale:
                        i = indices[stamp] - prefix_count
                        if i >= 0:
                            real[i] = False
                    if partial:
                        partial_bars[symbol] = resampled_record(bars, partial)
                    if stale:
                        stale_closes[symbol] = resampled_record(bars, stale)
                effective_start = max(start, bars[lookback].timestamp) if prefix_count else start
                if effective_start > start:
                    notes.append(f"{symbol}: trading starts {effective_start.isoformat()} after {lookback} completed warm-up bars.")
                for item in items:
                    quality = getattr(item, "quality", None)
                    if quality is None or quality.status == "unknown":
                        notes.append(f"{symbol}: fetch-quality history is unknown for revision {item.dataset_id}; actual bar coverage was checked.")
                frames[symbol] = frame.clone()
                bar_map[symbol] = bars
                sources[symbol] = [json.loads(text) for text in revisions]
                instrument_specs[symbol] = {"calendar": instrument.calendar, "currency": instrument.currency}
                effective_starts[symbol] = effective_start
                if layer == "processed":
                    parent_sources[symbol] = [json.loads(text) for text in parent_text]
            except Exception as exc:
                issues.append(DataIssue(symbol, type(exc).__name__, str(exc)))
    report_progress(progress, "validation", completed=len(symbols), total=len(symbols), unit="tickers", reused=reused)
    if issues and not skip_problematic_tickers:
        raise PreflightError(PreflightReport(tuple(issues), tuple(notes), tuple(warnings)))
    if skip_problematic_tickers:
        for symbol in dict.fromkeys(issue.ticker for issue in issues):
            skipped_tickers[symbol] = "; ".join(issue.message for issue in issues if issue.ticker == symbol)
            for mapping in (frames, bar_map, sources, instrument_specs, effective_starts, parent_sources,
                            synthetic_bars, availability, observed, unavailable_bars, partial_bars, stale_closes):
                mapping.pop(symbol, None)
        if not frames and issues:
            raise PreflightError(PreflightReport(tuple(issues), tuple(notes), tuple(warnings)),
                                 skipped_tickers=skipped_tickers)
    if not frames:
        raise NoUsableHistory(skipped_tickers)
    for symbol, stamps in synthetic_bars.items():
        warnings.append({"ticker": symbol, "code": "synthetic_bars", "timeframe": timeframe,
                         "count": len(stamps), "message": "Synthetic bars use the previous close "
                         "and zero volume. Orders cannot fill on them."})
    report = PreflightReport(tuple(issues), tuple(notes), tuple(warnings))
    manifest = {
        "trading_period": trading_period, "warnings": warnings,
        "tickers": list(frames), "provider": provider, "timeframe": timeframe, "layer": layer,
        "start": start.isoformat(), "end": end.isoformat(),
        "lookback": lookback, "as_of": as_of.isoformat(), "sources": sources,
        "instruments": instrument_specs, "calendar_version": xcals.__version__,
        "research_mode": research_mode, "price_basis": price_basis,
        "return_basis": (ADJUSTED_RETURN_BASIS if research_mode == "adjusted_price"
                         else "price_return_no_dividend_credit"),
        "notes": list(notes),
    }
    if layer == "processed":
        manifest.update(pipeline_id=pipeline_id, processors=processor_specs, parent_sources=parent_sources)
        # Two recipes can share the same price-basis label but use different scales.
        # The adjustment snapshot has its own identity in corporate_action_adjustment.
        transformations = [spec for spec in processor_specs
                           if spec["name"] != "adjust_corporate_actions"
                           and registry.definition(spec["name"], spec["version"]).price_basis == "transformed"]
        if transformations:
            manifest["price_transformations"] = transformations
    if fill_gaps:
        manifest.update(fill_isolated_intraday_bars=True, synthetic_bars=synthetic_bars)
    if trade_valid_stretches:
        manifest.update(trade_valid_stretches=True, unavailable_bars=unavailable_bars)
        if partial_bars:
            manifest.update(partial_bars=partial_bars, stale_closes=stale_closes)
    if research_mode == "adjusted_price":
        manifest["corporate_action_adjustment"] = adjustment_metadata
    if skip_initial_missing_bars or skip_problematic_tickers:
        manifest.update(skip_initial_missing_bars=skip_initial_missing_bars, requested_tickers=list(symbols),
                        effective_starts={symbol: stamp.isoformat() for symbol, stamp in effective_starts.items()},
                        skipped_tickers=skipped_tickers)
    if skip_problematic_tickers:
        manifest.update(skip_problematic_tickers=True, ticker_errors=[
            {"ticker": issue.ticker, "code": issue.code, "message": issue.message,
             "timestamps": [stamp.isoformat() for stamp in issue.timestamps]}
            for issue in issues
        ])
    snapshot = DatasetSnapshot(frames, bar_map, manifest, report, effective_starts,
                               availability=availability, observed=observed)
    if prepared:
        prepared.publish(snapshot, feed_validation)
    return snapshot
