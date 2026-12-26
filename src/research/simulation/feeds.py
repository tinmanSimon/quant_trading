"""Pinned feeds shared by the read-only research view and the manual execution clock."""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from hashlib import sha256
import heapq
from itertools import batched, chain
import json

import polars as pl

from data_pipeline.corporate_actions.models import ActionSnapshot
from data_pipeline.exceptions import DataPipelineError, DatasetNotFoundError, RequestDataMismatchError
from data_pipeline.processing import discover_processors
from data_pipeline.processing.processors.price_adjustment.factors import build_schedule
from data_pipeline.processing.processors.suspensions import ExcludeTradingSuspensions
from data_pipeline.processing.processors.price_adjustment.validation import EXCHANGE_ZONE, event_boundary
from data_pipeline.schemas import OHLCV_SCHEMA
from data_pipeline.security_master import adjustment_master_id, is_security_id, load_master, raw_master_id
from data_pipeline.storage.models import DatasetRef
from data_pipeline.storage.recipes import compact_metadata
from data_pipeline.storage.store import LocalDataStore

from .account import SimulationError
from .clock import BarClock


@dataclass(frozen=True)
class _Recipe:
    public_json: str
    snapshot: ActionSnapshot | None
    sessions: tuple
    partial_intervals: bool
    input_filters: tuple


@lru_cache(maxsize=4)
def _recipe(text):
    """Parse shared, potentially very large recipes once. Never expose their event lists."""
    specs = json.loads(text)
    registry = discover_processors()
    snapshot, sessions = None, ()
    partial_intervals, input_filters = False, []
    for spec in specs:
        name, version, config = spec["name"], spec["version"], spec["config"]
        if (name, version) == ("adjust_corporate_actions", "1"):
            snapshot = ActionSnapshot.from_dict(config["snapshot"])
        elif not registry.definition(name, version).causal:
            raise SimulationError(f"{name} has no causality guarantee. Choose a different pipeline.")
        if name in ("filter_time_window", ExcludeTradingSuspensions.name) and not sessions:
            input_filters.append(registry.create(name, version, config))
        if name.startswith("resample_") and "sessions" in config:
            sessions = tuple(config["sessions"])
            partial_intervals |= config.get("incomplete") == "aggregate_available"
    # Keep useful static parameters. Schedules, snapshots and arbitrary plugin
    # settings can contain future events or unrelated instruments.
    description = json.dumps([
        dict(name=s["name"], version=s["version"],
             config=s["config"] if s["name"] in ("scale_prices", "filter_time_window") else {})
        for s in specs
    ], sort_keys=True)
    return _Recipe(description, snapshot, sessions, partial_intervals, tuple(input_filters))


def recipe_name(text):
    labels = []
    for spec in json.loads(_recipe(text).public_json):
        name, config = spec["name"], spec["config"]
        if name == "scale_prices":
            labels.append(f"Scale prices × {config['factor']:g}")
        elif name == "filter_time_window":
            labels.append(f"{config['start_time']}–{config['end_time']} {config['timezone']}")
        elif name == "adjust_corporate_actions":
            labels.append("Splits and dividends")
        else:
            labels.append(name.replace("_", " ").capitalize())
    return " → ".join(labels)


@lru_cache(maxsize=16_384)
def _starting_factors(events, start, convention, reference_date, overnight):
    # The simulation clock moves, but the starting share units do not. Key
    # the two multipliers by the exact immutable events of this symbol,
    # never by its name or by the entire universe's action snapshot.
    applicable = [event for event in events
                  if event.status == "apply" and event_boundary(event, "bar_start", overnight=overnight) > start
                  and event.effective_at.astimezone(EXCHANGE_ZONE).date() <= reference_date]
    if not applicable:
        return None
    factors = build_schedule(applicable, convention, overnight=overnight)
    return factors.initial_price, factors.initial_volume


def _starting_units(frame, item, start):
    """Cancel every backward adjustment effective *after* the starting instant.

    The same denominator is used throughout the run. On later ex-dates this
    yields continuous returns in starting share units without changing an
    outstanding order or rewriting a previously seen price.
    """
    if not item.adjustment_json or frame.is_empty():
        return frame
    snapshot = _recipe(item.processors_json).snapshot
    if snapshot is None:
        raise SimulationError("Cannot establish starting units for this adjustment.")
    factors = _starting_factors(snapshot.events_for(item.request.symbol), start, item.timestamp_convention,
                                snapshot.reference_date, bool(snapshot.security_master))
    if factors is None:
        return frame
    price, volume = factors
    # Multiplication in storage followed by division here can turn an exact
    # $106 touch into $106.00000000000001. Remove floating-point residue
    # only from rebased values, well below the precision of the order ticket.
    return frame.with_columns(
        (pl.col("open", "high", "low", "close") / price).round_sig_figs(14),
        (pl.col("volume") / volume).round_sig_figs(14),
    )


@dataclass(frozen=True)
class SeriesChoice:
    """Only small identifiers are needed to populate menus for thousands of tickers."""
    request: DatasetRef

    @property
    def dataset_id(self):
        return self.request.dataset_id

    @property
    def pipeline_id(self):
        return self.request.pipeline_id

    @property
    def first_timestamp(self):
        return self.request.first_timestamp


@dataclass(frozen=True)
class _Event:
    when: datetime
    symbol: str
    opened: datetime
    is_close: bool
    # A partial aggregate may begin before it has any observed price.
    price: Decimal | None = None
    low: Decimal | None = None
    high: Decimal | None = None
    opening: Decimal | None = None
    volume: Decimal | None = None


def _matches(ref, query):
    return (query is None or (
        (query.provider is None or query.provider == ref.provider)
        and (query.symbol is None or query.symbol == ref.symbol)
        and (query.timeframe is None or query.timeframe == ref.timeframe)
        and (query.pipeline_id is None or query.pipeline_id == ref.pipeline_id)
        and (query.end is None or ref.first_timestamp < query.end)))


class SimulationPipeline:
    """An immutable clock and selection, including for deferred CSVs and background jobs.

    No mutation or vendor methods are forwarded. Public reads, including exact
    revision lookups, can return only the selected layer's completed bars.
    """

    def __init__(self, pipeline, run):
        self._base = pipeline
        self.run_id = run.run_id
        self.start, self.cutoff = run.start, run.now
        self.layer, self.provider = run.layer, run.provider
        self._refs = {ref.dataset_id: ref for ref in run.sources}
        self._symbols = run.by_symbol
        self._clocks = {}
        self._metadata = {}
        self.store = self
        self.data_dir = pipeline.store.data_dir
        self.catalog_path = pipeline.store.catalog_path
        self.validation_cache = pipeline.store.validation_cache

    @contextmanager
    def read_session(self):
        with self._base.read_session():
            yield self

    def check_selection(self, layer, provider, tickers):
        if (layer != self.layer or provider != self.provider
                or not set(tickers).issubset(self._symbols)):
            raise SimulationError("This request is outside the active simulation's data selection.")

    @property
    def simulation_context(self):
        return {"run_id": self.run_id, "starting_units_at": self.start.isoformat(),
                "cutoff": self.cutoff.isoformat()}

    def _item(self, dataset_id):
        ref = self._refs.get(dataset_id)
        if ref is None:
            raise DatasetNotFoundError("Revision is outside the active simulation.")
        item = self._base.get_metadata(dataset_id)
        r = item.request
        if (item.layer != self.layer or r.provider != self.provider or r.symbol != ref.symbol
                or r.timeframe != ref.timeframe or item.pipeline_id != ref.pipeline_id
                or item.first_timestamp != ref.first_timestamp):
            raise SimulationError("The pinned data identity changed. The simulation cannot use this revision.")
        return item

    def _clock(self, item):
        key = item.pipeline_id, item.request.timeframe
        if key not in self._clocks:
            sessions = _recipe(item.processors_json).sessions if item.pipeline_id else ()
            self._clocks[key] = BarClock(item.request.timeframe, sessions)
        return self._clocks[key]

    def validate_recipes(self):
        """Check each distinct processing pipeline once, before replacing an account."""
        with self.read_session():
            for ref in {r.pipeline_id: r for r in self._refs.values() if r.pipeline_id}.values():
                _recipe(self._item(ref.dataset_id).processors_json)

    def _visible_refs(self, query=None, tickers=None, *, by_symbol=False):
        if query is not None and query.layer != self.layer:
            return
        if query and query.symbol and query.provider is None and self.provider == "yahoo":
            query = replace(query, provider=self.provider)
        if query and query.symbol:
            refs = self._symbols.get(query.symbol, ())
        elif by_symbol and tickers is not None and len(tickers) < len(self._symbols):
            refs = chain.from_iterable(self._symbols.get(s, ()) for s in tickers)
        else:
            refs = self._refs.values()
        for ref in refs:
            if (not _matches(ref, query) or ref.first_timestamp > self.cutoff
                    or tickers is not None and ref.symbol not in tickers):
                continue
            key = ref.pipeline_id, ref.timeframe
            if key not in self._clocks:
                self._clock(self._item(ref.dataset_id))
            if self._clocks[key].completed(ref.first_timestamp, self.cutoff):
                yield ref

    def choices(self, query=None, *, tickers=None):
        """Menus and batch preparation must not materialize every ticker's prices."""
        with self.read_session():
            return [SeriesChoice(ref) for ref in self._visible_refs(query, tickers)]

    def ticker_periods(self, symbols):
        """Return exchange tickers through this clock, without retrospective aliases or future bounds."""
        if self.provider != "massive":
            return {}
        wanted = {s for s in symbols if is_security_id(s) and s in self._symbols}
        if not wanted:
            return {}
        groups, recipes = {}, {}
        with self.read_session():
            refs = self._visible_refs(tickers=wanted, by_symbol=True)
            for batch in batched(refs, 512):
                # Raw provenance belongs to individual revisions. Processed
                # feeds share a single pinned snapshot per immutable recipe.
                if self.layer == "raw" and type(self._base.store) is LocalDataStore:
                    self._base.store._prefetch_pins([ref.dataset_id for ref in batch])
                for ref in batch:
                    if self.layer == "raw":
                        key = raw_master_id(self._item(ref.dataset_id))
                    else:
                        if ref.pipeline_id not in recipes:
                            item = self._item(ref.dataset_id)
                            snapshot = _recipe(item.processors_json).snapshot
                            key = adjustment_master_id(item.adjustment_json)
                            if key != (snapshot.security_master if snapshot else None):
                                raise SimulationError("The pinned security history disagrees with its recipe.")
                            recipes[ref.pipeline_id] = key
                        key = recipes[ref.pipeline_id]
                    if key:
                        groups.setdefault(key, set()).add(ref.symbol)

        day = self.cutoff.astimezone(EXCHANGE_ZONE).date()
        periods = {}
        for key, selected in groups.items():
            master = load_master(self.data_dir, key)
            for symbol in selected:
                if symbol in periods:
                    raise SimulationError("Conflicting security histories for a pinned ticker.")
                rows = tuple((p.start, min(day, p.end), p.ticker)
                             for p in master.by_id.get(symbol, ()) if p.start <= day)
                if rows:
                    periods[symbol] = rows
        return periods

    def _screen_proof(self, query, symbols):
        """Verify visible pinned files and return only opaque revision identities.

        Projected bounds change on every close, and a live replacement can retire
        a pin. Neither changes the original bytes or simulation starting units.
        """
        sources = self._screen_sources(query, symbols)
        tokens = {}
        for symbol, (items, parents) in sources.items():
            raw = {p.dataset_id: p for p in parents}
            values = []
            for item in items:
                digest = sha256(self.start.isoformat().encode())
                for source in (item, *(raw[k] for k in item.parent_ids if k in raw)):
                    digest.update(compact_metadata(replace(source, active=True)).encode())
                values.append(digest.hexdigest())
            tokens[symbol] = tuple(values)
        return tokens

    def _screen_sources(self, query, symbols, *, verification=None):
        """Private, lock-scoped selection. Never publish unprojected metadata."""
        selected = {symbol: [] for symbol in symbols}
        parents = {symbol: {} for symbol in symbols}
        try:
            with self.read_session():
                refs = sorted(self._visible_refs(query, selected, by_symbol=True), key=lambda r: (r.first_timestamp, r.dataset_id))
                if type(self._base.store) is LocalDataStore:
                    self._base.store._prefetch_pins([ref.dataset_id for ref in refs], verification=verification)
                files = {}
                for ref in refs:
                    item = self._item(ref.dataset_id)
                    selected[ref.symbol].append(item)
                    files[item.dataset_id] = item
                    for parent in self._parents(item):
                        files[parent.dataset_id] = parents[ref.symbol][parent.dataset_id] = parent
                self._base.store._verify_files(files.values(), prefetch=True, verification=verification)
        except (DataPipelineError, OSError, pl.exceptions.PolarsError):
            raise SimulationError("Cannot verify the pinned screen data.") from None
        return {s: (tuple(items), tuple(parents[s].values())) for s, items in selected.items()}

    def _screen_window(self, items, start, end, *, timestamps_only=False, sessions=None):
        """Use the same completion clock and units as a full pinned read."""
        if end > self.cutoff:
            raise SimulationError("Screen cutoff exceeds the simulation clock.")
        frames = self._base.store._read_verified_window(
            items, start, end, timestamps_only=timestamps_only, sessions=sessions)
        for item in items:
            frame = frames.get(item.dataset_id)
            if frame is None:
                continue
            count = self._clock(item).prefix(frame["timestamp"], self.cutoff)
            if count < frame.height:
                frame = frame.head(count)
            frames[item.dataset_id] = frame if timestamps_only else _starting_units(frame, item, self.start)
        return frames

    def recipe_label(self, ref):
        return recipe_name(self._item(ref.dataset_id).processors_json)

    def _raw_parents(self, item):
        for parent_id in item.parent_ids:
            parent = self._base.get_metadata(parent_id)
            if (parent.layer != "raw" or parent.request.provider != self.provider
                    or parent.request.symbol != item.request.symbol):
                raise SimulationError("Invalid source lineage for the selected processed series.")
            yield parent

    def _parents(self, item):
        return (p for p in self._raw_parents(item) if self._clock(p).completed(p.first_timestamp, self.cutoff))

    def _project(self, item, stamps):
        """Redact bounds, quality records, lineage and recipes before any UI or manifest sees them."""
        if not len(stamps):
            raise DatasetNotFoundError("No completed bars are available for this revision.")
        parents = tuple(self._parents(item))
        omission_clock = self._clock(parents[0] if parents else item)
        quality = replace(item.quality, omitted_bars=tuple(
            bar for bar in item.quality.omitted_bars if omission_clock.completed(bar.timestamp, self.cutoff)))
        request = replace(item.request, start=stamps[0], end=stamps[-1] + timedelta(milliseconds=1))
        adjustment = item.adjustment_json
        if adjustment:
            original = json.loads(adjustment)
            adjustment = json.dumps(dict(basis=original["basis"], snapshot_checksum=original["snapshot_checksum"],
                                         units_at=self.start.isoformat()))
        return replace(item, request=request, first_timestamp=stamps[0], last_timestamp=stamps[-1],
                       row_count=len(stamps), created_at=min(item.created_at, self.cutoff),
                       parent_ids=tuple(p.dataset_id for p in parents), quality=quality, supersedes=(),
                       active=True, adjustment_json=adjustment,
                       processors_json=_recipe(item.processors_json).public_json if item.pipeline_id else "[]")

    def _validation_source(self, item):
        # Only processor validation sees the full recipe. Keep the projected
        # revision's bounds, omission history and exact visible parent IDs.
        original = self._item(item.dataset_id)
        return replace(item, processors_json=original.processors_json, adjustment_json=original.adjustment_json)

    def _parent_timestamps(self, source_id, parent_id):
        """Allow lineage checks without making raw prices readable by ID."""
        with self.read_session():
            source = self._item(source_id)
            if source.layer == "processed":
                for parent in self._parents(source):
                    if parent.dataset_id == parent_id:
                        stamps = self._base.read_dataset(parent_id)["timestamp"]
                        stamps = stamps.head(self._clock(parent).prefix(stamps, self.cutoff))
                        return self._project(parent, stamps), stamps
        raise DatasetNotFoundError("Parent is outside the simulation.")

    def get_metadata(self, dataset_id):
        if dataset_id not in self._metadata:
            self.read_dataset(dataset_id)
        return self._metadata[dataset_id]

    def list_datasets(self, query=None):
        items = []
        with self.read_session():
            for ref in self._visible_refs(query):
                item = self.get_metadata(ref.dataset_id)
                if not query or query.start is None or query.start <= item.last_timestamp:
                    items.append(item)
        return items

    list_coverage = list_datasets

    def read_dataset(self, dataset_id):
        with self.read_session():
            item = self._item(dataset_id)
            if not self._clock(item).completed(item.first_timestamp, self.cutoff):
                raise DatasetNotFoundError("No completed bars are available for this revision.")
            frame = self._base.read_dataset(dataset_id)
            frame = frame.head(self._clock(item).prefix(frame["timestamp"], self.cutoff))
            self._metadata[dataset_id] = self._project(item, frame["timestamp"])
            return _starting_units(frame, item, self.start)

    def read(self, query, *, columns=None):
        if query.include_history:
            raise RequestDataMismatchError("Read a single pinned revision by ID.")
        if columns is not None and (not columns or len(columns) != len(set(columns)) or set(columns) - set(OHLCV_SCHEMA)):
            raise RequestDataMismatchError("Select distinct canonical OHLCV columns.")
        frames, contracts = [], set()
        with self.read_session():
            for ref in self._visible_refs(query):
                frame = self.read_dataset(ref.dataset_id)
                item = self._metadata[ref.dataset_id]
                if query.start is not None and item.last_timestamp < query.start:
                    continue
                contracts.add((item.pipeline_id, item.contract))
                if len(contracts) > 1:
                    raise RequestDataMismatchError("Choose one timeframe and pipeline.")
                frames.append(frame)
        frame = pl.concat(frames).sort("symbol", "timestamp") if frames else pl.DataFrame(schema=OHLCV_SCHEMA)
        stamp = pl.col("timestamp").cast(pl.Datetime("us", "UTC"))
        if query.start is not None:
            frame = frame.filter(stamp >= query.start)
        if query.end is not None:
            frame = frame.filter(stamp < query.end)
        return frame.select(columns) if columns else frame

    def scan(self, query, *, columns=None):
        return self.read(query, columns=columns).lazy()

    def _opening_times(self, item, clock, frame, target):
        """Find when a partial aggregate's opening price actually became observable.

        An aggregate labelled 09:30 might start with a 09:35 print. Use only
        pinned input timestamps through the target to establish that delay.
        No parent prices or ranges are used for matching orders.
        """
        if frame.is_empty() or not item.pipeline_id:
            return None
        recipe = _recipe(item.processors_json)
        if not recipe.partial_intervals:
            return None
        starts = frame["timestamp"]
        if not clock.intraday:
            starts = pl.Series([clock.bounds(s)[0] for s in starts], dtype=starts.dtype)
        parts = []
        for parent in self._raw_parents(item):
            if parent.first_timestamp > target or parent.last_timestamp < starts[0]:
                continue
            times = self._base.read_dataset(parent.dataset_id).select("timestamp").filter(
                pl.col("timestamp").is_between(starts[0], target))
            for step in recipe.input_filters:
                if isinstance(step, ExcludeTradingSuspensions):
                    for order in step.orders:
                        if order.security_id == item.request.symbol:
                            times = times.filter(~pl.col("timestamp").is_between(order.start, order.end, closed="left"))
                else:
                    times = times.filter(step._window_mask())
            parts.append(times)
        if not parts:
            return [None] * frame.height
        return pl.DataFrame({"opened": starts}).join_asof(
            pl.concat(parts).sort("timestamp"), left_on="opened", right_on="timestamp", strategy="forward",
        )["timestamp"].to_list()

    def _events(self, symbol, timeframe, target):
        previous_close = None
        for ref in self._symbols[symbol]:
            if ref.timeframe != timeframe:
                continue
            with self.read_session():
                item = self._item(ref.dataset_id)
                clock = self._clock(item)
                if clock.bounds(item.first_timestamp)[0] > target or clock.completed(item.last_timestamp, self.cutoff):
                    continue
                frame = self._base.read_dataset(ref.dataset_id)
                stamps = frame["timestamp"]
                first = clock.prefix(stamps, self.cutoff)
                last = clock.prefix(stamps, target, opening=True)
                frame = _starting_units(frame.slice(first, last - first), item, self.start)
                price_times = self._opening_times(item, clock, frame, target)
            for i, (stamp, _, opening, high, low, close, volume) in enumerate(frame.iter_rows()):
                opened, closed = clock.bounds(stamp)
                if previous_close and opened < previous_close:
                    raise SimulationError(f"{symbol} has overlapping execution bars.")
                previous_close = closed
                price_time = opened if price_times is None else price_times[i]
                if closed <= target and (price_time is None or price_time >= closed):
                    raise SimulationError(f"Cannot verify the opening print for {symbol} at {opened.isoformat()}.")
                if self.cutoff < opened <= target and price_time != opened:
                    yield _Event(opened, symbol, opened, False)
                if price_time is not None and self.cutoff < price_time <= target:
                    yield _Event(price_time, symbol, opened, False, Decimal(str(opening)))
                if self.cutoff < closed <= target:
                    # The range and total volume are only observable now. Include
                    # the open even if the opening quote arrived on an earlier step.
                    yield _Event(closed, symbol, opened, True, Decimal(str(close)),
                                 Decimal(str(low)), Decimal(str(high)), Decimal(str(opening)), Decimal(str(volume)))

    def execution_events(self, run, target):
        symbols = set(run.positions) | {o.symbol for o in run.orders if o.pending}
        feeds = [self._events(s, run.execution_feed(s), target) for s in sorted(symbols)]
        # Settle the prior range before handling the next open at the same instant.
        return heapq.merge(*feeds, key=lambda e: (e.when, not e.is_close, e.symbol))
