"""Independent ticker downloads, with serialized planning and publication."""

from __future__ import annotations

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import datetime
import json
from threading import Event, Lock
from time import monotonic
from typing import TYPE_CHECKING, Callable

import polars as pl

from .exceptions import EmptyDataError, InvalidDataRequestError
from .fetch_planning import plan_fetch, plan_missing_fetch
from .models import DataQuery, DataRequest
from .providers import MassiveProvider, ProviderRegistry, YFinanceProvider
from .providers.massive import _validate_request_interval
from .quality import merge_quality

DEFAULT_MASSIVE_WORKERS = 8
MAX_MASSIVE_WORKERS = 32


if TYPE_CHECKING:
    from .api import DataPipeline


@dataclass(frozen=True)
class FetchOutcome:
    ticker: str
    status: str
    dataset_ids: tuple[str, ...] = ()
    row_count: int = 0
    quality: dict | None = None
    error_type: str | None = None
    error_message: str | None = None
    requested_start: datetime | None = None
    requested_end: datetime | None = None
    fetch_start: datetime | None = None
    fetch_end: datetime | None = None
    first_timestamp: datetime | None = None
    last_timestamp: datetime | None = None
    replaced_dataset_ids: tuple[str, ...] = ()
    fetch_ranges: tuple[dict, ...] = ()
    fetched_row_count: int = 0
    warning_message: str | None = None


@dataclass(frozen=True)
class BatchFetchReport:
    outcomes: tuple[FetchOutcome, ...]

    @property
    def ok(self):
        return all(item.status not in ("failed", "empty") for item in self.outcomes)

    def to_frame(self) -> pl.DataFrame:
        return pl.DataFrame([
            {"ticker": item.ticker, "status": item.status, "row_count": item.row_count,
             "dataset_ids": ", ".join(item.dataset_ids), "error_type": item.error_type,
             "error_message": item.error_message,
             "quality": json.dumps(item.quality) if item.quality is not None else None,
             "requested_start": item.requested_start, "requested_end": item.requested_end,
             "fetch_start": item.fetch_start, "fetch_end": item.fetch_end,
             "first_timestamp": item.first_timestamp, "last_timestamp": item.last_timestamp,
             "replaced_dataset_ids": ", ".join(item.replaced_dataset_ids),
             "fetch_ranges": json.dumps(item.fetch_ranges), "fetched_row_count": item.fetched_row_count,
             "warning_message": item.warning_message}
            for item in self.outcomes
        ], schema={"ticker": pl.String, "status": pl.String, "row_count": pl.Int64,
                   "dataset_ids": pl.String, "error_type": pl.String, "error_message": pl.String,
                   "quality": pl.String, "requested_start": pl.Datetime("us", "UTC"),
                   "requested_end": pl.Datetime("us", "UTC"), "fetch_start": pl.Datetime("us", "UTC"),
                   "fetch_end": pl.Datetime("us", "UTC"), "first_timestamp": pl.Datetime("us", "UTC"),
                   "last_timestamp": pl.Datetime("us", "UTC"), "replaced_dataset_ids": pl.String,
                   "fetch_ranges": pl.String, "fetched_row_count": pl.Int64, "warning_message": pl.String})


def _quality_warning(quality, request):
    recorded = {bar.timestamp for bar in quality.omitted_bars
                if request.start <= bar.timestamp < request.end}
    if recorded:
        return (f"Dataset provenance records {len(recorded)} excluded bar timestamp(s) in the requested range. "
                "See quality for original reasons. Fetch success or stored-range coverage does not certify "
                "complete data; strict research must pass calendar and source-coverage validation.")
    return None


def fetch_many(pipeline: DataPipeline, *, tickers, start, end, timeframe="1d",
               provider="yahoo", skip_missing_ohlc: bool | None = None,
               skip_invalid_bars: bool | None = None,
               massive_request_interval_seconds: float | None = None,
               massive_workers: int | None = None,
               overlap_policy: str = "error",
               progress: Callable[[dict], None] | None = None) -> BatchFetchReport:
    """Save each ticker independently, recording ordinary failures and quality.

    ``None`` preserves the pipeline's registered provider configuration. An
    explicit Yahoo skip setting uses a separate provider for this batch only,
    preserving the other policy and timeout from the registered provider.
    Massive uses up to 8 workers by default, sharing one batch-local provider;
    an explicit interval overrides its configured value without changing the registry.
    ``error`` keeps strict overlap rejection. ``refresh_overlap`` skips covered
    requests and otherwise fetches the union with overlapping active raw batches,
    atomically superseding them only after preserving all their stored timestamps.
    ``fetch_missing`` requests only uncovered subranges and merges those bars
    with verified local originals in one publication per ticker. Empty subranges
    are reported; a nonempty failure publishes nothing for that ticker.
    ``progress`` is a best-effort observer receiving copied event dictionaries;
    ordinary observer errors cannot cancel or misreport a storage transaction.
    Interrupts and SystemExit propagate instead of becoming ticker failures.
    """
    if overlap_policy not in ("error", "refresh_overlap", "fetch_missing"):
        raise InvalidDataRequestError("overlap_policy must be 'error', 'refresh_overlap', or 'fetch_missing'.")
    if progress is not None and not callable(progress):
        raise InvalidDataRequestError("progress must be callable or None.")
    if isinstance(tickers, (str, bytes)):
        raise InvalidDataRequestError("Supply a list of ticker symbols.")
    tickers = tuple(tickers)
    if not tickers:
        raise InvalidDataRequestError("Supply at least one ticker.")
    massive = isinstance(provider, str) and provider.strip().lower() == "massive"
    if massive_workers is not None:
        if not massive:
            raise InvalidDataRequestError("massive_workers is a Massive-specific setting.")
        if type(massive_workers) is not int or not 1 <= massive_workers <= MAX_MASSIVE_WORKERS:
            raise InvalidDataRequestError(f"massive_workers must be an integer from 1 to {MAX_MASSIVE_WORKERS}.")
    if massive_request_interval_seconds is not None:
        if not massive:
            raise InvalidDataRequestError("massive_request_interval_seconds is a Massive-specific setting.")
        try:
            massive_request_interval_seconds = _validate_request_interval(massive_request_interval_seconds)
        except ValueError as exc:
            raise InvalidDataRequestError(str(exc)) from None
    if skip_missing_ohlc is not None or skip_invalid_bars is not None:
        if provider.strip().lower() != "yahoo":
            raise InvalidDataRequestError("skip_missing_ohlc and skip_invalid_bars are Yahoo-specific settings.")
        # Import at call time: the public DataPipeline API delegates here.
        from .api import DataPipeline

        current = pipeline.providers.get("yahoo")
        options = {name: getattr(current, name, default) for name, default in
                   (("timeout", 10.0), ("skip_missing_ohlc", False), ("skip_invalid_bars", False))}
        if skip_missing_ohlc is not None:
            options["skip_missing_ohlc"] = skip_missing_ohlc
        if skip_invalid_bars is not None:
            options["skip_invalid_bars"] = skip_invalid_bars
        pipeline = DataPipeline(pipeline.store.data_dir, providers=ProviderRegistry({
            "yahoo": YFinanceProvider(**options),
        }))
    workers = min(len(tickers), massive_workers or DEFAULT_MASSIVE_WORKERS) if massive else 0
    batch = _Batch(pipeline, len(tickers), overlap_policy, progress, massive_request_interval_seconds)
    return batch.run(tickers, workers, start=start, end=end, timeframe=timeframe, provider=provider)


class _Ticker:
    """All mutable range, outcome and publication state belongs to the calling thread."""

    def __init__(self, index, ticker):
        self.index = index
        self.symbol = str(ticker)
        self.ranges = []
        self.details = {}
        self.chunks = []
        self.position = 0

    def plan(self, pipeline, request, policy):
        self.request = request
        self.symbol = request.symbol
        self.details.update(requested_start=request.start, requested_end=request.end)
        self.supersedes = ()
        self.requests = (request,)
        if policy != "error":
            existing = pipeline.list_datasets(DataQuery(
                layer="raw", dataset=request.dataset, provider=request.provider,
                symbol=request.symbol, timeframe=request.timeframe,
            ))
            if policy == "fetch_missing":
                plan = plan_missing_fetch(request, existing)
                self.requests, self.merge_request = plan.fetch_requests, plan.merge_request
            else:
                plan = plan_fetch(request, existing)
                self.requests = (plan.fetch_request,) if plan.fetch_request is not None else ()
            self.supersedes = plan.supersedes
            if not self.requests:
                covering = plan.existing_dataset_ids
                quality = merge_quality([item.quality for item in existing if item.dataset_id in covering])
                quality_data = json.loads(json.dumps(asdict(quality), default=lambda value: value.isoformat()))
                return FetchOutcome(self.symbol, "skipped", covering, quality=quality_data,
                                    warning_message=_quality_warning(quality, request), **self.details)
        self.ranges = [{"start": item.start.isoformat(), "end": item.end.isoformat(),
                        "status": "pending", "row_count": 0} for item in self.requests]
        self.details.update(fetch_start=self.requests[0].start, fetch_end=self.requests[-1].end)
        return None

    def receive(self, result, policy):
        """Collect one range, allowing empty gaps only in a local merge."""
        record = self.ranges[self.position]
        try:
            fetched = result()
            if policy == "fetch_missing" and fetched.frame.is_empty():
                raise EmptyDataError("Provider returned no bars for this missing range.")
        except EmptyDataError:
            if policy != "fetch_missing":
                raise
            record["status"] = "empty"
        else:
            record.update(status="fetched", row_count=fetched.frame.height)
            self.details["fetched_row_count"] = self.details.get("fetched_row_count", 0) + fetched.frame.height
            self.chunks.append((self.requests[self.position], fetched))
        self.position += 1

    def publish(self, store, policy):
        if policy == "fetch_missing":
            if not self.chunks:
                raise EmptyDataError("No bars returned for any missing range; existing data was preserved.")
            result = store.merge_raw(self.merge_request, self.chunks, supersedes=self.supersedes)
            empty_count = len(self.ranges) - len(self.chunks)
            if empty_count:
                self.details["warning_message"] = (
                    f"{empty_count} missing range(s) returned no bars. "
                    "Only returned bars and existing history were saved; see fetch_ranges for the empty ranges."
                )
            status = "merged" if self.supersedes else "saved"
        else:
            (target, fetched), = self.chunks
            if self.supersedes:
                result = store.refresh_raw(target, fetched.frame, supersedes=self.supersedes, quality=fetched.quality)
                status = "refreshed"
            else:
                result = store.write_raw(target, fetched.frame, quality=fetched.quality)
                status = "saved"
        quality_warning = _quality_warning(result.quality, self.request)
        if quality_warning:
            self.details["warning_message"] = " ".join(filter(None, [self.details.get("warning_message"), quality_warning]))
        return FetchOutcome(
            self.symbol, status, (result.dataset_id,), result.row_count, quality=json.loads(result.to_json())["quality"],
            first_timestamp=result.first_timestamp, last_timestamp=result.last_timestamp,
            replaced_dataset_ids=self.supersedes, fetch_ranges=tuple(deepcopy(self.ranges)), **self.details,
        )

    def failure(self, exc, policy):
        if self.position < len(self.ranges) and self.ranges[self.position]["status"] == "fetching":
            self.ranges[self.position]["status"] = "failed"
        status = "empty" if policy != "error" and isinstance(exc, EmptyDataError) else "failed"
        return FetchOutcome(self.symbol, status, error_type=type(exc).__name__, error_message=str(exc),
                            fetch_ranges=tuple(deepcopy(self.ranges)), **self.details)


class _Batch:
    """Bound downloads in flight. Only the coordinator plans, publishes and notifies."""

    def __init__(self, pipeline, total, policy, progress, interval):
        self.pipeline = pipeline
        self.policy = policy
        self.progress = progress
        self.interval = interval
        self.outcomes = [None] * total
        self.pending = {}
        self.pool = None
        self.adapter = None
        self.cancel = Event()
        self.lock = Lock()
        self.started = monotonic()
        self.completed = self.responses = self.downloaded = 0

    def record_response(self, byte_count):
        with self.lock:
            self.responses += 1
            self.downloaded += byte_count

    def notify(self, job, status="fetching"):
        if self.progress is None:
            return
        event = {"ticker": job.symbol, "index": job.index, "total": len(self.outcomes), "status": status,
                 "requested_start": job.details.get("requested_start"),
                 "requested_end": job.details.get("requested_end"), "fetch_ranges": deepcopy(job.ranges)}
        if self.pool is not None:
            with self.lock:
                responses, downloaded = self.responses, self.downloaded
            elapsed = max(0., monotonic() - self.started)
            remaining = len(self.outcomes) - self.completed
            event.update(completed=self.completed, elapsed_seconds=elapsed,
                         tickers_per_minute=self.completed * 60 / elapsed if elapsed else 0.,
                         eta_seconds=elapsed * remaining / self.completed if self.completed else None,
                         downloaded_bytes=downloaded, requests_completed=responses,
                         bytes_per_second=downloaded / elapsed if elapsed else 0.)
        try:
            self.progress(event)
        except Exception:
            # Observer failures cannot change the status of a committed transaction.
            pass

    def provider(self, request):
        if request.provider != "massive":
            return self.pipeline.providers.get(request.provider)
        if self.adapter is None:
            adapter = self.pipeline.providers.get("massive")
            if isinstance(adapter, MassiveProvider):
                adapter = adapter.with_request_interval(self.interval)
                adapter.cancel_event = self.cancel
                if self.progress is not None:
                    adapter.on_response = self.record_response
            elif self.interval is not None:
                raise InvalidDataRequestError("Massive request pacing requires a MassiveProvider.")
            self.adapter = adapter
        return self.adapter

    def advance(self, job, *, request_args=None, future=None):
        """Advance through local steps until another download is required or the ticker is finished."""
        try:
            outcome = None
            if future is None:
                request = DataRequest(**request_args)
                outcome = job.plan(self.pipeline, request, self.policy)
                if outcome is None:
                    self.notify(job)
                    job.adapter = self.provider(request)
            else:
                job.receive(future.result, self.policy)
                if self.policy == "fetch_missing":
                    self.notify(job)
            if outcome is None:
                while job.position < len(job.requests):
                    gap = job.requests[job.position]
                    job.ranges[job.position]["status"] = "fetching"
                    self.notify(job)
                    if self.pool is not None:
                        pending = self.pool.submit(job.adapter.fetch_result, gap)
                        self.pending[pending] = job
                        return
                    job.receive(lambda: job.adapter.fetch_result(gap), self.policy)
                    if self.policy == "fetch_missing":
                        self.notify(job)
                outcome = job.publish(self.pipeline.store, self.policy)
        except Exception as exc:
            outcome = job.failure(exc, self.policy)
        self.outcomes[job.index - 1] = outcome
        self.completed += 1
        self.notify(job, outcome.status)

    def collect(self):
        # A heartbeat keeps elapsed time and speed current during a long
        # multi-page request, including waits for the shared rate limit.
        done, _ = wait(self.pending, timeout=0.5 if self.progress else None, return_when=FIRST_COMPLETED)
        if not done:
            self.notify(next(iter(self.pending.values())))
        for future in done:
            self.advance(self.pending.pop(future), future=future)

    def run(self, tickers, workers, **bounds):
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="massive") if workers else None
        try:
            for index, ticker in enumerate(tickers, 1):
                job = _Ticker(index, ticker)
                # Replan duplicate symbols after the previous publication. A stale
                # second merge plan could otherwise target superseded revisions.
                while self.pending and (len(self.pending) >= workers or any(
                        other.symbol == job.symbol.strip() for other in self.pending.values())):
                    self.collect()
                self.advance(job, request_args=dict(symbol=ticker, **bounds))
            while self.pending:
                self.collect()
        finally:
            if self.pool is not None:
                self.cancel.set()
                self.pool.shutdown(wait=True, cancel_futures=True)
                if isinstance(self.adapter, MassiveProvider):
                    self.adapter.on_response = None
        return BatchFetchReport(tuple(self.outcomes))
