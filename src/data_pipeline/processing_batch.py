"""Process a requested ticker set with pinned actions and durable batch reports."""

from collections import Counter
from datetime import UTC, datetime
from itertools import islice
import json
import os
from pathlib import Path
from time import monotonic
import warnings
from uuid import uuid4

import polars as pl

from .corporate_actions import ActionSnapshot, SnapshotStore, other_events_report
from .corporate_actions.cache import MassiveActionCache
from .corporate_actions.reference_closes import massive_reference_closes
from .corporate_actions.providers.massive import DEFAULT_ACTION_WORKERS
from .exceptions import DataAlreadyExistsError, DataPipelineError, DatasetNotFoundError, ProcessingError
from .massive_identities import require_vendor_tickers, verify_security_inputs
from .security_master import load_master, raw_master_id
from .storage.recipes import recipe_session
from .processing.processors.price_adjustment import AdjustCorporateActions
from .processing.processors.price_adjustment.validation import action_date


def pin_actions(data_dir, specs, *, provider=None):
    """Validate and store the exact action evidence once per processing request."""
    steps = [step for step in specs if step["name"] == AdjustCorporateActions.name]
    if not steps:
        return None
    if len(steps) > 1:
        raise ProcessingError("Only one corporate-action adjustment step is allowed per pipeline.")
    if provider == "yahoo":
        raise ProcessingError("Yahoo raw prices may already contain split adjustments. "
                              "Use a source with verified unadjusted OHLCV.")
    snapshot = ActionSnapshot.from_dict(steps[0]["config"]["snapshot"])
    if snapshot.security_master:
        master = load_master(data_dir, snapshot.security_master)
        if any(c.security_id not in master.by_id for c in snapshot.coverage):
            raise ProcessingError("The snapshot includes an ID absent from its pinned security master.")
    SnapshotStore(data_dir / "corporate_actions").save(snapshot)
    return snapshot


def action_bounds_for_inputs(parents):
    """Return each ticker's first session and the selection's shared last session."""
    starts = {}
    for item in parents:
        symbol = item.request.symbol
        first = action_date(item.first_timestamp, item.timestamp_convention, overnight=bool(raw_master_id(item)))
        starts[symbol] = min(first, starts.get(symbol, first))
    reference = max((action_date(item.last_timestamp, item.timestamp_convention, overnight=bool(raw_master_id(item)))
                     for item in parents), default=None)
    return starts, reference


def with_massive_actions(app, parents, pipeline, *, action_workers=DEFAULT_ACTION_WORKERS,
                         action_progress=None, refresh_actions=False):
    """Pin one common reference date before any filtering or resampling."""
    from .corporate_actions.providers import MassiveActionProvider
    from .providers import MassiveProvider

    providers = {item.request.provider for item in parents}
    if "massive" not in providers or any(step["name"] == AdjustCorporateActions.name
                                         for step in pipeline.identities):
        return pipeline
    if len(providers) != 1:
        raise ProcessingError("Process Massive inputs separately to apply automatic corporate actions.")
    require_vendor_tickers(parents)
    if any(item.adjustment_json or item.source_basis == "vendor_adjusted" for item in parents):
        raise ProcessingError("Automatic adjustment requires unadjusted Massive inputs.")
    starts, reference = action_bounds_for_inputs(parents)
    client = app.providers.get("massive") if "massive" in app.providers.names() else None
    provider = (MassiveActionProvider(client=client) if isinstance(client, MassiveProvider)
                else MassiveActionProvider())
    snapshot = provider.fetch(sorted(starts), min(starts.values()), reference,
                              source_basis="unadjusted", coverage_starts=starts,
                              workers=action_workers, progress=action_progress,
                              reference_closes=massive_reference_closes(app.store, starts),
                              cache=MassiveActionCache(app.store.data_dir), refresh=refresh_actions)
    return pipeline.prepend(AdjustCorporateActions(snapshot))


def prepare_processing(app, inputs, pipeline, adjust_corporate_actions, **action_options):
    if not adjust_corporate_actions or any(step["name"] == AdjustCorporateActions.name
                                           for step in pipeline.identities):
        return pipeline
    parents = []
    with app.read_session():
        for symbol, ids in inputs.items():
            for dataset_id in [ids] if isinstance(ids, str) else ids:
                try:
                    item = app.get_metadata(dataset_id)
                except DatasetNotFoundError:
                    # The execution pass reports invalid selections per ticker.
                    continue
                if item.active and item.layer == "raw" and item.request.symbol == symbol:
                    parents.append(item)
    return with_massive_actions(app, parents, pipeline, **action_options)


def _sample(frame):
    # A zero-copy slice can retain all of a large ticker's source buffers.
    return pl.DataFrame(frame.head(100).rows(), schema=frame.schema, orient="row")


def _process_ticker(app, pipeline, symbol, raw_ids, *, preview, resume, snapshot):
    if not raw_ids:
        raise ProcessingError("No raw batches selected for this ticker.")
    previous = app.store._verified_output(symbol, raw_ids, pipeline.fingerprint) if resume else None
    if previous:
        pipeline.verify_identities()
        parents, output = previous
        verify_security_inputs(parents, snapshot)
        status = "Already processed"
    else:
        parents, source = app.store.read_raw_inputs(raw_ids)
        if any(parent.request.symbol != symbol for parent in parents):
            raise ProcessingError("Selected raw batches do not match the requested ticker.")
        verify_security_inputs(parents, snapshot)
        if snapshot and parents[0].request.provider == "yahoo":
            raise ProcessingError(
                "Yahoo raw prices may already contain split adjustments. "
                "Use a source with verified unadjusted OHLCV for corporate-action processing."
            )
        if preview:
            result = pipeline.run(source, parents[0].contract)
            return dict(status="Preview", input_rows=source.height, input_timeframe=parents[0].contract.timeframe,
                        output_rows=result.frame.height, output_timeframe=result.contract.timeframe,
                        adjustment_json=result.contract.adjustment_json, before=_sample(source),
                        after=_sample(result.frame))
        try:
            output = app._process_loaded(parents, source, pipeline)
            status = "Saved"
        except DataAlreadyExistsError:
            # Another writer can finish a ticker between bounded sessions.
            previous = app.store._verified_output(symbol, raw_ids, pipeline.fingerprint)
            if not previous:
                raise
            _, output = previous
            status = "Already processed"
    return dict(input_rows=sum(p.row_count for p in parents), input_timeframe=parents[0].contract.timeframe,
               status=status, dataset_id=output.dataset_id, rows=output.row_count,
               output_timeframe=output.contract.timeframe, adjustment_json=output.contract.adjustment_json)


def _write_report(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            json.dump(report, handle, sort_keys=True, indent=2, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def process_many(app, inputs, *, processors=(), preview=False, adjust_corporate_actions=True,
                 progress=None, should_stop=None, **action_options):
    """Report one result per attempted ticker. Stopping leaves the rest unattempted.

    The saved report keeps the requested order and complete pinned recipe even
    when interrupted. Progress and cancellation run between ticker commits.
    """
    for name, callback in (("progress", progress), ("should_stop", should_stop)):
        if callback is not None and not callable(callback):
            raise ValueError(f"{name} must be callable.")
    inputs = {ticker: [ids] if isinstance(ids, str) else list(ids) for ticker, ids in inputs.items()}
    pipeline = app.prepare_processing(inputs, processors=processors,
                                      adjust_corporate_actions=adjust_corporate_actions,
                                      **action_options)
    specs = pipeline.identities
    snapshot = pin_actions(app.store.data_dir, specs)
    other_events = other_events_report(snapshot, inputs) if snapshot else []
    path = None if preview else Path(app.store.data_dir) / "processing_reports" / f"{uuid4().hex}.json"
    results = []
    counts = Counter()
    total = len(inputs)
    started = monotonic()

    def notify(ticker):
        if progress is None:
            return
        elapsed = monotonic() - started
        completed = len(results)
        remaining = total - completed
        progress(dict(total=total, completed=completed, ticker=ticker, elapsed_seconds=elapsed,
                      saved=counts["Saved"], skipped=counts["Already processed"],
                      failed=counts["Failed"], previewed=counts["Preview"],
                      tickers_per_minute=60 * completed / elapsed if elapsed else 0.,
                      eta_seconds=(remaining * elapsed / completed if completed else None) if remaining else 0.,
                      report_path=str(path) if path else None))

    pending = iter(inputs.items())
    try:
        notify(None)
        with recipe_session():
            candidates = set() if preview or not specs else app.store._processed_symbols(pipeline.fingerprint)
            stopping = False
            while len(results) < total and not stopping:
                # A session only shares the lock, connection and validation cache.
                # Each published file has its own durable transaction.
                session = app.store.read_session if preview else app.store._processing_session
                deadline = monotonic() + 0.75
                with session():
                    for symbol, raw_ids in islice(pending, 32):
                        if should_stop is not None and should_stop():
                            stopping = True
                            break
                        row = {"symbol": symbol, "status": "Failed"}
                        with warnings.catch_warnings(record=True) as captured:
                            warnings.simplefilter("always")
                            try:
                                if not specs:
                                    raise ProcessingError("Select at least one processor for these inputs.")
                                row.update(_process_ticker(app, pipeline, symbol, raw_ids, preview=preview,
                                                           resume=symbol in candidates, snapshot=snapshot))
                            except Exception as error:
                                row["error"] = str(error)
                                if raw_ids and all(isinstance(uid, str) for uid in raw_ids):
                                    row["input_ids"] = raw_ids
                                    try:
                                        row["input_timeframe"] = app.get_metadata(raw_ids[0]).request.timeframe
                                    except DataPipelineError:
                                        pass  # Keep the original error for missing or corrupt inputs.
                            row["warnings"] = list(dict.fromkeys(str(item.message) for item in captured))
                        results.append(row)
                        counts[row["status"]] += 1
                        notify(symbol)
                        if monotonic() >= deadline:
                            break
    finally:
        # Streamlit reruns and Stop use BaseException. Flush the report after
        # releasing the catalog lock, then let the control signal propagate.
        report = {"created_at": datetime.now(UTC).isoformat(), "pipeline_id": pipeline.fingerprint,
                  "processors": specs, "requested_tickers": list(inputs), "stopped": len(results) < total,
                  "snapshot_checksums": [snapshot.checksum] if snapshot else [],
                  "other_events": other_events, "results": results}
        if path:
            _write_report(path, report)
            report["report_path"] = str(path)
    return report
