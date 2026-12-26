"""Rebuild Massive daily, 15m, 1h and 4h outputs from one offline action snapshot.

Run again with the same arguments to resume. Each ticker is committed independently
and process_many checks the recipe, active parents and files before skipping it.
The historical recipes and outputs are left intact. No provider calls are made.
Exit codes: 0 fully verified, 1 per-ticker failures or pending outputs, 2 invalid
arguments, 3 integrity failure or fatal error. Verification-only reports go
under OUTPUT/verification so partial progress can be checked during a rebuild.
"""

from argparse import ArgumentParser
import csv
from datetime import UTC, date, datetime
import json
import os
from pathlib import Path
import sys
from time import monotonic

if __name__ == "__main__":
    # Each call transforms a single symbol. Keep the thread pool small.
    os.environ.setdefault("POLARS_MAX_THREADS", "2")

from data_pipeline import DataPipeline, DataQuery
from data_pipeline.corporate_actions.providers import import_snapshot
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.processing import Pipeline, ResampleRegularHours1h, ResampleRegularHours4h
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.processing.processors.price_adjustment.validation import action_date
from data_pipeline.processing.processors.suspensions import ExcludeTradingSuspensions
from data_pipeline.processing.registry import discover_processors
from data_pipeline.security_master import raw_master_id


FIRST, LAST = date(2021, 12, 31), date(2026, 12, 24)
SOURCES = {"15m": "15m", "1d": "1d", "1h": "15m", "4h": "15m"}
RESAMPLERS = {"1h": ResampleRegularHours1h, "4h": ResampleRegularHours4h}


def _save(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temp.replace(path)


def _groups(app, timeframe, path):
    symbols = path.read_text(encoding="utf-8-sig").replace(",", " ").split()
    groups = {symbol: [] for symbol in symbols}
    if not groups:
        raise ValueError(f"No tickers in {path}")
    query = DataQuery(layer="raw", provider="massive", timeframe=timeframe)
    for item in app.list_datasets(query):
        symbol = item.request.symbol
        if symbol in groups:
            overnight = bool(raw_master_id(item))
            if timeframe == "15m" and (
                action_date(item.first_timestamp, item.timestamp_convention, overnight=overnight) < FIRST
                or action_date(item.last_timestamp, item.timestamp_convention, overnight=overnight) > LAST
            ):
                raise ValueError(f"{symbol} has 15m bars outside the {FIRST} to {LAST} session schedule.")
            groups[symbol].append(item.dataset_id)
    return groups


def _native_bounds(app, parents, orders):
    """Derive the exact retained keys for affected symbols from the source files."""
    if not orders:
        return (sum(p.row_count for p in parents), min(p.first_timestamp for p in parents),
                max(p.last_timestamp for p in parents))
    stamps = [stamp for p in parents for stamp in app.read_dataset(p.dataset_id)["timestamp"]
              if not any(o.start <= stamp < o.end for o in orders)]
    return len(stamps), min(stamps, default=None), max(stamps, default=None)


def _verify(app, timeframe, groups, recipe, adjustment, report, out, *, suspension_filter=None):
    """Re-read catalog identities, file checksums and pinned parent lineage in batches."""
    query = DataQuery(layer="processed", provider="massive", timeframe=timeframe,
                      pipeline_id=recipe.fingerprint)
    sources = app.store.verify_snapshot_sources(query, tuple(groups))
    results = {r["symbol"]: r for r in report.get("results", ())}
    orders = {}
    if suspension_filter is not None:
        for order in suspension_filter.orders:
            orders.setdefault(order.security_id, []).append(order)
    errors = {}
    invalid = {}
    rows = 0
    with (out / f"{timeframe}-verified.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["symbol", "dataset_id", "parent_ids", "rows", "first_utc", "last_utc", "sha256"])
        for symbol, ids in groups.items():
            outputs, parents = sources[symbol]
            row = results.get(symbol, {})
            if not outputs and (not report or row.get("status") == "Failed"):
                errors[symbol] = row.get("error", "No active output for this recipe.")
            elif len(outputs) != 1:
                invalid[symbol] = f"Expected one active output, found {len(outputs)}."
            elif (outputs[0].parent_ids != tuple(ids) or any(not p.active for p in parents)
                  or outputs[0].adjustment_json != adjustment or outputs[0].pipeline_id != recipe.fingerprint
                  or (report and row.get("dataset_id") != outputs[0].dataset_id)):
                invalid[symbol] = "Output, raw parents or action snapshot differ from this selection."
            elif timeframe not in RESAMPLERS and (
                    outputs[0].row_count, outputs[0].first_timestamp, outputs[0].last_timestamp
            ) != _native_bounds(app, parents, orders.get(symbol)):
                invalid[symbol] = "Native adjustment changed the row count or timestamp bounds."
            else:
                item, = outputs
                rows += item.row_count
                writer.writerow([symbol, item.dataset_id, " ".join(ids), item.row_count,
                                 item.first_timestamp.isoformat(), item.last_timestamp.isoformat(),
                                 item.checksum_sha256])
    _save(out / f"{timeframe}-failures.json", errors)
    _save(out / f"{timeframe}-invalid.json", invalid)
    return dict(verified=len(groups) - len(errors) - len(invalid), failed=len(errors),
                invalid=len(invalid), rows=rows)


def _feed(app, timeframe, groups, recipe, adjustment, out, verify_only, *, suspension_filter=None):
    def update(stage, **event):
        status = dict(timestamp=datetime.now(UTC).isoformat(), stage=stage, timeframe=timeframe,
                      pipeline_id=recipe.fingerprint, requested=len(groups), **event)
        _save(out / "status.json", status)
        print(json.dumps(status), flush=True)

    last = 0

    def progress(event):
        nonlocal last
        if event["completed"] in (0, len(groups)) or monotonic() - last >= 5:
            update("processing", **event)
            last = monotonic()

    report = {}
    summary = dict(pipeline_id=recipe.fingerprint, requested=len(groups))
    if not verify_only:
        report = app.process_many(groups, processors=recipe, adjust_corporate_actions=False, progress=progress)
        summary.update(report_path=report["report_path"],
                       saved=sum(r["status"] == "Saved" for r in report["results"]),
                       reused=sum(r["status"] == "Already processed" for r in report["results"]),
                       warned=sum(bool(r["warnings"]) for r in report["results"]))
    update("verifying")
    if suspension_filter is not None:
        summary["suspension_filter"] = suspension_filter.config
    checked = _verify(app, timeframe, groups, recipe, adjustment, report, out, suspension_filter=suspension_filter)
    update("verified", **checked)
    return {**summary, **checked}


def _run(args, out):
    app = DataPipeline(args.data_dir)
    snapshot = import_snapshot(args.snapshot.read_bytes())
    if snapshot.source != "massive":
        raise ValueError("A Massive corporate-action snapshot is required.")
    step = AdjustCorporateActions(snapshot)
    adjustment = step.timing.adjustment_json
    inputs = dict.fromkeys(SOURCES[feed] for feed in args.feeds)
    groups = {tf: _groups(app, tf, getattr(args, "tickers_" + tf)) for tf in inputs}
    suspended = None
    if args.suspensions:
        if "15m" not in args.feeds:
            raise ValueError("The suspension filter needs a native 15m output.")
        suspended = discover_processors().create(ExcludeTradingSuspensions.name, ExcludeTradingSuspensions.version,
                                                 json.loads(args.suspensions.read_text()))
        if suspended.security_master != snapshot.security_master or any(
                snapshot.coverage_for(order.security_id) is None for order in suspended.orders):
            raise ValueError("Suspension orders do not match the selected security history snapshot.")
    summary = dict(snapshot=snapshot.checksum, reference_date=snapshot.reference_date.isoformat(), feeds={})
    path = out / "summary.json"
    _save(path, summary)
    native = Pipeline([step])
    for tf in dict.fromkeys(args.feeds):
        print(f"Preparing {tf} with snapshot {snapshot.checksum}", flush=True)
        recipe = native
        filt = suspended if SOURCES[tf] == "15m" else None
        if filt is not None:
            recipe = Pipeline([step, filt])
        if tf in RESAMPLERS:
            recipe = Pipeline([step, *([filt] if filt else []),
                               RESAMPLERS[tf].for_dates(FIRST, LAST, incomplete="aggregate_available")])
        summary["feeds"][tf] = _feed(app, tf, groups[SOURCES[tf]], recipe, adjustment, out, args.verify_only,
                                     suspension_filter=filt)
        _save(path, summary)
    failed = sum(record["failed"] for record in summary["feeds"].values())
    invalid = sum(record["invalid"] for record in summary["feeds"].values())
    _save(out / "status.json", dict(stage="finished", failed=failed, invalid=invalid, summary=str(path)))
    return 3 if invalid else int(bool(failed))


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--tickers-15m", type=Path, required=True)
    parser.add_argument("--tickers-1d", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--feeds", nargs="+", choices=list(SOURCES), default=list(SOURCES))
    parser.add_argument("--suspensions", type=Path,
                        help="Apply pinned SEC orders to 15m prices before any regular-hours aggregation.")
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args(argv)
    out = args.output_dir / "verification" if args.verify_only else args.output_dir
    out.mkdir(parents=True, exist_ok=True)
    try:
        return _run(args, out)
    except (DataPipelineError, ValueError, OSError) as error:
        _save(out / "status.json", dict(stage="failed", error=str(error)))
        print(f"Rebuild failed: {error}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
