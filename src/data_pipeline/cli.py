"""Command-line ingestion, discovery, processing and deliberate replacement."""

import argparse
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sys

import polars as pl

from .api import DataPipeline
from .corporate_actions.providers.massive import DEFAULT_ACTION_WORKERS, MAX_ACTION_WORKERS
from .exceptions import DataPipelineError
from .models import DataQuery, DataRequest
from .processing import load_pipeline


def _datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
        if len(value) == 10:
            return parsed.replace(tzinfo=UTC)
        if parsed.tzinfo is None:
            raise ValueError("Time-of-day bounds require a timezone offset or Z")
        return parsed
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"Invalid timestamp {value!r}: {error}") from error


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="data-pipeline")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    commands = parser.add_subparsers(dest="command", required=True)
    ingest = commands.add_parser("ingest", help="Fetch raw OHLCV and optionally process it")
    ingest.add_argument("--symbol", required=True)
    ingest.add_argument("--provider", default="yahoo")
    ingest.add_argument("--timeframe", default="1d")
    ingest.add_argument("--start", type=_datetime, required=True)
    ingest.add_argument("--end", type=_datetime, required=True)
    ingest.add_argument("--processors", type=Path, help="JSON file containing an ordered processor list")
    for name in ("list", "coverage", "read"):
        command = commands.add_parser(name)
        command.add_argument("--layer", choices=["raw", "processed"], default="raw")
        for field in ("provider", "symbol", "timeframe", "pipeline-id"):
            command.add_argument(f"--{field}")
        command.add_argument("--start", type=_datetime)
        command.add_argument("--end", type=_datetime)
        if name != "read":
            command.add_argument("--include-history", action="store_true")
        else:
            command.add_argument("--dataset-id", help="Read an exact active or historical revision")
            command.add_argument("--columns", nargs="+")
    inspect = commands.add_parser("inspect")
    inspect.add_argument("dataset_id")
    process = commands.add_parser("process")
    process.add_argument("dataset_ids", nargs="+", help="Compatible active raw input IDs")
    process.add_argument("--processors", type=Path, help="Optional for automatic Massive adjustment")
    batch = commands.add_parser("process-many", help="Process raw batches by ticker and save an event report")
    batch.add_argument("dataset_ids", nargs="*")
    batch.add_argument("--tickers", nargs="+", default=[], help="Include tickers without selected batches in the report")
    batch.add_argument("--processors", type=Path, help="Optional for automatic Massive adjustment")
    retry = commands.add_parser("retry-failed", help="Retry outstanding failures in a Massive adjustment report")
    retry.add_argument("report", type=Path)
    retry.add_argument("--timeframe", required=True, help="Original raw timeframe, e.g. 15m")
    for command in (batch, retry):
        command.add_argument("--action-workers", type=int, default=DEFAULT_ACTION_WORKERS,
                             choices=range(1, MAX_ACTION_WORKERS + 1), metavar="N",
                             help=f"Concurrent Massive action fetches, 1–{MAX_ACTION_WORKERS} "
                                  f"(default {DEFAULT_ACTION_WORKERS})")
        command.add_argument("--action-progress", action="store_true",
                             help="Show live Massive action fetch progress and ETA on stderr")
        command.add_argument("--progress", action="store_true",
                             help="Show processing speed, saved, reused, failed and estimated time left on stderr")
    for command in (process, batch):
        command.add_argument("--refresh-actions", action="store_true",
                             help="Refetch automatic Massive actions even if already cached")
    for command in (ingest, process, batch):
        command.add_argument("--no-auto-adjust", dest="adjust_corporate_actions", action="store_false",
                             help="Skip automatic Massive splits and dividends. Explicit recipe steps still run.")
    replace = commands.add_parser("replace", help="Refetch and replace a whole raw revision; preserve history")
    replace.add_argument("dataset_id")
    replace.add_argument("--confirm", required=True, help="Repeat the exact dataset ID")
    compact = commands.add_parser("compact", help="Merge raw files; retain superseded revisions")
    compact.add_argument("dataset_ids", nargs="+")
    compact.add_argument("--confirm", nargs="+", required=True, help="Repeat all target IDs")
    commands.add_parser("recover", help="Quarantine abandoned writes without deleting them")
    commands.add_parser("audit", help="Verify checksums and metadata for every stored revision")
    return parser


def _processors(path: Path | None):
    return load_pipeline("[]" if path is None else path.read_text(encoding="utf-8"))


def _progress(*, actions=False):
    last_output = -1.

    def report(event):
        nonlocal last_output
        if event["completed"] < event["total"] and event["elapsed_seconds"] - last_output < .5:
            return
        last_output = event["elapsed_seconds"]
        seconds = event["eta_seconds"]
        eta = str(timedelta(seconds=round(seconds))) if seconds is not None else "estimating"
        if actions:
            title = "Massive actions"
            counts = f"{event['cached']} cached"
            speed = f"{event['bytes_per_second'] / 1024:.1f} KiB/s · "
        else:
            title = "Processing"
            counts = f"{event['saved']} saved, {event['skipped']} already processed"
            speed = ""
        print(f"{title} {event['completed']}/{event['total']} tickers "
              f"({counts}, {event['failed']} failed) "
              f"{event['tickers_per_minute']:.1f} tickers/min · {speed}ETA {eta}",
              file=sys.stderr, flush=True)

    return report


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        pipeline = DataPipeline(args.data_dir)
        if args.command == "ingest":
            request = DataRequest(symbol=args.symbol, start=args.start, end=args.end,
                                  timeframe=args.timeframe, provider=args.provider)
            result = pipeline.ingest(request, processors=_processors(args.processors),
                                     adjust_corporate_actions=args.adjust_corporate_actions)
            print(json.dumps({"raw_id": result.raw.dataset_id,
                              "processed_id": result.processed.dataset_id if result.processed else None,
                              "rows": result.raw.row_count}))
        elif args.command in {"list", "coverage", "read"}:
            query = DataQuery(layer=args.layer, provider=args.provider, symbol=args.symbol,
                              timeframe=args.timeframe, start=args.start, end=args.end,
                              pipeline_id=args.pipeline_id,
                              include_history=getattr(args, "include_history", False))
            if args.command == "read":
                if args.dataset_id:
                    if any((args.provider, args.symbol, args.timeframe, args.start, args.end, args.pipeline_id)):
                        raise ValueError("--dataset-id cannot be combined with query filters")
                    frame = pipeline.read_dataset(args.dataset_id)
                    if args.columns:
                        frame = frame.select(args.columns)
                else:
                    frame = pipeline.read(query, columns=args.columns)
                print(frame.write_json())
            else:
                # Large recipes are shared in the catalog. Stream the public
                # JSON so printing a batch never assembles every copy in RAM.
                items = pipeline.list_datasets(query)
                print("[", end="")
                for i, item in enumerate(items):
                    if i:
                        print(",", end="")
                    print(item.to_json(), end="")
                print("]")
        elif args.command == "process-many":
            inputs = {symbol.strip().upper(): [] for symbol in args.tickers if symbol.strip()}
            with pipeline.read_session():
                for dataset_id in args.dataset_ids:
                    item = pipeline.get_metadata(dataset_id)
                    inputs.setdefault(item.request.symbol, []).append(dataset_id)
            if not inputs:
                raise ValueError("Select raw datasets or requested tickers.")
            report = pipeline.process_many(inputs, processors=_processors(args.processors),
                                           adjust_corporate_actions=args.adjust_corporate_actions,
                                           action_workers=args.action_workers,
                                           action_progress=_progress(actions=True) if args.action_progress else None,
                                           progress=_progress() if args.progress else None,
                                           refresh_actions=args.refresh_actions)
            print(json.dumps(report, sort_keys=True))
            return int(any(row["status"] == "Failed" for row in report["results"]))
        elif args.command == "retry-failed":
            from .processing_retry import retry_failed

            report = retry_failed(pipeline, json.loads(args.report.read_text(encoding="utf-8")),
                                  timeframe=args.timeframe, action_workers=args.action_workers,
                                  action_progress=_progress(actions=True) if args.action_progress else None,
                                  progress=_progress() if args.progress else None)
            print(json.dumps(report or {"results": [], "message": "No outstanding failures."}, sort_keys=True))
            return int(bool(report) and any(row["status"] == "Failed" for row in report["results"]))
        elif args.command == "inspect":
            print(pipeline.get_metadata(args.dataset_id).to_json())
        elif args.command == "process":
            output = pipeline.process(args.dataset_ids, processors=_processors(args.processors),
                                      adjust_corporate_actions=args.adjust_corporate_actions,
                                      refresh_actions=args.refresh_actions)
            if output.layer != "processed":
                raise ValueError("Select --processors to process data without automatic Massive adjustment.")
            print(output.to_json())
        elif args.command == "replace":
            print(pipeline.refetch(args.dataset_id, confirm=args.confirm).to_json())
        elif args.command == "compact":
            print(pipeline.store.compact_raw(args.dataset_ids, confirm=args.confirm).to_json())
        elif args.command == "recover":
            print(json.dumps({"quarantined": pipeline.store.recover()}))
        elif args.command == "audit":
            print(json.dumps({"verified": pipeline.store.audit()}))
        return 0
    except (DataPipelineError, ValueError, OSError, pl.exceptions.PolarsError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
