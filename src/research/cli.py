"""Command-line entry points for batch fetching and local-only research."""

import argparse
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path

from data_pipeline import DataPipelineError
from data_pipeline.providers import YFinanceProvider

from .api import Research
from .backtesting import ExecutionSettings
from .backtesting.native_backend import ENGINE_CHOICES
from .backtesting.reporting import REPORT_MODES
from .errors import PreflightError
from .timeframes import BACKTEST_TIMEFRAMES, fetch_timeframes, normalize_timeframe


def _timeframe(value):
    try:
        return normalize_timeframe(value)
    except DataPipelineError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def _pipeline_options(parser, args):
    """Keep the original shared ID form, or select one recipe per feed."""
    values = args.pipeline_id or []
    if args.layer == "raw":
        if values:
            parser.error("--pipeline-id requires --layer processed.")
        return {}
    if not values:
        parser.error("--layer processed requires --pipeline-id.")
    if len(values) == 1 and "=" not in values[0] and values[0].strip():
        return {"pipeline_id": values[0].strip()}
    pipelines = {}
    for value in values:
        interval, _, identifier = value.partition("=")
        if not interval.strip() or not identifier.strip() or "=" in identifier:
            parser.error("Use --pipeline-id ID once or repeat --pipeline-id TIMEFRAME=ID for every feed.")
        try:
            timeframe = normalize_timeframe(interval)
        except DataPipelineError as error:
            parser.error(f"--pipeline-id: {error}")
        if timeframe not in BACKTEST_TIMEFRAMES:
            parser.error(f"--pipeline-id: unsupported timeframe {timeframe!r}.")
        if timeframe in pipelines:
            parser.error(f"Duplicate --pipeline-id for {timeframe}.")
        pipelines[timeframe] = identifier.strip()
    return {"pipeline_ids": pipelines}


def _date(value):
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use an ISO date or datetime.") from exc
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _decimal(value):
    try:
        number = Decimal(value)
        if not number.is_finite():
            raise InvalidOperation
        return number
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("Use a finite decimal number.") from exc


def main(argv=None):
    parser = argparse.ArgumentParser(description="Batch Yahoo fetches and verified local backtests.")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--runs-dir", default="runs")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("fetch", "backtest"):
        sub = commands.add_parser(name)
        sub.add_argument("--tickers", nargs="+", required=True)
        sub.add_argument("--start", type=_date, required=True)
        sub.add_argument("--end", type=_date, required=True)
        choices = fetch_timeframes(YFinanceProvider.supported_timeframes) if name == "fetch" else BACKTEST_TIMEFRAMES
        sub.add_argument("--timeframe", type=_timeframe, choices=choices, default="1d" if name == "fetch" else None)
        if name == "fetch":
            sub.add_argument("--skip-missing-ohlc", action="store_true")
            sub.add_argument("--skip-invalid-bars", action="store_true",
                             help="Exclude invalid Yahoo bars and record their original values and reasons.")
        else:
            sub.add_argument("--provider", default="yahoo", help="Local provider, e.g. massive.")
            sub.add_argument("--skip-problematic-tickers", action="store_true",
                             help="Exclude tickers failing full-period checks across the selected intervals.")
            source = sub.add_mutually_exclusive_group(required=True)
            source.add_argument("--strategies", type=Path,
                                help="JSON array of versioned strategies to compare.")
            source.add_argument("--strategy-file", action="append",
                                help="Trusted strategy file relative to this project. Repeat for multiple files.")
            sub.add_argument("--alpha-file", action="append",
                             help="One shared alpha library or one per strategy file, in order.")
            choose = sub.add_mutually_exclusive_group()
            choose.add_argument("--strategy-id", action="append",
                                help="Repeat for several IDs in one file, or supply one ID per file.")
            choose.add_argument("--all-strategies", action="store_true", help="Run all IDs in the selected files.")
            sub.add_argument("--workers", type=int, metavar="N",
                             help="Maximum strategies to run at once. Use 1 for sequential runs. "
                                  "Omit to choose automatically.")
            sub.add_argument("--execution-engine", choices=ENGINE_CHOICES, default="auto",
                             help="Auto uses native C++ for supported signal strategies with "
                                  "--allocation-mode holding_slots and falls back to Python. "
                                  "Choose native to require C++ or python to disable it.")
            sub.add_argument("--no-share-alphas", action="store_true",
                             help="Calculate indicators and signals separately for each strategy. Combine with "
                                  "--workers 1 for a sequential reference run.")
            sub.add_argument("--no-share-signals", action="store_true",
                             help="Evaluate each strategy's market rules separately, still sharing indicators.")
            sub.add_argument("--no-snapshot-cache", action="store_true",
                             help="Skip reading and writing market snapshots. Each reuse verifies checksums "
                                  "of source and parent files.")
            sub.add_argument("--no-resume", action="store_true",
                             help="Start fresh without reading or retaining comparison checkpoints.")
            sub.add_argument("--report-mode", choices=REPORT_MODES, default="full",
                             help="Standard omits rejected order evidence. Research also omits rejected "
                                  "orders and all signal evidence. All modes count every attempt.")
            sub.add_argument("--profile", action="store_true", help="Record stage timings and peak process memory.")
            sub.add_argument("--calendar", default="XNYS")
            sub.add_argument("--layer", choices=("raw", "processed"), default="raw")
            sub.add_argument("--pipeline-id", action="append", metavar="[TIMEFRAME=]ID",
                             help="For processed backtests, supply one shared pipeline fingerprint or repeat "
                                  "--pipeline-id TIMEFRAME=ID for every required interval, including execution.")
            sub.add_argument("--research-mode", choices=("strict", "adjusted_price"), default="strict",
                             help="Use adjusted_price for processed split/dividend-adjusted histories; strict requires causal processing (default).")
            sub.add_argument("--initial-cash", type=_decimal, default=Decimal("10000"))
            sub.add_argument("--commission-fixed", type=_decimal, default=Decimal("0"))
            sub.add_argument("--commission-bps", type=_decimal, default=Decimal("0"))
            sub.add_argument("--slippage-bps", type=_decimal, default=Decimal("0"))
            sub.add_argument("--allocation-mode", choices=("per_entry", "fixed_tenth", "holding_slots"), default="per_entry",
                             help="Allocate shared cash, use a fixed percentage, or divide current cash by remaining slots (25 by default).")
            sub.add_argument("--holding-slots", type=int, default=25,
                             help="Initial available holdings in holding_slots mode (positive integer; default: 25).")
            sub.add_argument("--entry-percentage", type=_decimal, default=Decimal("10"),
                             help="Initial capital percentage per entry in fixed_tenth mode (default: 10).")
            sub.add_argument("--fractional-shares", action=argparse.BooleanOptionalAction, default=True,
                             help="Allow fractional purchases with a minimum $5 purchase budget (default: enabled).")
            sub.add_argument("--skip-initial-missing-bars", action="store_true",
                             help="Start late tickers after available warm-up history; interior or trailing gaps still fail.")
    commands.add_parser("list-runs")
    export = commands.add_parser("export-run", help="Save a complete backtest and strategy summary as a ZIP.")
    export.add_argument("run_id")
    export.add_argument("destination", type=Path)
    restore = commands.add_parser("import-run", help="Verify and restore a backtest ZIP into Saved runs.")
    restore.add_argument("archive", type=Path)
    args = parser.parse_args(argv)
    if args.command == "backtest":
        if args.workers is not None and args.workers < 1:
            parser.error("--workers requires a positive integer.")
        pipelines = _pipeline_options(parser, args)
    try:
        app = Research(args.data_dir, args.runs_dir)
        if args.command == "list-runs":
            print(json.dumps(app.list_runs(), indent=2))
            return 0
        if args.command == "export-run":
            print(app.export_run(args.run_id, args.destination))
            return 0
        if args.command == "import-run":
            print(app.import_run(args.archive).run_id)
            return 0
        query = dict(tickers=args.tickers, start=args.start, end=args.end, timeframe=args.timeframe)
        if args.command == "fetch":
            report = app.pipeline.fetch_many(**query, skip_missing_ohlc=args.skip_missing_ohlc,
                                             skip_invalid_bars=args.skip_invalid_bars)
            for outcome in report.outcomes:
                if outcome.status == "failed":
                    print(f"{outcome.ticker}: FAILED ({outcome.error_type}): {outcome.error_message}")
                else:
                    print(f"{outcome.ticker}: saved {outcome.row_count} rows; {', '.join(outcome.dataset_ids)}")
            return 0 if report.ok else 1
        if args.strategy_file or args.alpha_file or args.strategy_id or args.all_strategies:
            if not (args.alpha_file and args.strategy_file and (args.strategy_id or args.all_strategies)):
                raise ValueError("Supply --alpha-file and --strategy-file with --strategy-id or --all-strategies.")
            from .files import load_files
            count = len(args.strategy_file)
            if len(args.alpha_file) not in (1, count):
                raise ValueError("Choose one alpha file or one per strategy file.")
            if count > 1 and args.strategy_id and len(args.strategy_id) != count:
                raise ValueError("Choose one ID per strategy file or use --all-strategies.")
            specs = []
            for i, path in enumerate(args.strategy_file):
                catalog = load_files(args.alpha_file[0 if len(args.alpha_file) == 1 else i], path)
                ids = catalog.strategies if args.all_strategies else (
                    args.strategy_id if count == 1 else [args.strategy_id[i]])
                specs.extend(catalog.resolve(identifier) for identifier in ids)
        else:
            specs = json.loads(args.strategies.read_text(encoding="utf-8"))
            if not isinstance(specs, list) or not specs or not all(isinstance(s, dict) for s in specs):
                raise ValueError("Provide at least one strategy specification in a JSON array.")
            if args.timeframe is None and all(s.get("name") != "unified" for s in specs):
                query["timeframe"] = "1d"
        settings = ExecutionSettings(initial_cash=args.initial_cash, commission_fixed=args.commission_fixed,
                                     commission_bps=args.commission_bps, slippage_bps=args.slippage_bps,
                                     fractional_shares=args.fractional_shares)
        if args.workers is not None:
            query["workers"] = args.workers
        if args.execution_engine != "auto":
            query["execution_engine"] = args.execution_engine
        if args.no_share_alphas:
            query["share_alphas"] = False
        if args.no_share_signals:
            query["share_signals"] = False
        if args.no_snapshot_cache:
            query["reuse_snapshot"] = False
        if args.no_resume:
            query["resume"] = False
        if args.report_mode != "full":
            query["report_mode"] = args.report_mode
        if args.profile:
            query["profile"] = True
        run = app.backtest(**query, strategies=specs, settings=settings, calendar=args.calendar,
                           provider=args.provider, skip_problematic_tickers=args.skip_problematic_tickers,
                           layer=args.layer, **pipelines, research_mode=args.research_mode,
                           allocation_mode=args.allocation_mode, entry_percentage=args.entry_percentage,
                           initial_available_holdings=args.holding_slots,
                           skip_initial_missing_bars=args.skip_initial_missing_bars)
        if len(specs) > 1:
            columns = ("rank", "strategy", "total_pnl", "total_return", "final_equity")
            print(run.comparison.select([name for name in columns if name in run.comparison.columns]))
        else:
            print(run.comparison)
        if args.profile:
            profile = dict(run.manifest["profile"])
            if cache := run.manifest.get("snapshot_cache"):
                profile["snapshot_cache"] = cache
            print(json.dumps(profile, indent=2))
        print(f"Saved run: {run.run_id}\nFiles: {run.path}")
        return 0
    except PreflightError as exc:
        print(str(exc))
        return 1
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}")
        return 1
