"""Time one local SMA comparison and optionally verify it against an earlier run.

See docs/backtest_performance.md. The source run supplies the universe, dates
and feed choices. Its strategies are never executed. Set PYTHONPATH to the
engine checkout under test and run each case in a fresh interpreter.
"""

from argparse import ArgumentParser
from collections import Counter
from datetime import UTC, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from textwrap import indent
from time import perf_counter

import polars as pl
from polars.testing import assert_frame_equal

from research import Research, load_files
from research.backtesting import ExecutionSettings


_GRID = '''from itertools import product
from research import StrategyLibrary

strategies = StrategyLibrary()

def variant(daily, intraday, days, stop, target):
    slow, fast = f"sma_1d_{daily}", f"sma_15m_{intraday}"
    key = f"sma_1d{daily}_15m{intraday}_hold{days}" + SUFFIX
    s = strategies.create(key, key, "15m", max_holding_days=days, stop_loss=stop, take_profit=target)
'''

_CALLBACKS = '''
@s.filter(timeframe="1d", alphas=["momentum"])
def positive_momentum(ctx):
    return [t for t, row in ctx.universe.items() if row["momentum"] > 0]

@s.filter(timeframe="1d", alphas=["close_1d", slow])
def uptrend(ctx):
    return [t for t, row in ctx.universe.items() if row["close_1d"] > row[slow]]

@s.buy(requires=[positive_momentum, uptrend], alphas=["close_15m", fast], history=2)
def enter(ctx):
    return ctx.cross_above("close_15m", fast)

@s.sell(alphas=["close_15m", fast])
def exit_position(ctx):
    return ctx.alpha("close_15m") < ctx.alpha(fast)
'''

_STRUCTURED = '''
from research import Alpha

s.filter(Alpha("momentum") > 0, id="positive_momentum")
s.filter(Alpha("close_1d") > Alpha(slow), id="uptrend")
s.buy_when(Alpha("close_15m").cross_above(Alpha(fast)), id="enter")
s.sell_when(Alpha("close_15m") < Alpha(fast), id="exit_position")
'''

_ENTRY_POLICY = '''
@s.portfolio_management(alphas=["momentum"])
def rank(ctx):
    return ctx.prioritize(sorted(ctx.candidates, key=lambda c: -c.alpha("momentum")), max_fills=5)
'''


def grid(root, accounts, callbacks, *, entry_policy=False, rank_entries=False):
    folder = root / "examples"
    folder.mkdir()
    source = Path(__file__).resolve().parents[1] / "examples" / "alphas.py"
    (folder / "alphas.py").write_bytes(source.read_bytes())
    risk = "(None,), (None,)" if accounts == 12 else "(None, .02, .05), (None, .03, .06, .09)"
    suffix = "''" if accounts == 12 else 'f"_sl{stop}_tp{target}"'
    rules = _CALLBACKS if callbacks else _STRUCTURED
    if rank_entries:
        rules += '\ns.prioritize_entries("momentum", max_fills=5)\n'
    elif entry_policy:
        rules += _ENTRY_POLICY
    code = _GRID.replace("SUFFIX", suffix) + indent(rules, "    ")
    code += f"\nfor params in product((20, 50), (10, 20, 50), (3, 5), {risk}):\n    variant(*params)\n"
    (folder / "strategies.py").write_text(code, encoding="utf-8")
    library = load_files("examples/alphas.py", "examples/strategies.py", project_dir=root)
    return [library.resolve(key) for key in library.strategies]


def verify(reference, candidate):
    """Compare exact account outputs independent of authoring syntax and retention."""
    source_mode = reference.manifest.get("report_mode", "full")
    mode = candidate.manifest.get("report_mode", "full")
    if (mode not in ("full", "standard", "research") or source_mode not in ("full", "standard")
            or (source_mode == "standard" and mode == "full")):
        raise ValueError(f"Insufficient reference report for {mode}. Use Full audit or matching Standard.")
    for field in ("start", "end", "as_of", "execution_settings", "provider", "layer", "timeframe",
                  "trading_period", "instruments", "calendar_version", "requested_tickers", "tickers",
                  "pipeline_id", "pipeline_ids", "processors", "sources", "parent_sources", "additional_feeds",
                  "research_mode", "price_basis", "return_basis", "price_transformations",
                  "corporate_action_adjustment", "lookback", "lookbacks", "alignment", "first_execution_open",
                  "skip_initial_missing_bars", "skip_problematic_tickers", "trade_valid_stretches",
                  "fill_isolated_intraday_bars", "skipped_tickers", "effective_starts", "entry_windows",
                  "synthetic_bars", "unavailable_bars", "partial_bars", "stale_closes",
                  "notes", "warnings", "ticker_errors"):
        if reference.manifest.get(field) != candidate.manifest.get(field):
            raise ValueError(f"Different benchmark inputs for {field}.")
    for i, (a, b) in enumerate(zip(reference.results, candidate.results, strict=True)):
        left_config, right_config = (r.strategy_spec["config"] for r in (a, b))
        same_rules = left_config["worker"]["name"] == right_config["worker"]["name"]
        if source_mode == mode == "standard":
            if a.strategy_spec != b.strategy_spec:
                raise AssertionError(f"Account {i} needs identical strategy definitions for a Standard comparison.")
            if a.metadata != b.metadata:
                raise AssertionError(f"Account {i} differs in Standard result metadata.")
        if (left_config["strategy_id"] != right_config["strategy_id"]
                or a.symbol != b.symbol or a.settings != b.settings
                or a.metrics != b.metrics or a.metadata["order_rejections"] != b.metadata["order_rejections"]
                or a.metadata["effective_starts"] != b.metadata["effective_starts"]):
            raise AssertionError(f"Account {i} differs in identity, coverage, metrics or rejection totals.")
        for field in ("timeframe", "lookback", "lookbacks", "pipeline_id", "pipeline_ids", "alignment",
                      "first_execution_open", "effective_starts", "entry_windows", "warnings", "stale_positions",
                      "initial_available_holdings", "allocation_mode", "account_mode", "assumptions"):
            if (reference.manifest["strategy_runs"][i].get(field)
                    != candidate.manifest["strategy_runs"][i].get(field)):
                raise AssertionError(f"Account {i} differs in {field}.")
        tables = ["orders", "trades", "equity", "completed_trades", "open_positions"]
        if a.metadata.get("entry_summary") != b.metadata.get("entry_summary"):
            raise AssertionError(f"Account {i} differs in entry policy totals.")
        if "entry_summary" in a.metadata and mode != "research":
            tables.append("entry_decisions")
        for name in tables:
            x, y = a.scan_table(name), b.scan_table(name)
            if name == "entry_decisions" and source_mode == "full" and mode == "standard":
                x = x.drop("alpha_values", "cash_before", "equity_before", "available_slots")
            if name == "orders" and mode == "research":
                x = x.filter(pl.col("status") != "rejected")
            # Callback and expression traces describe different rule types.
            # For identical authoring styles, verify all retained traces too.
            if name in ("orders", "trades") and mode == "research":
                x = x.with_columns(pl.lit(None, dtype=pl.String).alias("signal_evidence"))
            elif name in ("orders", "trades") and not same_rules:
                x, y = x.drop("signal_evidence"), y.drop("signal_evidence")
            elif name == "orders" and source_mode == "full" and mode == "standard":
                x = x.with_columns(pl.when(pl.col("status") != "rejected")
                                   .then("signal_evidence").alias("signal_evidence"))
            offset = 0
            while True:
                left, right = (frame.slice(offset, 100_000).collect() for frame in (x, y))
                try:
                    assert_frame_equal(left, right, check_exact=True)
                    for key, dtype in left.schema.items():
                        if dtype == pl.Float64 and left[key].to_numpy().tobytes() != right[key].to_numpy().tobytes():
                            raise AssertionError(f"Float bits differ in {key}.")
                except AssertionError as error:
                    raise AssertionError(f"Account {i} {name} starting at row {offset}. {error}") from error
                if left.height < 100_000:
                    break
                offset += left.height


def _utc(text):
    stamp = datetime.fromisoformat(text)
    return stamp.astimezone(UTC) if stamp.tzinfo else stamp.replace(tzinfo=UTC)


def _checksums(report):
    return {(i, table): f["sha256"] for i, result in enumerate(report.manifest["results"])
            for table, f in result["files"].items()}


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--source-run", required=True, help="Local run ID for the market selection.")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--runs-dir", type=Path, default=Path("runs"))
    parser.add_argument("--output-dir", type=Path, default=Path("runs/benchmarks"))
    parser.add_argument("--start", help="UTC inclusive start, defaults to the source interval.")
    parser.add_argument("--end", help="UTC exclusive end, defaults to the source interval.")
    parser.add_argument("--limit", type=int, help="First N requested tickers in ascending order.")
    parser.add_argument("--accounts", type=int, choices=(12, 144), default=12)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--execution-engine", choices=("auto", "native", "python"), default="auto")
    entry = parser.add_mutually_exclusive_group()
    entry.add_argument("--entry-policy", action="store_true",
                       help="Use a Python callback to rank daily momentum with up to five fills per decision.")
    entry.add_argument("--rank-entries", action="store_true",
                       help="Use the built-in momentum ranking with up to five fills per decision.")
    parser.add_argument("--case", choices=("callbacks", "unshared", "structured", "standard", "research"),
                        default="structured")
    parser.add_argument("--profile", action="store_true", help="Collect additional worker diagnostics.")
    parser.add_argument("--no-snapshot-cache", action="store_true", help="Disable market snapshot reuse.")
    parser.add_argument("--check", type=Path, help="Path to a reference run directory for a ledger comparison.")
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive.")
    source = Research(args.data_dir, args.runs_dir).load_run(args.source_run).manifest
    tickers = sorted(source.get("requested_tickers", source["tickers"]))[:args.limit]
    options = {k: source[k] for k in ("layer", "provider", "research_mode", "skip_problematic_tickers",
                                      "skip_initial_missing_bars", "fill_isolated_intraday_bars",
                                      "trade_valid_stretches") if k in source}
    if source["layer"] == "processed":
        ids = source.get("pipeline_ids", {})
        options["pipeline_ids"] = {tf: ids.get(tf, source["pipeline_id"]) for tf in ("15m", "1d")}
    options.update(start=_utc(args.start or source["start"]), end=_utc(args.end or source["end"]),
                   as_of=_utc(source["as_of"]))
    del source
    if args.case in ("standard", "research"):
        options["report_mode"] = args.case
    if args.case == "unshared":
        options["share_signals"] = False
    if args.profile:
        options["profile"] = True
    if args.execution_engine != "auto":
        options["execution_engine"] = args.execution_engine
    if args.no_snapshot_cache:
        options["reuse_snapshot"] = False
    app = Research(args.data_dir, args.output_dir)
    markers = {}

    def progress(event):
        if event.stage not in markers:
            markers[event.stage] = perf_counter() - started
            print(f"{markers[event.stage]:9.3f}s  {event.stage}", flush=True)

    with TemporaryDirectory(prefix="sma-grid-") as root:
        strategies = grid(Path(root), args.accounts, args.case == "callbacks",
                          entry_policy=args.entry_policy, rank_entries=args.rank_entries)
        started = perf_counter()
        run = app.backtest(tickers, strategies=strategies, workers=args.workers, resume=False, progress=progress,
                           settings=ExecutionSettings(fractional_shares=True), allocation_mode="holding_slots",
                           initial_available_holdings=20, **options)
        elapsed = perf_counter() - started
    rejected_by_reason = Counter()
    for result in run.results:
        for reason in result.metadata["order_rejections"]:
            rejected_by_reason[reason["reason"]] += reason["count"]
    stats = dict(case=args.case, path=str(run.path), engine=run.manifest["engine_sha256"],
                 start=run.manifest["start"], end=run.manifest["end"], accounts=len(run.results),
                 requested=len(tickers), included=len(run.manifest["tickers"]), wall_s=elapsed,
                 planning_s=markers["validation"],
                 validation_s=markers["preparation"] - markers["validation"],
                 execution_s=markers["saving"] - markers["preparation"],
                 publication_s=elapsed - markers["saving"], batch=run.manifest["batch_execution"],
                 orders=sum(result.metrics["order_count"] for result in run.results),
                 rejected=sum(result.metrics["rejected_order_count"] for result in run.results),
                 rejected_by_reason=dict(rejected_by_reason),
                 fills=sum(result.metrics["trade_count"] for result in run.results),
                 bytes=sum(p.stat().st_size for p in run.path.iterdir() if p.is_file()))
    if args.entry_policy or args.rank_entries:
        summaries = [r.metadata["entry_summary"] for r in run.results]
        stats.update(entry_policy="rank_by_alpha" if args.rank_entries else "callback",
                     entry_candidates=sum(s["candidates"] for s in summaries),
                     skipped_entries=sum(s["skipped"] for s in summaries),
                     entry_decision_bytes=sum(p.stat().st_size for p in run.path.glob("*-entry_decisions.parquet")))
    if "snapshot_cache" in run.manifest:
        stats["snapshot_cache"] = run.manifest["snapshot_cache"]
    if "execution_engine" in run.manifest:
        accounts = run.manifest["strategy_runs"]
        stats.update(execution_engine=run.manifest["execution_engine"],
                     engines_used=Counter(a["execution_engine_used"] for a in accounts),
                     fallbacks=Counter(a["engine_fallback"] for a in accounts if "engine_fallback" in a))
    if args.profile:
        profiles = [d["account_profile"] for d in run.manifest["strategy_runs"]]
        totals = Counter()
        for profile in profiles:
            totals.update(profile["seconds"])
        stats.update(profile=run.manifest["profile"], worker_seconds=totals,
                     peak_worker_rss_bytes=max(p["peak_rss_bytes"] for p in profiles))
    print(json.dumps(stats, indent=2), flush=True)
    if args.check:
        reference = Research(args.data_dir, args.check.parent).load_run(args.check.name)
        reopened = app.load_run(run.run_id)
        verify(reference, reopened)
        if reference.manifest.get("report_mode") == reopened.manifest.get("report_mode") == "standard":
            assert_frame_equal(reference.comparison, reopened.comparison, check_exact=True)
            # A different Parquet encoder can preserve identical rows. Report
            # byte identity separately from the required value comparisons.
            expected, actual = _checksums(reference), _checksums(reopened)
            matching = sum(actual.get(k) == v for k, v in expected.items())
            print(f"Matching Parquet checksums {matching}/{len(expected)}.")
        print(f"Verified all {args.accounts} accounts against {reference.run_id}.")


if __name__ == "__main__":
    main()
