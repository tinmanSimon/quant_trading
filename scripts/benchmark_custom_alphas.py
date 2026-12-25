"""Time the example custom alphas or compare two existing Standard benchmark runs.

Run once per revision with that revision's PYTHONPATH and --alphas. For a
comparison, pass the old report to --check and its alpha file to
--reference-alphas. Use --candidate to check an already saved run.
"""

from argparse import ArgumentParser
from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from polars.testing import assert_frame_equal

from benchmark_backtest import _checksums, _utc, verify
from research import Research, load_files
from research.backtesting import ExecutionSettings, compare_results


_ALPHA_FILE = "examples/alphas.py"
_STRATEGIES = """from research import Alpha, StrategyLibrary

strategies = StrategyLibrary()
spread = Alpha("sma_spread_15m")
for threshold in (0.0, 0.02, 0.04):
    s = strategies.create(f"range_{threshold}", timeframe="15m", max_holding_days=3)
    s.filter(Alpha("mean_range") > threshold, id="daily_range")
    s.buy_when(spread.cross_above(0), id="enter")
    s.sell_when(spread < 0, id="exit_position")
"""


class _ComparableResult:
    """Keep ledger reads lazy. Check the source digest before excluding it."""

    def __init__(self, result, digest):
        self.result = result
        self.strategy_spec = deepcopy(result.strategy_spec)
        config = self.strategy_spec["config"]
        if config["alpha_file"] != _ALPHA_FILE or config["fingerprints"].pop(_ALPHA_FILE) != digest:
            raise ValueError(f"Unexpected alpha source for {config['strategy_id']}.")

    def __getattr__(self, name):
        return getattr(self.result, name)


def _comparable(run, alphas):
    if run.manifest["report_mode"] != "standard":
        raise ValueError("Both runs must use Standard reporting.")
    digest = sha256(alphas.read_bytes()).hexdigest()
    results = tuple(_ComparableResult(r, digest) for r in run.results)
    return replace(run, results=results, comparison=compare_results(results))


def verify_migration(reference, candidate, reference_alphas, alphas):
    """Use the Standard ledger checks with only the verified alpha file hashes removed."""
    left = _comparable(reference, reference_alphas)
    right = _comparable(candidate, alphas)
    verify(left, right)
    assert_frame_equal(left.comparison, right.comparison, check_exact=True)
    expected = _checksums(left)
    if expected != _checksums(right):
        raise AssertionError("Parquet checksums differ.")
    print(f"Verified {len(left.results)} accounts and {len(expected)} byte-identical Parquet files.")


def benchmark(args):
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
    app = Research(args.data_dir, args.output_dir)
    with TemporaryDirectory(prefix="alpha-grid-") as root:
        folder = Path(root) / "examples"
        folder.mkdir()
        (folder / "alphas.py").write_bytes(args.alphas.read_bytes())
        (folder / "strategies.py").write_text(_STRATEGIES, encoding="utf-8")
        library = load_files(_ALPHA_FILE, "examples/strategies.py", project_dir=Path(root))
        strategies = [library.resolve(key) for key in library.strategies]
        started = perf_counter()
        run = app.backtest(tickers, strategies=strategies, workers=args.workers, resume=False,
                           settings=ExecutionSettings(fractional_shares=True), allocation_mode="holding_slots",
                           initial_available_holdings=20, report_mode="standard", **options)
        elapsed = perf_counter() - started
    stats = dict(path=str(run.path), engine=run.manifest["engine_sha256"], wall_s=elapsed,
                 start=run.manifest["start"], end=run.manifest["end"], accounts=len(run.results),
                 requested=len(tickers), included=len(run.manifest["tickers"]),
                 snapshot_cache=run.manifest.get("snapshot_cache"), batch=run.manifest["batch_execution"])
    for metric in ("order_count", "rejected_order_count", "trade_count"):
        stats[metric] = sum(r.metrics[metric] for r in run.results)
    print(json.dumps(stats, indent=2), flush=True)
    return run.path


def main():
    parser = ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--source-run", help="Run ID supplying the universe, dates and feed settings.")
    source.add_argument("--candidate", type=Path, help="Compare a saved run instead of timing a new one.")
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--runs-dir", type=Path, default=Path("runs"))
    parser.add_argument("--output-dir", type=Path, default=Path("runs/benchmarks"))
    parser.add_argument("--alphas", type=Path, default=Path(__file__).resolve().parents[1] / _ALPHA_FILE)
    parser.add_argument("--start", help="Inclusive UTC start.")
    parser.add_argument("--end", help="Exclusive UTC end.")
    parser.add_argument("--limit", type=int, default=200, help="First N requested tickers in sorted order.")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--check", type=Path, help="Reference run directory.")
    parser.add_argument("--reference-alphas", type=Path, help="Alpha file used in the reference run.")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive.")
    if bool(args.check) != bool(args.reference_alphas) or (args.candidate and not args.check):
        parser.error("Provide --check and --reference-alphas together for comparisons.")
    path = args.candidate or benchmark(args)
    if args.check:
        reference = Research(args.data_dir, args.check.parent).load_run(args.check.name)
        candidate = Research(args.data_dir, path.parent).load_run(path.name)
        verify_migration(reference, candidate, args.reference_alphas, args.alphas)


if __name__ == "__main__":
    main()
