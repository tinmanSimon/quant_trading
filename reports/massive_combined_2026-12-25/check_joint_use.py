"""Exercise two joint Massive backtests, keeping runs and caches temporary.

AAGR has daily data only. DFS is a delisted name with both native feeds.
June 3 provides warm-up for the June 4–7, 2024 regular sessions.
"""

from argparse import ArgumentParser
from collections import Counter
import csv
from datetime import UTC, datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from data_pipeline.storage.validation_cache import ValidationCache
from research import Research, UnifiedStrategy


START = datetime(2024, 6, 4, tzinfo=UTC)
END = datetime(2024, 6, 8, tzinfo=UTC)


def _strategy(feeds):
    """Require a positive close on every clock before buying each symbol."""
    rules = []
    for tf in feeds:
        rules.append(dict(
            name=f"positive_{tf}", role="entry" if tf == feeds[-1] else "filter",
            timeframe=tf, depends_on=[rules[-1]["name"]] if rules else [],
            condition=dict(op="gt", factor=tf, value=0),
        ))
    return UnifiedStrategy(
        execution_timeframe=feeds[-1],
        factors=[dict(id=tf, name="close", timeframe=tf) for tf in feeds],
        rules=rules,
    )


def _check(app, directory, summary, delisted, feeds):
    tickers = ["AAPL", delisted]
    pipelines = {tf: summary["feeds"][tf]["pipeline_id"] for tf in feeds}
    run = app.backtest(
        tickers, strategies=[_strategy(feeds)], start=START, end=END,
        calendar="XNYS", trading_period="regular", layer="processed", provider="massive",
        pipeline_ids=pipelines, research_mode="adjusted_price", execution_engine="python",
        workers=1, resume=False, reuse_snapshot=False,
    )
    manifest = run.manifest
    adjustment = manifest["corporate_action_adjustment"]
    if (adjustment["snapshot_checksum"] != summary["snapshot"]
            or adjustment["reference_date"] != summary["reference_date"]
            or manifest["pipeline_ids"] != pipelines):
        raise ValueError(f"{delisted} backtest used the wrong adjustment or pipelines")

    datasets = {}
    for tf, feed in {manifest["timeframe"]: manifest, **manifest["additional_feeds"]}.items():
        with (directory / f"{tf}-verified.csv").open(newline="", encoding="utf-8") as file:
            expected = {r["symbol"]: r["dataset_id"] for r in csv.DictReader(file) if r["symbol"] in tickers}
        datasets[tf] = {symbol: row["dataset_id"] for symbol, (row,) in feed["sources"].items()}
        if set(expected) != set(tickers) or datasets[tf] != expected:
            raise ValueError(f"{tf} backtest sources do not match both rebuilt datasets")
    trades = Counter(run.results[0].trades["symbol"].to_list())
    if set(trades) != set(tickers) or datasets.keys() != pipelines.keys():
        raise ValueError(f"Expected both symbols to trade using {feeds}, got {trades} on {list(datasets)}")
    return dict(pipelines=pipelines, datasets=datasets, trades=trades)


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--rebuild-dir", type=Path, default=Path(__file__).with_name("rebuild"))
    args = parser.parse_args()
    summary = json.loads((args.rebuild_dir / "summary.json").read_text(encoding="utf-8"))
    with TemporaryDirectory() as temp:
        app = Research(args.data_dir, Path(temp) / "runs")
        app.pipeline.store.validation_cache = ValidationCache(Path(temp) / "cache")
        daily = _check(app, args.rebuild_dir, summary, "AAGR", ["1d"])
        multi = _check(app, args.rebuild_dir, summary, "DFS", ["1d", "4h", "1h", "15m"])
    print(json.dumps(dict(snapshot=summary["snapshot"], reference_date=summary["reference_date"],
                          start=START.isoformat(), end_exclusive=END.isoformat(),
                          daily=daily, multi=multi), indent=2))


if __name__ == "__main__":
    main()
