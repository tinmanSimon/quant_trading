"""Compare a V3 or V4 batch with independently warm V2.3 screens on both clocks."""

from argparse import ArgumentParser, SUPPRESS
import csv
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
from shutil import copy2, copytree
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

import research
from research import Research, load_screens
from research.simulation import Simulator

if __package__:
    from .benchmark_screening import PROJECT, populate
else:
    from benchmark_screening import PROJECT, populate


STEPS = {"cold": 0, "repeat": 1, "one_bar": 900, "three_bars": 3600, "close": 4500}
COUNTERS = ("loaded_bars", "prepared_bars", "new_bars", "new_alpha_outputs", "verified_files", "parent_rows")
EXTRA = '''
spread = screens.create("spread", timeframe="15m")
gate = spread.filter(Alpha("mean_range") > .02, timeframe="1d")
spread.filter(Alpha("sma_spread_15m") > 0, requires=[gate])
spread.show("mean_range", "sma_spread_15m", "sma_15m_10", "sma_15m_20")

leaders = screens.create("leaders")
leaders.filter(Alpha("momentum").percentile(.25))
leaders.show("momentum")

rising = screens.create("rising", timeframe="15m")

@rising.filter(alphas=["close_15m"], history=2)
def slope(ctx):
    return [s for s in ctx.universe if ctx.history(s, "close_15m", 2)[1] > ctx.history(s, "close_15m", 2)[0]]

rising.show("close_15m")
for i in range(5):
    extra = screens.create(f"rank_{i}", timeframe="15m")
    eligible = extra.filter(Alpha("close_15m") > Alpha("close_15m").lag(i + 1))
    extra.filter(Alpha("sma_spread_15m").top_n(i + 1), requires=[eligible])
    extra.show("close_15m", "sma_spread_15m")
'''


def _decisions(results):
    # Compare column order, dtypes, nulls and exact floating-point bits,
    # including the sign of zero. Each fresh simulation has its own run ID.
    return {key: dict(close=r.closed_at, feeds=r.feed_closes, schema=list(r.frame.schema.items()),
                      rows=[[x.hex() if isinstance(x, float) else x for x in row] for row in r.frame.rows()])
            for key, r in results.items()}


def _measure(root, mode, version, count, source):
    assert Path(research.__file__).resolve().parents[1] == Path(source)
    if version in ("V3", "V4"):
        from research.screening.changes import track

        if hasattr(Research, "screen_cache_info") != (version == "V4"):
            raise ValueError(f"Incorrect source tree for {version}")
    elif hasattr(Research, "screen_many"):
        raise ValueError("Supply the frozen V2.3 src directory, before screen_many was added.")
    spec = json.loads((root / "sample.json").read_text())
    start = datetime.fromisoformat(spec["start"])
    options = dict(provider=spec["provider"], tickers=spec["tickers"], layer="raw")
    if pipeline := spec.get("pipeline"):
        options["layer"] = "processed"
    catalog = load_screens("examples/alphas.py", "examples/screens.py", project_dir=root)
    ids = ["intraday_cross"] + [name for name in catalog.screens if name != "intraday_cross"]
    plans = [catalog.resolve(name) for name in ids[:count]]
    assert len(plans) == count
    with TemporaryDirectory(dir=root) as folder:
        workspace = Path(folder)
        base = Research(copytree(spec["data"], workspace / "data"), workspace / "runs")
        sim = Simulator(base) if mode == "simulation" else None
        pipelines = dict.fromkeys(("1d", "15m"), pipeline) if pipeline else None
        run = sim.start(start=start, pipelines=pipelines, **options) if sim else None
        if pipeline:
            options.update(pipeline_ids=pipelines, research_mode="adjusted_price")
        individual = {p.id: {**options, "pipeline_ids": dict.fromkeys(p.lookbacks, pipeline) if pipeline else None}
                      for p in plans}
        caches = {p.id: {} for p in plans}
        previous, measurements, decisions = {}, {}, {}
        for step, seconds in STEPS.items():
            stamp = start + timedelta(seconds=seconds)
            if sim and stamp > run.now:
                run = sim.advance(run, int((stamp - run.now).total_seconds()), "second")
            view = sim.research(run) if sim else base
            cutoff = None if sim else stamp
            begin = perf_counter()
            if version in ("V3", "V4"):
                results = view.screen_many(plans, as_of=cutoff, **options)
                previous = {k: track(previous.get(k), r) for k, r in results.items()}
            else:
                results = {}
                for plan in plans:
                    # Each baseline keeps its own checkpoint when switching screens.
                    view._screen_cache = caches[plan.id]
                    results[plan.id] = view.screen(plan, as_of=cutoff, incremental=version != "full",
                                                   **individual[plan.id])
            ms = (perf_counter() - begin) * 1000
            assert list(results) == [plan.id for plan in plans]
            for key, r in results.items():
                assert r.simulation_id == (run.run_id if sim else None) and r.as_of == stamp
                assert r.screen_id == key and r.frame.height == len(options["tickers"])
                assert not r.frame["matched"].null_count() and not r.stats["fallbacks"]
            decisions[step] = _decisions(results)
            stats = [r.stats for r in results.values()]
            if version in ("V3", "V4"):
                assert all(s is stats[0] for s in stats)
                stats = stats[:1]
            totals = {k: sum(s.get(k, 0) for s in stats) for k in COUNTERS}
            if version in ("V3", "V4") and step != "cold":
                bars = dict(repeat=0, one_bar=1, three_bars=3, close=1)[step]
                n = len(options["tickers"]) * (bars + int(step == "close"))
                assert totals["loaded_bars"] == totals["prepared_bars"] == totals["new_bars"] == n, totals
                assert totals["parent_rows"] == (n if pipeline else 0)
                assert totals["verified_files"] == len(options["tickers"]) * (4 if pipeline else 2)
                intraday, daily = (2, 3) if count < 3 else (4, 4)
                expected = intraday * bars + daily * int(step == "close")
                assert totals["new_alpha_outputs"] == expected * len(options["tickers"]), totals
            measurements[step] = dict(ms=ms, **totals, peak_mib=getrusage(RUSAGE_SELF).ru_maxrss / 1024)
        (root / "decisions.json").write_text(json.dumps(decisions, default=str))
        (root / "metrics.json").write_text(json.dumps(measurements))


def _benchmark(root, args):
    folder = root / "examples"
    folder.mkdir()
    copy2(PROJECT / "examples/alphas.py", folder)
    (folder / "screens.py").write_text((PROJECT / "examples/screens.py").read_text() + EXTRA)
    if args.sample:
        spec = json.loads(args.sample.read_text())
    else:
        tickers = [f"T{i:02d}" for i in range(8)]
        populate(Research(root / "seed", root / "setup"), tickers, short=True)
        spec = dict(data=str(root / "seed"), provider="yahoo", start="2024-06-28T18:45:00+00:00", tickers=tickers)
    (root / "sample.json").write_text(json.dumps(spec))
    for mode in ("normal", "simulation"):
        for count in args.screens:
            reference = None
            target = "V3" if args.v3_src else "V4"
            records = {"V2.3": [], target: []}
            for trial in range(args.rounds):
                order = list(records) if trial % 2 == 0 else list(reversed(records))
                if args.full and trial == 0:
                    order.insert(0, "full")
                for version in order:
                    current = args.v3_src or PROJECT / "src"
                    src = (current if version == target else args.v23_src).resolve()
                    print(mode, count, trial + 1, version, flush=True)
                    subprocess.run([sys.executable, "-B", __file__, "--worker", str(root), mode, version,
                                    str(count), str(src)], env={**os.environ, "PYTHONPATH": str(src)}, check=True)
                    decisions = (root / "decisions.json").read_text()
                    if reference is None:
                        reference = decisions
                    assert decisions == reference, (mode, count, version, trial)
                    if version != "full":
                        records[version].append(json.loads((root / "metrics.json").read_text()))
            for version, runs in records.items():
                for step in STEPS:
                    yield dict(mode=mode, screens=count, version=version, step=step, rounds=args.rounds,
                               **{k: round(median(r[step][k] for r in runs), 3) for k in runs[0][step]})


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--v23-src", type=Path, help="Trusted frozen V2.3 src directory")
    parser.add_argument("--v3-src", type=Path, help="Reproduce the original V3 comparison from frozen source")
    parser.add_argument("--rounds", default=3, type=int)
    parser.add_argument("--screens", default=[1, 3, 5, 10], nargs="+", type=int, choices=range(1, 11))
    parser.add_argument("--full", action="store_true", help="Also compare every decision with full recalculation")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--sample", type=Path, help="JSON with data (small isolated store to copy), provider, "
                        "tickers, start (75 minutes before a regular close), optional adjusted pipeline ID as pipeline")
    parser.add_argument("--worker", nargs=5, help=SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        root, mode, version, count, source = args.worker
        return _measure(Path(root), mode, version, int(count), source)
    if not args.v23_src or args.rounds < 1:
        parser.error("Provide --v23-src and at least one round.")
    with TemporaryDirectory() as folder:
        rows = list(_benchmark(Path(folder), args))
    print("All decisions and clocks matched exactly.")
    if args.csv:
        with args.csv.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    else:
        for row in rows:
            print(row)


if __name__ == "__main__":
    main()
