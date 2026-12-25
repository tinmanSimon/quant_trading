"""Compare V3 and V4 across real interpreter restarts, using an isolated sample."""

from argparse import ArgumentParser, SUPPRESS
import csv
from datetime import datetime, timedelta
from hashlib import sha256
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
    from .benchmark_screen_batch import EXTRA, PROJECT, _decisions
else:
    from benchmark_screen_batch import EXTRA, PROJECT, _decisions


# Each group runs in its own interpreter. Group 2 exits without advancing.
SESSIONS = (
    (("cold", 0), ("repeat", 1), ("one_bar", 900)),
    (("restart_same", 900),),
    (("restart_advance", 1800), ("jump", 3600), ("close", 4500),
     ("threshold", 4500), ("add_existing", 4500), ("add_sma", 4500), ("remove_sma", 4500),
     ("reactivate_sma", 4500)),
)
SCREENS = ("intraday_cross", "daily_uptrend", "spread")
COUNTERS = ("new_bars", "loaded_bars", "prepared_bars", "parent_rows", "verified_files",
            "new_alpha_outputs", "replayed_alpha_outputs", "restored_feeds", "restored_alphas",
            "backfilled_alpha_outputs", "cache_bytes_written")


def _sessions(spec):
    if spec.get("steady"):
        # 15:00 through 20:45 UTC for the December regular session.
        return ((("cold", 0), *((f"one_bar_{i:02}", i * 900) for i in range(1, 24))),)
    return SESSIONS


def _plans(root, step):
    source = root / "examples/screens.py"
    if step == "threshold":
        source.write_text(source.read_text().replace('Alpha("momentum") > 0', 'Alpha("momentum") > .03'))
    catalog = load_screens("examples/alphas.py", "examples/screens.py", project_dir=root)
    ids = SCREENS
    if step == "add_existing":
        ids += ("leaders",)
    if step in ("add_sma", "reactivate_sma"):
        ids += ("longer",)
    return [catalog.resolve(key) for key in ids]


def _digest(results):
    decisions = _decisions(results)
    for name, result in results.items():
        decisions[name]["details"] = [result.explain(ticker) for ticker in result.frame["ticker"]]
    return sha256(json.dumps(decisions, sort_keys=True, default=str).encode()).hexdigest()


def _verify(stats, step, n, adjusted):
    assert stats["verified_files"] == n * (4 if adjusted else 2), stats
    assert not stats["fallbacks"] and not stats["replayed_alpha_outputs"], stats
    if step.startswith("restart"):
        assert stats["restored_feeds"] == 2 * n and stats["restored_alphas"] == 8 * n, stats
    if step == "add_sma":
        assert not stats["new_bars"] and stats["new_alpha_outputs"] == stats["backfilled_alpha_outputs"] > 0, stats
        return
    assert not stats["backfilled_alpha_outputs"], stats
    if step == "cold":
        return
    bars = n * dict(one_bar=1, restart_advance=1, jump=2, close=2).get(step, 0)
    assert stats["new_bars"] == stats["prepared_bars"] == stats["loaded_bars"] == bars, stats
    assert stats["parent_rows"] == (bars if adjusted else 0), stats
    assert stats["new_alpha_outputs"] == 4 * bars, stats
    if not bars:
        assert stats["cache_bytes_written"] == 0, stats


def _worker(root, mode, version, session, src):
    assert Path(research.__file__).resolve().parents[1] == Path(src)
    if hasattr(Research, "screen_cache_info") != (version != "V3"):
        raise ValueError(f"Incorrect source tree for {version}")
    spec = json.loads((root / "sample.json").read_text())
    start = datetime.fromisoformat(spec["start"])
    pipeline = spec.get("pipeline")
    app = Research(root / "data", root / "runs")
    sim = Simulator(app) if mode == "simulation" else None
    opts = dict(provider=spec["provider"], tickers=spec["tickers"], layer="processed" if pipeline else "raw")
    ids = dict.fromkeys(("1d", "15m"), pipeline) if pipeline else None
    if sim:
        run = sim.active() if session else sim.start(start=start, pipelines=ids, **opts)
        if session == 0:
            (root / "run").write_text(run.run_id)
        assert run.run_id == (root / "run").read_text()
    if pipeline:
        opts.update(pipeline_ids=ids, research_mode="adjusted_price")
    rows = []
    for step, offset in _sessions(spec)[session]:
        stamp = start + timedelta(seconds=offset)
        if sim and stamp > run.now:
            run = sim.advance(run, int((stamp - run.now).total_seconds()), "second")
        view = sim.research(run) if sim else app
        plans = _plans(root, step)
        begin = perf_counter()
        results = view.screen_many(plans, as_of=None if sim else stamp, incremental=version != "Full", **opts)
        ms = 1000 * (perf_counter() - begin)
        assert list(results) == [p.id for p in plans]
        for name, result in results.items():
            assert result.screen_id == name and result.as_of == stamp
            assert result.simulation_id == (run.run_id if sim else None)
            assert result.frame.height == len(spec["tickers"])
        stats = results[SCREENS[0]].stats
        print(mode, version, step, round(ms, 2), "ms", stats.get("cache_status", ""),
              stats.get("cache_reasons", []), flush=True)
        if version == "V4":
            _verify(stats, "one_bar" if step.startswith("one_bar_") else step, len(spec["tickers"]), bool(pipeline))
        cache = view.runs_dir / "screening" / "cache.sqlite"
        disk_bytes = cache.stat().st_size if cache.exists() else 0
        assert bool(disk_bytes) == (version == "V4")
        rows.append(dict(step=step, digest=_digest(results), ms=ms, disk_bytes=disk_bytes,
                         **{key: stats.get(key, 0) for key in COUNTERS},
                         load_ms=1000 * stats.get("cache_load_seconds", 0),
                         write_ms=1000 * stats.get("cache_write_seconds", 0),
                         peak_mib=getrusage(RUSAGE_SELF).ru_maxrss / 1024))
    (root / f"{session}.json").write_text(json.dumps(rows))


def _trial(spec, mode, version, source):
    src = source.resolve()
    with TemporaryDirectory() as folder:
        root = Path(folder)
        copytree(spec["data"], root / "data")
        (root / "sample.json").write_text(json.dumps(spec))
        (root / "examples").mkdir()
        copy2(PROJECT / "examples/alphas.py", root / "examples")
        (root / "examples/screens.py").write_text((PROJECT / "examples/screens.py").read_text() + EXTRA + '''
longer = screens.create("longer")
longer.filter(Alpha("close_1d") > Alpha("sma_1d_50"))
longer.show("close_1d", "sma_1d_50")
''')
        rows = []
        for i in range(len(_sessions(spec))):
            subprocess.run([sys.executable, "-B", __file__, "--worker", folder, mode, version, str(i), str(src)],
                           env={**os.environ, "PYTHONPATH": str(src)}, check=True)
            rows.extend(json.loads((root / f"{i}.json").read_text()))
        return rows


def _compare(args):
    spec = json.loads(args.sample.read_text())
    if args.steady:
        spec["steady"] = True
        spec["start"] = (datetime.fromisoformat(spec["start"]) - timedelta(hours=4, minutes=45)).isoformat()
    layer = "adjusted" if spec.get("pipeline") else "raw"
    sources = {"V3": args.v3_src, "V4": PROJECT / "src"}
    for mode in ("normal", "simulation"):
        trials = {name: [] for name in sources}
        reference = None
        if args.check_full:
            reference = {row["step"]: row["digest"] for row in _trial(spec, mode, "Full", sources["V4"])}
        for i in range(args.rounds):
            for version in (sources if i % 2 == 0 else reversed(sources)):
                rows = _trial(spec, mode, version, sources[version])
                for row in rows:
                    if reference is not None:
                        assert row["digest"] == reference[row["step"]], (mode, version, i, row["step"])
                reference = {row["step"]: row["digest"] for row in rows}
                trials[version].append(rows)
        for version, measurements in trials.items():
            for rows in zip(*measurements, strict=True):
                yield dict(sample=layer, tickers=len(spec["tickers"]), mode=mode, version=version,
                           step=rows[0]["step"], rounds=args.rounds,
                           **{key: round(median(r[key] for r in rows), 3)
                              for key in rows[0] if key not in ("step", "digest")})


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--v3-src", type=Path, help="Trusted frozen V3 src directory")
    parser.add_argument("--sample", type=Path, help="Small isolated sample JSON as for benchmark_screen_batch.py")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--check-full", action="store_true", help="Also compare to a full recalculation at every step")
    parser.add_argument("--steady", action="store_true", help="Measure 23 consecutive 15-minute advances without restart")
    parser.add_argument("--worker", nargs=5, help=SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        root, mode, version, session, src = args.worker
        return _worker(Path(root), mode, version, int(session), src)
    if not args.v3_src or not args.sample or args.rounds < 1:
        parser.error("Provide --v3-src, --sample and at least one round.")
    rows = list(_compare(args))
    if args.csv:
        with args.csv.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    print("V3 and V4 results, explanations and clocks matched exactly in both modes.")


if __name__ == "__main__":
    main()
