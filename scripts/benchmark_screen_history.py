"""Measure standalone, recorded and historical screening on an isolated V4 sample."""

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
from research import Research
from research.simulation import Simulator

if __package__:
    from .benchmark_screen_restart import EXTRA, PROJECT, SCREENS, _digest, _plans
else:
    from benchmark_screen_restart import EXTRA, PROJECT, SCREENS, _digest, _plans


# Offset in seconds from 19:45 UTC. Each group starts a new Python process.
LIVE = ((("cold", 0), ("repeat", 1), ("one_bar", 900)),
        (("restart_same", 900),),
        (("restart_advance", 1800), ("jump", 3600), ("close", 4500)))
RANGE = ((("history", -17100, 0),), (("reopen", -17100, 0),), (("extend", 900, 4500),))
COUNTERS = ("new_bars", "loaded_bars", "prepared_bars", "new_alpha_outputs",
            "replayed_alpha_outputs", "verified_files", "restored_feeds", "history_written")
VARIANTS = ("V4", "V5", "V5-record", "V4-loop", "V5-history")


def _stamp(results, stamp, run):
    for key, result in results.items():
        assert result.screen_id == key and result.as_of == stamp
        assert result.simulation_id == (run.run_id if run else None)
        assert result.closed_at and result.closed_at <= stamp


def _worker(root, clock, variant, session, source):
    assert Path(research.__file__).resolve().parents[1] == Path(source)
    assert hasattr(Research, "screen_history") == variant.startswith("V5")
    spec = json.loads((root / "spec.json").read_text())
    base = datetime.fromisoformat(spec["start"])
    app = Research(root / "data", root / "runs")
    sim = Simulator(app) if clock == "simulation" else None
    pipeline = spec.get("pipeline")
    ids = dict.fromkeys(("1d", "15m"), pipeline) if pipeline else None
    options = dict(provider=spec["provider"], tickers=spec["tickers"], layer="processed" if pipeline else "raw")
    replay = variant in ("V4-loop", "V5-history")
    first = base + timedelta(seconds=RANGE[0][0][1] if replay else 0)
    run = None
    if sim:
        run = sim.active() if session else sim.start(start=first, pipelines=ids, **options)
        token = root / "pinned"
        if not session:
            token.write_text(run.run_id)
        assert token.read_text() == run.run_id
    if pipeline:
        options.update(pipeline_ids=ids, research_mode="adjusted_price")
    plans = _plans(root, "cold")
    rows = []
    for step, *offsets in (RANGE if replay else LIVE)[session]:
        stamps = [base + timedelta(seconds=n) for n in range(offsets[0], offsets[-1] + 1, 900)]
        end = stamps[-1]
        if sim and end > run.now:
            run = sim.advance(run, int((end - run.now).total_seconds()), "second")
        view = sim.research(run) if sim else app
        signatures = {}
        elapsed = 0.
        totals = dict.fromkeys(COUNTERS, 0)
        if variant == "V5-history":
            begin = perf_counter()
            history = view.screen_history(plans, start=first, end=end, **options)
            elapsed = perf_counter() - begin
            totals.update({k: history.stats.get(k, 0) for k in COUNTERS})
            for row in history.decisions.iter_rows(named=True):
                key, when = row["screen_id"], row["closed_at"]
                if when < stamps[0]:
                    continue
                result = history.result(key, when)
                _stamp({key: result}, when, run)
                signatures[key, when] = _digest({key: result})
            if step == "reopen":
                assert not any(totals[k] for k in ("new_bars", "new_alpha_outputs", "history_written")), totals
            if step == "extend":
                assert totals["new_bars"] == 6 * len(options["tickers"]), totals
        else:
            if variant == "V5-record":
                options["record_history"] = True
            for stamp in stamps:
                begin = perf_counter()
                results = view.screen_many(plans, as_of=stamp, **options)
                elapsed += perf_counter() - begin
                assert list(results) == list(SCREENS)
                _stamp(results, stamp, run)
                for key, result in results.items():
                    assert result.frame.height == len(options["tickers"])
                    if not replay or result.closed_at == stamp:
                        signatures[key, stamp] = _digest({key: result})
                stats = results[SCREENS[0]].stats
                for counter in totals:
                    totals[counter] += stats.get(counter, 0)
            if variant == "V5-record" and step == "close":
                journal = view.load_screen_history(stats["history_id"])
                for item in journal.decisions.iter_rows(named=True):
                    key, when = item["screen_id"], item["closed_at"]
                    if when >= first:
                        result = journal.result(key, when)
                        signatures["saved-" + key, when] = _digest({key: result})
            if not replay and step != "cold":
                n = len(options["tickers"])
                expected = n * dict(one_bar=1, restart_advance=1, jump=2, close=2).get(step, 0)
                assert totals["new_bars"] == totals["loaded_bars"] == totals["prepared_bars"] == expected, totals
                assert totals["new_alpha_outputs"] == 4 * expected and not totals["replayed_alpha_outputs"], totals
                if step.startswith("restart"):
                    assert totals["restored_feeds"] == n * 2, totals
        ms = 1000 * elapsed
        print(clock, variant, step, round(ms, 2), "ms", totals["new_bars"], "bars", flush=True)
        rows.append(dict(step=step, ms=ms, **totals, peak_mib=getrusage(RUSAGE_SELF).ru_maxrss / 1024,
                         checks={f"{k}@{when.isoformat()}": v for (k, when), v in signatures.items()}))
    (root / f"{session}.json").write_text(json.dumps(rows))


def trial(spec, clock, variant, source):
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        copytree(spec["data"], root / "data")
        (root / "spec.json").write_text(json.dumps(spec))
        (root / "examples").mkdir()
        copy2(PROJECT / "examples/alphas.py", root / "examples")
        (root / "examples/screens.py").write_text((PROJECT / "examples/screens.py").read_text() + EXTRA)
        rows = []
        for i in range(3):
            subprocess.run([sys.executable, "-B", __file__, "--worker", tmp, clock, variant, str(i),
                            str(source.resolve())], check=True, env={**os.environ, "PYTHONPATH": str(source.resolve())})
            rows.extend(json.loads((root / f"{i}.json").read_text()))
        return rows


def compare(sample, mode, count, measurements):
    reference = {row["step"]: row["checks"] for name in ("V4", "V4-loop") for row in measurements[name][0]}
    assert len(reference["history"]) == 40 and len(reference["extend"]) == 11
    by_close = reference["history"] | reference["extend"]
    for variant, trials in measurements.items():
        for group in zip(*trials, strict=True):
            step = group[0]["step"]
            for row in group:
                actual = row["checks"]
                saved = {k.removeprefix("saved-"): v for k, v in actual.items() if k.startswith("saved-")}
                if variant == "V5-record" and step == "close":
                    assert len(saved) == 13 and all(by_close[k] == v for k, v in saved.items()), saved
                assert {k: v for k, v in actual.items() if not k.startswith("saved-")} == reference[step], (
                    sample, mode, variant, step)
            yield dict(sample=sample, tickers=count, mode=mode, variant=variant, step=step, rounds=len(trials),
                       **{k: round(median(r[k] for r in group), 3) for k in group[0] if k not in ("step", "checks")})


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--v4-src", type=Path)
    parser.add_argument("--rounds", default=3, type=int)
    parser.add_argument("--sample", type=Path, help="Isolated 8-stock sample as in benchmark_screen_restart.py")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--worker", nargs=5, help=SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        root, clock, variant, session, src = args.worker
        return _worker(Path(root), clock, variant, int(session), src)
    if not args.sample or not args.v4_src or args.rounds < 1:
        parser.error("Provide --sample, --v4-src and at least one round.")
    spec = json.loads(args.sample.read_text())
    sample = "adjusted" if spec.get("pipeline") else "raw"
    rows = []
    for mode in ("normal", "simulation"):
        data = {key: [] for key in VARIANTS}
        for i in range(args.rounds):
            for name in (VARIANTS if i % 2 == 0 else reversed(VARIANTS)):
                src = args.v4_src if name.startswith("V4") else PROJECT / "src"
                data[name].append(trial(spec, mode, name, src))
        rows.extend(compare(sample, mode, len(spec["tickers"]), data))
    if args.csv:
        with args.csv.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    print("All recorded, replayed and live decisions matched V4.")


if __name__ == "__main__":
    main()
