"""Time full and incremental screens on both clocks with independent catalogs."""

from argparse import ArgumentParser, SUPPRESS
from datetime import UTC, datetime, timedelta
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

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal

from data_pipeline import DataRequest
import research
from research import Instrument, Research, load_screens
from research.instruments import expected_bars
from research.simulation import Simulator


PROJECT = Path(__file__).resolve().parents[1]
END = datetime(2024, 7, 1, tzinfo=UTC)
CLOCKS = ("normal", "simulation")


def populate(app, tickers, short):
    # The short case bounds the cost of the universe-size sweep. Both
    # histories include the warm-up and multiple real exchange sessions.
    starts = {"1d": (5, 28), "15m": (6, 27)}
    for tf, (month, day) in starts.items():
        start = datetime(2024, month, day, tzinfo=UTC) if short else datetime(2024, 1, 1, tzinfo=UTC)
        grid = expected_bars(Instrument(tickers[0]), start=start, end=END, timeframe=tf)
        stamps = [bar.timestamp for bar in grid]
        steps = np.arange(len(grid))
        for i, ticker in enumerate(tickers):
            prices = 80 + i % 99 + steps * .015 + np.sin(i + steps / 3)
            high = prices + 1.6 + (i % 5) * .5 + np.cos(i + steps / 3) * .2
            frame = pl.DataFrame({"timestamp": stamps, "symbol": ticker, "volume": 100.,
                                  "open": prices - .1, "close": prices, "high": high, "low": prices - 1.})
            app.pipeline.ingest_frame(DataRequest(ticker, start, END, tf, "yahoo"), frame)
        print(f"{tf} · {len(grid):,} bars per ticker", flush=True)


def _examples(root, case):
    folder = root / "examples"
    folder.mkdir()
    copy2(PROJECT / "examples/alphas.py", folder)
    if case == "builtins":
        copy2(PROJECT / "examples/screens.py", folder)
        return "intraday_cross"
    # Keep benchmark-only formulas out of the user's alpha library.
    rules = '''from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
s = screens.create("range_and_spread", timeframe="15m")
trend = s.filter(Alpha("mean_range") > .03, timeframe="1d")
s.filter(Alpha("sma_spread_15m").cross_above(0), requires=[trend])
s.show("mean_range", "sma_spread_15m", "sma_15m_10", "sma_15m_20")
'''
    if case == "python":
        with (folder / "alphas.py").open("a") as source:
            source.write('''
@alphas.custom("positive_count", "15m", 5, depends_on=["sma_spread_15m"])
def positive_count(bars, inputs):
    return sum(value > 0 for value in inputs["sma_spread_15m"].to_list())
''')
        rules += 's.filter(Alpha("positive_count") >= 1)\ns.show("positive_count")\n'
    (folder / "screens.py").write_text(rules)
    return "range_and_spread"


def _copy_market(source, target):
    if Path(source).suffix == ".parquet":
        os.link(source, target)
    else:
        copy2(source, target)


def _clock(app, tickers, cutoffs, simulation):
    if simulation:
        simulator = Simulator(app)
        run = simulator.start(start=cutoffs[0], layer="raw", provider="yahoo", tickers=tickers)
    for cutoff in cutoffs:
        if simulation:
            if run.now < cutoff:
                run = simulator.advance(run, int((cutoff - run.now).total_seconds()), "second")
            yield simulator.research(run), None, run.run_id
        else:
            yield app, cutoff, None


def _worker(root, mode, version, src):
    """Use a fresh interpreter for each version, including the memory high-water mark."""
    assert Path(research.__file__).resolve().parents[1] == Path(src).resolve()
    config = json.loads((root / "config.json").read_text())
    plan = load_screens("examples/alphas.py", "examples/screens.py", project_dir=root).resolve(config["screen"])
    folder = root / mode / version
    copytree(root / "seed", folder / "data", copy_function=_copy_market)
    app = Research(folder / "data", folder / "runs")
    tickers = config["tickers"]
    cutoffs = [datetime.fromisoformat(t) for t in config["cutoffs"]]
    clocks = _clock(app, tickers, cutoffs, mode == "simulation")
    measurements = []
    for i, (view, as_of, run_id) in enumerate(clocks):
        start = perf_counter()
        result = view.screen(plan, tickers=tickers, as_of=as_of, incremental=version != "V1")
        elapsed = perf_counter() - start
        assert result.simulation_id == run_id and result.as_of == cutoffs[i]
        assert result.closed_at == (cutoffs[0] if i == 1 else cutoffs[i])
        assert result.screen_id == plan.id and result.frame.height == len(tickers)
        assert not result.frame["matched"].null_count() and not result.stats["fallbacks"]
        if version != "V1":
            if (("new_alpha_outputs" in result.stats) != (version != "V2")
                    or ("loaded_bars" in result.stats) != (version in ("V2.2", "V2.3", "V3", "V4"))
                    or ("verified_files" in result.stats) != (version in ("V2.3", "V3", "V4"))
                    or ("restored_feeds" in result.stats) != (version == "V4")):
                raise ValueError(f"{src} is not a {version} screening source tree.")
        result.frame.write_ipc(folder / f"{i}.arrow")
        measurements.append(dict(seconds=elapsed, cutoff=cutoffs[i].isoformat(),
                                 closes={k: v.isoformat() for k, v in result.feed_closes.items()},
                                 peak_mib=getrusage(RUSAGE_SELF).ru_maxrss / 1024, **result.stats))
    (folder / "times.json").write_text(json.dumps(measurements))


def _scalar_check(root, rows, bars):
    """Reconstruct the mixed screen from contiguous prices without either engine."""
    def averages(prices, period):
        # Preserve the order in which TA-Lib adds and evicts closes.
        carry = 0.
        result = []
        for i, price in enumerate(prices):
            carry += price
            result.append(carry / period if i >= period - 1 else None)
            if i >= period - 1:
                carry -= prices[i + 1 - period]
        return result

    tables = [pl.read_ipc(root / "normal" / "V1" / f"{i}.arrow") for i in range(len(rows))]
    offsets = {bar.close.isoformat(): i - len(bars) for i, bar in enumerate(bars)}
    for index, symbol in enumerate(tables[0]["ticker"]):
        folder = root / "seed/raw/dataset=ohlcv/provider=yahoo" / f"symbol={symbol}"

        def prices(tf):
            path, = (folder / f"timeframe={tf}").glob("**/*.parquet")
            return pl.read_parquet(path, hive_partitioning=False).rechunk()

        daily = prices("1d")
        closes = prices("15m")["close"].to_list()
        fast, slow = (averages(closes, p) for p in (10, 20))
        for row, table in zip(rows, tables, strict=True):
            last = int(row["closes"]["1d"] == rows[-1]["closes"]["1d"])
            window = daily.slice(daily.height - 11 + last, 10)
            value = ((window["high"] - window["low"]) / window["close"]).mean()
            i = offsets[row["closes"]["15m"]]
            spread = fast[i] / slow[i] - 1
            previous = fast[i - 1] / slow[i - 1] - 1
            values = table.row(index, named=True)
            expected = (value, spread, fast[i], slow[i])
            actual = tuple(values[k] for k in ("mean_range", "sma_spread_15m", "sma_15m_10", "sma_15m_20"))
            assert np.asarray(actual).tobytes() == np.asarray(expected).tobytes(), (symbol, row["cutoff"])
            assert values["matched"] == (value > .03 and previous <= 0 < spread)


def _compare(root, measurements, steps, jump, n):
    for i in range(steps + 2):
        baseline = measurements["normal"]["V1"][i]
        expected = pl.read_ipc(root / "normal" / "V1" / f"{i}.arrow")
        for mode, versions in measurements.items():
            for version, rows in versions.items():
                row = rows[i]
                assert row["closes"] == baseline["closes"]
                actual = pl.read_ipc(root / mode / version / f"{i}.arrow")
                assert_frame_equal(actual, expected, check_exact=True)
                for col, dtype in actual.schema.items():
                    if dtype == pl.Float64:
                        assert actual[col].to_numpy().tobytes() == expected[col].to_numpy().tobytes()
                full = baseline["new_bars"]
                assert row["new_bars"] + row["reused_bars"] == full
                if version in ("V2.3", "V3", "V4"):
                    assert row["verified_files"] == 2 * n
                    assert row["reused_schemas"] == (2 * n if i else 0)
                    assert 0 < row["verification_seconds"] <= row["data_seconds"]
                if version != "V1" and i:
                    delta = 0 if i == 1 else (jump if i == steps else 1) + int(i == steps + 1)
                    assert row["new_bars"] == n * delta
                    if version in ("V2.2", "V2.3", "V3", "V4"):
                        assert row["full_feeds"] == row["parent_rows"] == 0
                        assert row["loaded_bars"] == row["prepared_bars"] == n * delta
    for mode, versions in measurements.items():
        print(f"\n{mode} · seconds per screen call")
        print("Version    Cold   Repeat  Forward updates → daily close    Median forward    Peak MiB")
        for version, rows in versions.items():
            times = [r["seconds"] for r in rows]
            print(f"{version:6}  " + "  ".join(f"{t:6.3f}" for t in times)
                  + f"       {median(times[2:]):7.3f}       {rows[-1]['peak_mib']:6.1f}")
    print(f"Exact results and clocks matched at all {steps + 2} cutoffs in both modes.")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--tickers", type=int, default=32)
    parser.add_argument("--steps", type=int, default=5, help="Forward steps ending at the closing bell")
    parser.add_argument("--jump", type=int, default=1, help="Bars in the penultimate forward step")
    parser.add_argument("--case", choices=["builtins", "mixed", "python"], default="builtins")
    parser.add_argument("--short-history", action="store_true", help="Use 23 daily and 52 intraday bars")
    parser.add_argument("--v2-src", type=Path, help="Trusted pre-V2.1 src directory for frozen V1 and V2")
    parser.add_argument("--v21-src", type=Path, help="Trusted V2.1 src directory for a direct comparison")
    parser.add_argument("--v22-src", type=Path, help="Trusted V2.2 src directory for a direct comparison")
    parser.add_argument("--v23-src", type=Path, help="Trusted V2.3 src directory for a direct comparison")
    parser.add_argument("--v3-src", type=Path, help="Trusted V3 src directory for a direct comparison")
    parser.add_argument("--json", type=Path, help="Save per-step measures after exact verification")
    parser.add_argument("--worker", nargs=4, help=SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        return _worker(Path(args.worker[0]), *args.worker[1:])
    if args.tickers < 1 or min(args.steps, args.jump) < 1 or args.steps + args.jump - 1 > 26:
        parser.error("Choose at least one ticker and positive steps covering at most 26 bars.")
    if args.steps == 1 and args.jump > 1:
        parser.error("A jump requires at least two forward steps.")
    tickers = [f"T{i:04d}" for i in range(args.tickers)]
    bars = expected_bars(Instrument(tickers[0]), start=END - timedelta(days=7), end=END, timeframe="15m")
    first = bars[-args.steps - args.jump].close
    cutoffs = [first, first + timedelta(seconds=1)]
    for i in range(args.steps, 0, -1):
        cutoffs.append(bars[-i - (args.jump - 1 if i > 2 else 0)].close)
    src = PROJECT / "src"
    sources = {"V1": (args.v2_src or args.v21_src or args.v22_src or args.v23_src or args.v3_src or src).resolve()}
    for version, path in (("V2", args.v2_src), ("V2.1", args.v21_src), ("V2.2", args.v22_src),
                          ("V2.3", args.v23_src), ("V3", args.v3_src)):
        if path:
            if not (path / "research/screening/engine.py").is_file():
                parser.error(f"Supply a {version} src directory containing research/screening")
            sources[version] = path.resolve()
    sources["V4"] = src
    with TemporaryDirectory() as directory:
        root = Path(directory)
        seed = Research(root / "seed", root / "setup")
        # Amortize catalog setup for the thousands of independent synthetic ingests.
        with seed.pipeline.store._session():
            pass
        with seed.pipeline.store._processing_session():
            populate(seed, tickers, args.short_history)
        config = dict(screen=_examples(root, args.case), tickers=tickers, cutoffs=[t.isoformat() for t in cutoffs])
        (root / "config.json").write_text(json.dumps(config))
        results = {}
        for mode in CLOCKS:
            results[mode] = {}
            for version, path in sources.items():
                print(f"{args.case} · {len(tickers):,} tickers · {version} · {mode}", flush=True)
                subprocess.run([sys.executable, "-B", __file__, "--worker", directory, mode, version, str(path)],
                               env={**os.environ, "PYTHONPATH": str(path)}, check=True)
                results[mode][version] = json.loads((root / mode / version / "times.json").read_text())
        _compare(root, results, args.steps, args.jump, len(tickers))
        if args.case == "mixed":
            _scalar_check(root, results["normal"]["V1"], bars)
            print("Every mixed-screen value and decision matched independent scalar windows.")
        if args.json:
            args.json.write_text(json.dumps(dict(case=args.case, tickers=len(tickers),
                                                 short_history=args.short_history, results=results), indent=2) + "\n")


if __name__ == "__main__":
    main()
