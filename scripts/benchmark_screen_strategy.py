"""Compare V4 hand-written filters and V5 screen bindings on isolated local data."""

from argparse import ArgumentParser, SUPPRESS
import csv
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
from shutil import copytree
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


PROJECT = Path(__file__).resolve().parents[1]
TABLES = ("orders", "trades", "completed_trades", "open_positions", "positions", "equity",
          "rebalances", "targets", "factor_values")
ALPHAS = """
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("momentum", "momentum", "1d", 20)
alphas.add("price", "close", "15m")
alphas.add("average", "sma", "15m", 7)
"""
CALLBACK = """
@target.filter(timeframe="1d", alphas=["momentum"], id="screen:leaders"{required})
def leaders(ctx):
    return ctx.top_n("momentum", 3)
"""
STRUCTURED = 'target.filter(Alpha("momentum").top_n(3), id="screen:leaders")\n'
ACTIONS = {
    "structured": """
s.buy_when(Alpha("price") > Alpha("average"), id="buy")
s.sell_when(Alpha("price") < Alpha("average"), id="sell")
""",
    "python": """
@s.buy(alphas=["price", "average"])
def buy(ctx):
    return ctx.alpha("price") > ctx.alpha("average")
@s.sell(alphas=["price", "average"])
def sell(ctx):
    return ctx.alpha("price") < ctx.alpha("average")
""",
    "portfolio": """
s.allocation(weights=[dict(factor="momentum")], selection=selection,
             schedule=dict(name="daily", version="1", config={}),
             portfolio=dict(name="equal_weight", version="1", config={"top_n": 3}),
             max_turnover=2, max_position_weight=.4, cash_reserve=.02)
""",
}


def _strategy(root, version, kind):
    from research import load_files, load_screens

    manual = version == "V4"
    portfolio = kind == "portfolio"
    files = root / "examples"
    files.mkdir()
    (files / "alphas.py").write_text(ALPHAS)
    condition = CALLBACK.format(required=', required_for="buy"' if manual else '') if kind == "python" else STRUCTURED
    mode = "portfolio" if portfolio else "signals"
    code = f'''from research import Alpha, Strategy
strategy = s = target = Strategy("leader_test", timeframe="15m", mode="{mode}")
selection = None
'''
    if manual:
        code += condition
        code += ('selection = "screen:leaders"\n' if portfolio else
                 's.position_management(exit_on_screen_failure="screen:leaders")\n')
    (files / "strategies.py").write_text(code + ACTIONS[kind])
    (files / "screens.py").write_text('''from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
target = screens.create("leaders", timeframe="1d")
''' + condition)
    strategies = load_files("examples/alphas.py", "examples/strategies.py", project_dir=root)
    if manual:
        return strategies.resolve("leader_test")
    plan = load_screens("examples/alphas.py", "examples/screens.py", project_dir=root).resolve("leaders")
    return strategies.resolve("leader_test", screen=plan, exit_on_screen_failure=not portfolio)


def _worker(root, mode, version, kind, src):
    import research
    from research import Research
    from research.simulation import Simulator

    assert Path(research.__file__).resolve().parents[1] == Path(src)
    spec = json.loads((root / "spec.json").read_text())
    view = Research(root / "data", root / "runs")
    strategy = _strategy(root, version, kind)
    end = datetime.fromisoformat(spec["start"]) + timedelta(minutes=75)
    start = end - timedelta(days=7, hours=6, minutes=30)
    pipeline = spec.get("pipeline")
    ids = dict.fromkeys(("1d", "15m"), pipeline) if pipeline else None
    opts = dict(provider=spec["provider"], tickers=spec["tickers"], layer="processed" if pipeline else "raw")
    if mode == "simulation":
        sim = Simulator(view)
        run = sim.start(start=start, pipelines=ids, **opts)
        run = sim.advance(run, int((end - start).total_seconds()), "second")
        assert run.now == end
        view = sim.research(run)
    if pipeline:
        opts.update(pipeline_ids=ids, research_mode="adjusted_price")
    started = perf_counter()
    run = view.backtest(strategies=[strategy], start=start, end=end, execution_engine="python", **opts)
    ms = 1000 * (perf_counter() - started)
    result, = run.results
    assert result.trades.height and result.equity.height
    assert set(run.manifest["tickers"]) == set(spec["tickers"])
    if version == "V5":
        assert run.manifest["strategy_files"]["screen_id"] == "leaders"
    # Include row order, exact serialized floats, nulls and all signal evidence.
    digest = sha256(json.dumps(result.metrics, sort_keys=True, allow_nan=False).encode())
    counts = {}
    for name in TABLES:
        frame = getattr(result, name)
        counts[name] = frame.height
        digest.update(str(frame.schema).encode())
        digest.update(json.dumps(frame.rows(), default=str, allow_nan=False).encode())
    (root / "result.json").write_text(json.dumps(dict(ms=ms, checks=digest.hexdigest(), **counts)))


def _trial(spec, mode, version, kind, src):
    with TemporaryDirectory() as folder:
        root = Path(folder)
        copytree(spec["data"], root / "data")
        (root / "spec.json").write_text(json.dumps(spec))
        src = str(src.resolve())
        subprocess.run([sys.executable, "-B", __file__, "--worker", folder, mode, version, kind, src],
                       env={**os.environ, "PYTHONPATH": src}, check=True)
        return json.loads((root / "result.json").read_text())


def _compare(args):
    sources = {"V4": args.v4_src, "V5": PROJECT / "src"}
    for sample in args.sample:
        spec = json.loads(sample.read_text())
        layer = "adjusted" if spec.get("pipeline") else "raw"
        for mode in ("normal", "simulation"):
            for kind in ACTIONS:
                trials = {v: [] for v in sources}
                comparisons = set()
                for i in range(args.rounds):
                    for version in (sources if i % 2 == 0 else reversed(sources)):
                        result = _trial(spec, mode, version, kind, sources[version])
                        trials[version].append(result.pop("ms"))
                        comparisons.add(result.pop("checks"))
                        assert len(comparisons) == 1, (sample, mode, kind, version, i)
                row = dict(sample=layer, tickers=len(spec["tickers"]), mode=mode, strategy=kind, rounds=args.rounds,
                           **{v + "_ms": round(median(times), 3) for v, times in trials.items()}, **result)
                print(row, flush=True)
                yield row


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--v4-src", type=Path)
    parser.add_argument("--sample", type=Path, action="append", help="Isolated sample JSON, raw or adjusted")
    parser.add_argument("--rounds", default=1, type=int)
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--worker", nargs=5, help=SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        return _worker(Path(args.worker[0]), *args.worker[1:])
    if not args.sample or not args.v4_src or args.rounds < 1:
        parser.error("Provide --sample, --v4-src and at least one round.")
    rows = list(_compare(args))
    if args.csv:
        with args.csv.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
