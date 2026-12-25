"""Compare incremental screens with scalar windows and backtest portfolio decisions."""

from pathlib import Path
from shutil import copyfile
from textwrap import dedent

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from data_pipeline import DataRequest
from research import Instrument, load_screens
from research.datasets import prepare_snapshot
from research.instruments import expected_bars
from research.simulation import Simulator
from research.strategies.rules import prepare_portfolio
from test_file_definitions import catalog
from test_screening import _at, research


def _plans(root):
    examples = root / "examples"
    examples.mkdir()
    copyfile(Path(__file__).parents[1] / "examples/alphas.py", examples / "original.py")
    pair = catalog(root, """
        from .original import alphas

        @alphas.custom("smooth", "15m", lookback=3, depends_on=["sma_spread_15m"])
        def smooth(bars, inputs):
            return inputs["sma_spread_15m"].mean()
    """, """
        from research import Alpha
        strategy = Strategy("mirror", timeframe="15m", mode="portfolio")
        gate = strategy.filter(Alpha("mean_range") > .0278, Alpha("smooth") > 0)
        strategy.allocation(weights=[dict(factor="smooth")], selection=gate)
    """)
    (examples / "screens.py").write_text(dedent("""
        from research import Alpha, ScreenLibrary
        screens = ScreenLibrary()
        s = screens.create("live", timeframe="15m")
        s.filter(Alpha("mean_range") > .0278, Alpha("smooth") > 0)
        s.show("mean_range", "sma_spread_15m", "smooth")
    """))
    plan = load_screens("examples/alphas.py", "examples/screens.py", project_dir=root).resolve("live")
    return plan, pair.resolve("mirror").worker


def _market(app, tf, start, gap=None):
    request = DataRequest("ABC", start, _at(24), tf, "yahoo")
    grid = expected_bars(Instrument("ABC"), start=start, end=request.end, timeframe=tf)
    # Integral closes keep the independent simple averages exactly representable
    # up to division. A sharp reversal and a missing bar test expiry and restart.
    prices = pl.Series("close", [100. + i if gap is None or i < gap else 200. - i for i in range(len(grid))])
    bars = pl.DataFrame({"timestamp": [bar.timestamp for bar in grid], "symbol": "ABC",
                         "open": prices + .25, "high": prices + 2, "low": prices - 1,
                         "close": prices, "volume": 100.})
    app.pipeline.ingest_frame(request, bars if gap is None else bars.filter(pl.int_range(pl.len()) != gap))
    return prepare_snapshot(app.pipeline, tickers=["ABC"], start=start, end=request.end,
                            timeframe=tf, lookback=0, signal_feed=True, trade_valid_stretches=True)


def _scalar(prices):
    """Evaluate only windows ending at the cutoff, without the alpha optimizer."""
    def spread(p):
        return (sum(p[-10:]) / 10) / (sum(p[-20:]) / 20) - 1

    last = spread(prices) if len(prices) >= 20 else None
    smooth = pl.Series([spread(prices[:-2]), spread(prices[:-1]), last]).mean() if len(prices) >= 22 else None
    return last, smooth


@pytest.mark.parametrize("simulation", [False, True])
def test_custom_screen_matches_scalar_windows_and_full_backtest_at_each_close(research, tmp_path, simulation):
    plan, strategy = _plans(tmp_path)
    gap = 27
    daily = _market(research, "1d", _at(2))
    intraday = _market(research, "15m", _at(22), gap)
    # Portfolio selection uses the same completed daily bar at the closing bell.
    # Its batch calculation sees both sessions, including data beyond early cutoffs.
    portfolio = prepare_portfolio(strategy, {"1d": daily, "15m": intraday})
    bars = intraday.bars["ABC"]
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=bars[21].close, layer="raw", provider="yahoo")
    # The daily gate turns false at the first closing bell (25). The intraday
    # gap resets both SMAs. The spread recovers at 47, its three-bar mean at 49.
    for i in (21, 22, 25, 26, gap, 28, 46, 47, 49, 51):
        cutoff = bars[i].close
        if simulation:
            if cutoff > run.now:
                run = sim.advance(run, int((cutoff - run.now).total_seconds()), "second")
            current = sim.research(run)
        else:
            current = research
        args = dict(tickers=["ABC"], as_of=None if simulation else cutoff)
        result = current.screen(plan, **args)
        full = current.screen(plan, incremental=False, **args)
        assert_frame_equal(result.frame, full.frame, check_exact=True)
        assert result.closed_at == full.closed_at == cutoff
        days = [bar for bar in daily.bars["ABC"] if bar.close <= cutoff]
        assert result.feed_closes == full.feed_closes == {"1d": days[-1].close, "15m": cutoff}

        # The fixture has a range of 3 and closes of 100, 101, ... . Build
        # the reference directly so physical feed chunks cannot affect it.
        daily_range = pl.Series([3. / (100 + j) for j in range(len(days) - 10, len(days))]).mean()
        start = 0 if i < gap else gap + 1
        prices = intraday.frames["ABC"]["close"][start:i + 1].to_list()
        spread, smooth = _scalar(prices)
        row = result.frame.row(0, named=True)
        assert (row["mean_range"], row["sma_spread_15m"], row["smooth"]) == (daily_range, spread, smooth)
        expected = None if smooth is None else daily_range > .0278 and smooth > 0
        reference = portfolio("ABC", i)
        assert row["matched"] is reference["__selected"] is expected
        if expected is not None:
            for alias in plan.show:
                assert row[alias] == reference[alias]
