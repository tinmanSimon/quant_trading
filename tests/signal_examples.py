"""Small unified strategies and synthetic clocks for hand-calculated executions."""

from datetime import timedelta

from research.backtesting import run_portfolio_backtest
from research.datasets import DatasetSnapshot
from research.instruments import ExpectedBar
from research.strategies import UnifiedStrategy
from research.strategies.rules import prepare_signals


def always(timeframe="1h", *, exit_next=False):
    rules = [dict(name="buy", role="entry", condition=dict(op="always"))]
    if exit_next:
        rules.append(dict(name="sell", role="exit", condition=dict(op="always")))
    return UnifiedStrategy(execution_timeframe=timeframe, factors=[], rules=rules)


def momentum(lookback=1, timeframe="1h"):
    return UnifiedStrategy(
        execution_timeframe=timeframe,
        factors=[dict(id="change", name="momentum", lookback=lookback)],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="change", value=0)),
               dict(name="sell", role="exit", condition=dict(op="lte", factor="change", value=0))],
    )


def snapshot(frames, timeframe="1h", *, intervals=None):
    def bar(label):
        if intervals is not None:
            return ExpectedBar(label, *intervals[label])
        if timeframe == "1d":
            return ExpectedBar(label, label + timedelta(hours=14, minutes=30), label + timedelta(hours=21))
        assert timeframe == "1h"
        return ExpectedBar(label, label, label + timedelta(hours=1))

    clocks = {ticker: tuple(map(bar, frame["timestamp"])) for ticker, frame in frames.items()}
    return DatasetSnapshot(frames, clocks, {})


def simulate(frames, strategy, *, intervals=None, progress=None, **options):
    timeframe = strategy.execution_timeframe
    data = snapshot(frames, timeframe, intervals=intervals)
    signals = prepare_signals(strategy, {timeframe: data}, progress=progress)
    return run_portfolio_backtest(frames, strategy, signals=signals, bar_times=data.bars,
                                  progress=progress, **options)
