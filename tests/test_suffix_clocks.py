"""Late-listed tickers share only exact suffixes of a verified trading clock."""

from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from research import AlphaLibrary, Strategy
from research.backtesting import signal_schedule
from research.backtesting.engine import _PreflightFrames
from research.strategies.rules import prepare_signals
from test_unified_rules import _snapshot


@pytest.fixture
def market():
    times = ["2024-06-06T20:00", "2024-06-07T13:45", "2024-06-07T14:00",
             "2024-06-07T14:15", "2024-06-07T14:30"]
    data = _snapshot("15m", times, {"A": [1] * 3, "B": [1] * 5, "C": [1] * 3})
    grid = data.bars["B"]
    data.bars["A"] = grid[2:]
    data.bars["C"] = grid[2:]
    starts = {s: bars[1].open for s, bars in data.bars.items()}
    library = AlphaLibrary()
    strategy = Strategy("test", "Always buy", "15m")
    strategy.buy()(lambda ctx: True)
    return replace(data, effective_starts=starts), strategy.compile({}, library.registry)


def _schedule(data, strategy):
    grid = data.bars["B"]
    return signal_schedule.SignalSchedule(
        _PreflightFrames(data.frames), strategy, SimpleNamespace(decide=None),
        grid[1].open, grid[-1].close, data.bars, data.effective_starts,
    )


def test_suffix_shares_close_storage_and_preserves_local_indices(market, monkeypatch):
    data, strategy = market
    signals = prepare_signals(strategy, {"15m": data})
    axis = signals.axes["15m"]
    late = signals.clocks["A", "15m"]
    assert late.offset == 2 and np.shares_memory(axis.closes, late.closes)
    assert not late.closes.flags.writeable
    for stamp in [*axis.closes, axis.closes[-1] + 86400]:
        assert signals._index(late, stamp, include_daily=False) == late.index(stamp)

    normalized = []
    original = signal_schedule._clock

    def track(calendar, stamps, daily):
        normalized.append(calendar)
        return original(calendar, stamps, daily)

    monkeypatch.setattr(signal_schedule, "_clock", track)
    schedule = _schedule(data, strategy)
    assert normalized == [data.bars["B"]]
    assert schedule.offsets == {"A": -1, "B": 1, "C": -1}
    assert schedule.warmup == {"A": 1, "B": 1, "C": 1}


def test_different_interior_close_keeps_own_clock_and_fails_schedule_validation(market):
    data, strategy = market
    first, middle, last = data.bars["A"]
    changed = replace(middle, close=middle.close - timedelta(minutes=1))
    data.bars["A"] = first, changed, last
    signals = prepare_signals(strategy, {"15m": data})
    late = signals.clocks["A", "15m"]
    assert late.offset is None
    assert signals._index(late, int(changed.close.timestamp()), include_daily=False) == 1
    with pytest.raises(ValueError, match="A execution timestamps differ"):
        _schedule(data, strategy)


def test_daily_suffix_excludes_new_close_until_next_session(market):
    data, _ = market
    daily = _snapshot("1d", ["2024-06-05T20:00", "2024-06-06T20:00", "2024-06-07T20:00"],
                      {"A": [1] * 2, "B": [1] * 3, "C": [1] * 3})
    daily.bars["A"] = daily.bars["B"][1:]
    strategy = Strategy("test", "Daily screen", "15m")
    screen = strategy.filter(timeframe="1d")(lambda ctx: list(ctx.universe))
    strategy.buy(requires=[screen], id="buy")(lambda ctx: True)
    signals = prepare_signals(strategy.compile({}, AlphaLibrary().registry), {"15m": data, "1d": daily})
    late = signals.clocks["A", "1d"]
    assert late.offset == 1
    for index, stamp in enumerate(signals.axes["1d"].closes):
        assert signals._index(late, stamp, include_daily=True) == index - 1
        assert signals._index(late, stamp, include_daily=False) == max(-1, index - 2)


def test_mapping_timestamps_and_frame_columns_are_still_checked(market):
    data, strategy = market
    bars = data.bars["A"]
    data.bars["A"] = {bar.timestamp: (bar.open, bar.close) for bar in bars}
    assert _schedule(data, strategy).warmup["A"] == 1
    del data.bars["A"][bars[1].timestamp]
    with pytest.raises(ValueError, match="Missing calendar times"):
        _schedule(data, strategy)
    data.bars["A"] = bars
    frame = data.frames["A"]
    data.frames["A"] = frame.with_columns(pl.Series("symbol", ["A", None, "A"]))
    with pytest.raises(ValueError, match="keyed ticker"):
        _schedule(data, strategy)
    data.frames["A"] = frame.with_columns(pl.col("timestamp") + timedelta(minutes=1))
    with pytest.raises(ValueError, match="A execution timestamps differ"):
        _schedule(data, strategy)
