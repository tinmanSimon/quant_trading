"""Progress describes work without changing accounts or claiming premature success."""

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest

from dashboard.backtest_progress import BacktestProgressDisplay, progress_text
from research.backtesting import run_portfolio_backtest
from research.progress import BacktestProgress
from research.strategies import BracketStrategy
from signal_examples import always, momentum, simulate


def frame():
    base = datetime(2024, 1, 1, tzinfo=UTC)
    return pl.DataFrame({"timestamp": [base + timedelta(days=i) for i in range(5)],
                         "symbol": ["AAA"] * 5, "open": [100.] * 5, "high": [102.] * 5,
                         "low": [99.] * 5, "close": [101.] * 5, "volume": [1000.] * 5})


class Example(BracketStrategy):
    name, version, lookback = "progress_example", "1", 1
    stop_percentage, win_percentage = .98, 1.01

    @property
    def config(self):
        return {}

    def entry_signal(self, history):
        return True


@pytest.mark.parametrize("bracket", [False, True])
def test_date_events_exclude_warmup_and_leave_results_identical(bracket):
    data = frame()
    start, end = data['timestamp'][2], data['timestamp'][-1] + timedelta(days=1)
    fn = run_portfolio_backtest if bracket else simulate
    args = ({"AAA": data}, Example() if bracket else momentum(timeframe="1d"))
    events = []
    original = fn(*args, start=start, end=end)
    observed = fn(*args, start=start, end=end, progress=events.append)
    dates = [e for e in events if e.stage == 'simulation']
    assert dates[0].completed == 0
    assert dates[0].current_date == start.date()
    assert dates[-1].current_date == data['timestamp'][-1].date()
    assert dates[-1].completed == dates[-1].total
    assert [e.completed for e in dates] == sorted(e.completed for e in dates)
    for name in original.__dataclass_fields__:
        a, b = getattr(original, name), getattr(observed, name)
        assert a.equals(b) if isinstance(a, pl.DataFrame) else a == b


def test_preparation_reports_all_tickers_in_order_before_shared_simulation():
    a = frame()
    b = a.with_columns(pl.lit('BBB').alias('symbol'))
    events = []
    result = simulate({'BBB': b, 'AAA': a}, always("1d"),
                      start=a['timestamp'][2], end=a['timestamp'][-1] + timedelta(days=1),
                      progress=events.append)
    prep = [e for e in events if e.stage == 'preparation' and e.unit == 'calculations']
    assert [e.symbol for e in prep[:-1]] == ['AAA', 'BBB']
    assert [e.completed for e in prep] == [0, 1, 2]
    assert prep[-1].total == 2
    assert events.index(prep[-1]) < next(i for i, e in enumerate(events) if e.stage == 'simulation')
    assert result.trades['symbol'].to_list() == ['AAA', 'BBB']
    assert events[-1].completed == events[-1].total
    assert events[-1].stage == 'simulation'


class Widget:
    def __init__(self):
        self.updates, self.captions, self.removed = [], [], False

    def progress(self, value, text):
        self.updates.append((value, text))
        return self

    def caption(self, text):
        self.captions.append(text)

    def empty(self):
        self.removed = True


class UI:
    def __init__(self):
        self.bar, self.detail = Widget(), Widget()

    def progress(self, value, text):
        return self.bar.progress(value, text)

    def empty(self):
        return self.detail


def test_display_updates_dates_throttles_and_reports_failure(monkeypatch):
    import dashboard.backtest_progress as module
    now = [0.]
    monkeypatch.setattr(module, 'monotonic', lambda: now[0])
    ui = UI()
    display = BacktestProgressDisplay(ui)
    event = BacktestProgress('simulation', 0, 3, date(2024, 1, 2), unit='trading days')
    display(event)
    assert '2024-01-02' in ui.bar.updates[-1][1]
    count = len(ui.bar.updates)
    now[0] = .1
    display(BacktestProgress('simulation', 1, 3, date(2024, 1, 3)))
    assert len(ui.bar.updates) == count
    now[0] = .3
    display(BacktestProgress('simulation', 2, 3, date(2024, 1, 4)))
    assert ui.bar.updates[-1][0] == pytest.approx(2/3)
    assert '2024-01-04' in ui.bar.updates[-1][1]
    display.stop()
    assert ui.bar.removed
    assert 'Stopped.' in ui.detail.captions[-1]
    assert '2024-01-04' in ui.detail.captions[-1]


def test_stage_and_completion_updates_bypass_throttle(monkeypatch):
    import dashboard.backtest_progress as module
    monkeypatch.setattr(module, 'monotonic', lambda: 0)
    ui = UI()
    display = BacktestProgressDisplay(ui)
    for event in [BacktestProgress('validation'), BacktestProgress('preparation'),
                  BacktestProgress('simulation', 0, 1, date(2024, 1, 2)),
                  BacktestProgress('simulation', 1, 1, date(2024, 1, 2)),
                  BacktestProgress('saving'), BacktestProgress('complete', 1, 1)]:
        display(event)
    assert len(ui.bar.updates) == 7
    assert ui.bar.updates[-1][0] == 1
    assert 'Backtest complete' in ui.bar.updates[-1][1]
    assert 'Elapsed 1m 05s' in progress_text(BacktestProgress('preparation'), 65)
