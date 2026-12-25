"""Reusing calendar labels must keep per-revision coverage and issues independent."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import polars as pl
import pytest

from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing import Pipeline
from research import PreflightError, Research
from research.datasets import prepare_snapshot
from research.instruments import ExpectedBar
from research.processed import AdjustmentValidation, _resampled_coverage, timestamp_set
from test_mtf_research import _at, _feed


def test_live_processor_access_rechecks_identity():
    step = SimpleNamespace(name="test", version="1", config={"x": 1}, transform=lambda *_: None)
    configured = Pipeline([step])
    assert configured.verified_processors()[0] is step
    step.config["x"] = 2
    with pytest.raises(ProcessingError, match="identity/config changed"):
        configured.verified_processors()


@pytest.mark.parametrize("unit", ["ms", "us"])
def test_timestamp_sets_retain_exact_labels_and_distinct_membership(unit):
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    stamps = [epoch - timedelta(milliseconds=1), epoch, _at(11, 13, 30) + timedelta(milliseconds=123)]
    if unit == "us":
        stamps.append(epoch + timedelta(microseconds=1))
    series = pl.Series(stamps, dtype=pl.Datetime(unit, "UTC"))
    assert timestamp_set(series) == set(stamps)
    assert timestamp_set(series.slice(1)) == set(stamps[1:])


def test_same_quarter_grid_checks_each_source_and_shortened_close():
    cache = AdjustmentValidation()
    start = _at(8, 20, 30)
    step = timedelta(minutes=15)
    bars = (ExpectedBar(start, start, start + 2 * step),)
    item = SimpleNamespace(first_timestamp=start, last_timestamp=start)
    parent = SimpleNamespace(dataset_id="source", quality=SimpleNamespace(omitted_bars=()))

    def check(grid, stamps):
        source = pl.Series(stamps, dtype=pl.Datetime("ms", "UTC"))
        return _resampled_coverage([parent], {"source": (parent, source)}, item, grid, frozenset(),
                                   drop=False, signal_feed=True, cache=cache)

    assert not check(bars, [start, start + step]).partial
    partial = check(bars, [start])
    assert partial.stale_closes == partial.partial == {start}
    assert not check((ExpectedBar(start, start, start + step),), [start]).partial


def test_unfinished_schedule_reports_every_ticker(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for symbol in ("A", "B"):
        _feed(app, symbol, "15m")
    with pytest.raises(PreflightError) as failed:
        prepare_snapshot(app.pipeline, tickers=["A", "B"], timeframe="15m", provider="massive",
                         start=_at(11), end=_at(12), as_of=_at(11, 19, 45), lookback=0)
    assert [(issue.ticker, issue.code, issue.timestamps) for issue in failed.value.report.issues] == [
        ("A", "unfinished_bars", (_at(11, 19, 45),)), ("B", "unfinished_bars", (_at(11, 19, 45),))]
