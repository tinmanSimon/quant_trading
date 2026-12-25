"""The simulation and intraday Market data share one display timezone."""

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

import dashboard.app as dashboard
from data_pipeline import DataRequest
from research import Research
from research.simulation import Simulator
from test_dashboard_historic_simulation import _APP, _check, page


@pytest.fixture
def hourly(tmp_path, monkeypatch):
    base = Research(tmp_path / "data", tmp_path / "runs")
    # Both sessions begin at 09:30 New York time, one hour apart in UTC.
    stamps = [datetime(2025, month, 24, hour + i, 30, tzinfo=UTC)
              for month, hour in ((1, 14), (7, 13)) for i in range(3)]
    prices = [100. + i for i in range(len(stamps))]
    frame = pl.DataFrame({"timestamp": stamps, "symbol": "ABC", "volume": 100.,
                          **dict.fromkeys(("open", "high", "low", "close"), prices)})
    request = DataRequest("ABC", stamps[0], stamps[-1] + timedelta(hours=1), timeframe="1h")
    base.pipeline.ingest_frame(request, frame)
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: base)
    return Simulator(base)


def _open():
    return _check(AppTest.from_string(_APP, default_timeout=20).run())


def _start(day, clock, timezone=None):
    app = page(_open(), "Historic simulation")
    assert app.selectbox(key="simulation-timezone").value == "America/New_York"
    if timezone:
        _check(app.selectbox(key="simulation-timezone").set_value(timezone).run())
    _check(app.checkbox(key="simulation-all").check().run())
    app.date_input(key="simulation-start-date").set_value(day)
    app.text_input(key="simulation-start-time").set_value(clock)
    return _check(app.button(key="simulation-start").click().run())


def _assert_clock(app, label):
    assert any(label in item.value for item in app.sidebar.markdown)


def _bars(app):
    _check(app.checkbox(key="browse-show-original-bars").check().run())
    return next(table.value for table in app.dataframe if "display_time" in table.value)


@pytest.mark.parametrize("month, hour, zone", [(1, 16, "EST"), (7, 15, "EDT")])
def test_new_york_start_and_advance_show_only_completed_hourly_bars(hourly, month, hour, zone):
    day = date(2025, month, 24)
    app = _start(day, "11:00:00")
    assert hourly.active().start == datetime(2025, month, 24, hour, tzinfo=UTC)
    _assert_clock(app, f"{day} 11:00:00 {zone}")
    page(app, "Market data")
    assert app.selectbox(key="browse-timezone").value == "America/New_York"
    # At 11:00 the 10:30–11:30 candle is still in progress.
    labels = _bars(app)["display_time"].tolist()
    assert [label for label in labels if label.startswith(str(day))] == [f"{day}T09:30:00"]
    app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("minute")
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(30).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    _assert_clock(app, f"{day} 11:30:00 {zone}")
    assert _bars(app)["display_time"].tolist() == [*labels, f"{day}T10:30:00"]


def test_changing_market_timezone_updates_clock_without_advancing_or_restarting(hourly):
    app = page(_start(date(2025, 1, 24), "11:00:00"), "Market data")
    before = hourly.active()
    for zone, clock, bar_time in [
        ("UTC", "2025-01-24 16:00:00 UTC", "2025-01-24T14:30:00"),
        ("Asia/Shanghai", "2025-01-25 00:00:00", "2025-01-24T22:30:00"),
    ]:
        _check(app.selectbox(key="browse-timezone").set_value(zone).run())
        _assert_clock(app, clock)
        bars = _bars(app)
        assert bars["display_time"].tolist() == [bar_time]
        assert bars["timestamp_utc"].tolist() == ["2025-01-24T14:30:00+00:00"]
        page(app, "Historic simulation")
        _assert_clock(app, clock)
        app = _open()
        _assert_clock(app, clock)
        page(app, "Market data")
        assert app.selectbox(key="browse-timezone").value == zone
        assert hourly.active() == before


@pytest.mark.parametrize("zone, day, clock, label", [
    ("UTC", 24, "16:00:00", "2025-01-24T14:30:00"),
    ("Asia/Shanghai", 25, "00:00:00", "2025-01-24T22:30:00"),
])
def test_setup_timezone_controls_start_instant_and_market_display(hourly, zone, day, clock, label):
    app = _start(date(2025, 1, day), clock, timezone=zone)
    assert hourly.active().now == datetime(2025, 1, 24, 16, tzinfo=UTC)
    _assert_clock(app, f"2025-01-{day} {clock}")
    page(app, "Market data")
    assert app.selectbox(key="browse-timezone").value == zone
    assert _bars(app)["display_time"].tolist() == [label]


def test_missing_and_repeated_local_times_require_valid_start(hourly):
    app = page(_open(), "Historic simulation")
    assert app.text_input(key="simulation-start-time").value == "09:30:00"
    _check(app.checkbox(key="simulation-all").check().run())
    app.date_input(key="simulation-start-date").set_value(date(2025, 3, 9))
    app.text_input(key="simulation-start-time").set_value("02:30:01")
    app.button(key="simulation-start").click().run()
    assert any("does not exist" in e.value for e in app.error)
    assert hourly.active() is None
    app.date_input(key="simulation-start-date").set_value(date(2025, 11, 2))
    app.text_input(key="simulation-start-time").set_value("01:30:01")
    app.button(key="simulation-start").click().run()
    assert any("occurs twice" in e.value for e in app.error)
    assert hourly.active() is None
    occurrence = app.radio(key="simulation-start-occurrence")
    assert "EDT" in occurrence.options[0] and "EST" in occurrence.options[1]
    later = datetime(2025, 11, 2, 6, 30, 1, tzinfo=UTC)
    occurrence.set_value(later)
    _check(app.button(key="simulation-start").click().run())
    assert hourly.active().start == later
    _assert_clock(app, "2025-11-02 01:30:01 EST")


def test_preexisting_chart_zone_drives_setup_and_reopened_simulation(hourly):
    app = _open()
    _check(app.selectbox(key="browse-timezone").set_value("UTC").run())
    page(app, "Historic simulation")
    assert app.selectbox(key="simulation-timezone").value == "UTC"
    _check(app.checkbox(key="simulation-all").check().run())
    app.date_input(key="simulation-start-date").set_value(date(2025, 1, 24))
    app.text_input(key="simulation-start-time").set_value("11:00:00")
    _check(app.button(key="simulation-start").click().run())
    old = hourly.active()
    assert old.now == datetime(2025, 1, 24, 11, tzinfo=UTC)
    _check(app.selectbox(key="simulation-timezone").set_value("America/New_York").run())
    _assert_clock(app, "2025-01-24 06:00:00 EST")
    _assert_clock(_open(), "2025-01-24 06:00:00 EST")
    assert hourly.active() == old
