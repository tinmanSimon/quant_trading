"""Screen snapshots stay attached to their inputs and simulation clock."""

from datetime import UTC, date, datetime, time, timedelta

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from data_pipeline import DataRequest
from data_pipeline.processing import ScalePrices
from research.strategies import loader
from test_dashboard_historic_simulation import _APP, _check, page, start, workspace
from test_dashboard_simulation_page_refresh import _advance


@pytest.fixture
def definition(workspace):
    root = loader.project_root() / "private_strategies" / "screens"
    root.mkdir(parents=True)
    source = root / "simple.py"
    source.write_text("""
from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
daily = screens.create("daily", timeframe="1d")
daily.filter(Alpha("close_1d") > 102, id="price")
daily.show("close_1d")
longer = screens.create("longer", timeframe="1d")
longer.filter(Alpha("sma_1d_20") > 100)
""")
    return source


def _choose(app):
    page(app, "Screening")
    app.selectbox(key="screen-provider").set_value("yahoo")
    return _check(app.selectbox(key="screen-file").set_value("private_strategies/screens/simple.py").run())


def _run(app):
    _check(app.button(key="screen-run").click().run())
    return app.session_state["screen-result"][-1]


def _select_rows(app, prefix, *rows):
    # AppTest has no interactive dataframe API. Supply the original indices
    # in the same display order as a browser selection.
    key, = (k for k in app.session_state.filtered_state if k.startswith(f"{prefix}-rows-"))
    app.session_state[key] = {"selection": {"rows": list(rows), "columns": [], "cells": []}}
    return _check(app.run())


def test_latest_explicit_cutoff_and_changed_screen(definition):
    app = _choose(_check(AppTest.from_string(_APP, default_timeout=20).run()))
    assert _run(app).frame.select("ticker", "close_1d").rows() == [("ABC", 105.), ("XYZ", 305.)]
    repeated = _run(app)
    assert repeated.stats["new_bars"] == 0 and repeated.stats["reused_bars"] == 12
    assert any("12 bars reused" in text.value for text in app.caption)
    assert any("0 new · 12 reused" in text.value for text in app.caption)
    assert any("Data preparation" in text.value for text in app.caption)
    assert [tab.label for tab in app.tabs] == ["Matches · 2", "Nonmatches · 0", "Unknown · 0"]
    _check(app.checkbox(key="screen-custom-cutoff").check().run())
    app.date_input(key="screen-date").set_value(date(2024, 1, 4))
    _check(app.time_input(key="screen-time").set_value(time(21)).run())
    assert any("previous screen" in text.value for text in app.warning)
    result = _run(app)
    assert result.as_of == datetime(2024, 1, 4, 21, tzinfo=UTC)
    assert result.frame.select("ticker", "matched").rows() == [("ABC", False), ("XYZ", True)]
    assert [df.value["ticker"].tolist() for df in app.dataframe] == [["XYZ"], ["ABC"]]
    _select_rows(app, "screen-manual-nonmatches", 0)
    assert not app.button(key="screen-manual-nonmatches-market").disabled
    assert app.button(key="screen-manual-market").disabled
    definition.write_text(definition.read_text().replace("> 102", "> 500"))
    _check(app.button(key="screen-reload-files").click().run())
    assert any("previous screen" in text.value for text in app.warning)
    assert not _run(app).frame["matched"].any()
    assert app.button(key="screen-manual-market").disabled
    _check(app.checkbox(key="screen-all").uncheck().run())
    assert app.button(key="screen-run").disabled
    app.multiselect(key="screen-tickers").set_value(["XYZ"])
    _check(app.selectbox(key="screen-id").set_value("longer").run())
    assert _run(app).frame.select("ticker", "matched").rows() == [("XYZ", None)]
    assert app.tabs[-1].label == "Unknown · 1"
    assert app.button(key="screen-manual-market").disabled
    assert app.dataframe[0].value["reason"].iloc[0]


def test_send_filtered_matches_replaces_highlights_and_preserves_selection_on_clear(definition):
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    _check(app.radio(key="browse-layer").set_value("processed").run())
    _choose(app)
    _check(app.checkbox(key="screen-custom-cutoff").check().run())
    app.date_input(key="screen-date").set_value(date(2024, 1, 4))
    _check(app.time_input(key="screen-time").set_value(time(21)).run())
    _run(app)
    _check(app.checkbox(key="screen-custom-cutoff").uncheck().run())
    _run(app)
    assert app.button(key="screen-manual-market").disabled
    _select_rows(app, "screen-manual", 1, 0)
    _check(app.button(key="screen-manual-market").click().run())
    assert app.sidebar.radio(key="dashboard-page").value == "Market data"
    assert app.radio(key="browse-layer").value == "raw"
    assert app.selectbox(key="browse-provider").value == "yahoo"
    assert app.session_state["screen-market-tickers"] == ("XYZ", "ABC")
    assert app.selectbox(key="browse-symbol").options == ["XYZ", "ABC"]
    assert app.selectbox(key="browse-symbol").value == "XYZ"

    page(app, "Screening")
    _select_rows(app, "screen-manual", 0)
    _check(app.selectbox(key="screen-manual-change-daily").set_value("still_matched").run())
    assert app.button(key="screen-manual-market").disabled
    _select_rows(app, "screen-manual", 0)
    _check(app.button(key="screen-manual-market").click().run())
    assert app.session_state["screen-market-tickers"] == ("XYZ",)
    assert app.selectbox(key="browse-symbol").options == ["XYZ", "ABC"]
    assert app.selectbox(key="browse-symbol").value == "XYZ"
    _check(app.selectbox(key="browse-provider").set_value("other").run())
    assert app.selectbox(key="browse-symbol").options == ["ABC"]
    assert any("None of the tickers from screening" in item.value for item in app.caption)
    _check(app.selectbox(key="browse-provider").set_value("yahoo").run())
    assert app.selectbox(key="browse-symbol").options == ["XYZ", "ABC"]
    _check(app.selectbox(key="browse-symbol").set_value("XYZ").run())
    _check(app.button(key="browse-clear-highlights").click().run())
    assert app.selectbox(key="browse-symbol").value == "XYZ"
    assert app.selectbox(key="browse-symbol").options == ["ABC", "XYZ"]
    assert not any(b.key == "browse-clear-highlights" for b in app.button)


def test_market_handles_missing_screen_source_and_duplicate_tickers(workspace):
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    app.session_state["screen-market-request"] = ("MISSING", "XYZ", "XYZ"), "raw", "removed"
    _check(app.run())
    assert any("removed is unavailable" in item.value for item in app.warning)
    _check(app.selectbox(key="browse-provider").set_value("yahoo").run())
    assert app.selectbox(key="browse-symbol").options == ["XYZ", "ABC"]


def test_processed_screen_uses_per_interval_pipelines_and_invalidates_failed_refresh(workspace, definition):
    definition.write_text("""
from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
screen = screens.create("intraday", timeframe="15m")
screen.filter(Alpha("close_15m") > Alpha("close_1d"))
screen.show("close_15m", "close_1d")
""")
    stamp = datetime(2024, 1, 5, 14, 30, tzinfo=UTC)
    frame = pl.DataFrame({"timestamp": [stamp], "symbol": "ABC", "volume": 101.,
                          **dict.fromkeys(("open", "low", "close", "high"), 100.)})
    raw = workspace.pipeline.ingest_frame(
        DataRequest("ABC", stamp, stamp + timedelta(minutes=15), "15m", "yahoo"), frame).raw
    mismatch = workspace.pipeline.process(raw.dataset_id, processors=[ScalePrices(1.5)])
    chosen = workspace.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    app = _choose(_check(AppTest.from_string(_APP, default_timeout=20).run()))
    _check(app.radio(key="screen-layer").set_value("processed").run())
    assert app.radio(key="screen-research-mode").value == "strict"
    assert app.selectbox(key="screen-pipeline-yahoo-1d").value
    _check(app.selectbox(key="screen-pipeline-yahoo-15m").set_value(chosen.pipeline_id).run())
    frame = _run(app).frame
    assert frame.filter(pl.col("ticker") == "ABC").select("close_15m", "close_1d").row(0) == (200., 204.)
    assert frame.filter(pl.col("ticker") == "XYZ")["matched"].item() is None
    assert any("15m 2024-01-05 09:45:00 EST" in text.value and "1d 2024-01-04 16:00:00 EST" in text.value
               for text in app.caption)
    _check(app.radio(key="screen-research-mode").set_value("adjusted_price").run())
    assert any("previous screen" in text.value for text in app.warning)
    app.radio(key="screen-research-mode").set_value("strict")
    _check(app.selectbox(key="screen-pipeline-yahoo-15m").set_value(mismatch.pipeline_id).run())
    app.button(key="screen-run").click().run()
    assert any("incompatible" in text.value for text in app.error) and not app.exception
    assert "screen-result" not in app.session_state
    assert not app.dataframe


@pytest.mark.parametrize("layer, scale", [("raw", 1), ("processed", 2)])
def test_simulation_uses_only_visible_bars_and_requires_explicit_refresh(definition, layer, scale):
    app = _choose(_check(AppTest.from_string(_APP, default_timeout=20).run()))
    _run(app)
    start(app, layer=layer)
    _choose(app)
    assert "screen-result" not in app.session_state
    assert not app.date_input
    assert app.multiselect(key="screen-tickers").options == ["ABC"]
    first = _run(app)
    assert first.simulation_id
    assert first.frame["close_1d"].item() == 102 * scale
    _advance(app)
    assert any("clock has advanced" in text.value for text in app.warning)
    assert any("2024-01-05 09:29:53 EST" in text.value for text in app.caption)
    assert app.session_state["screen-result"][-1].as_of == first.as_of
    refreshed = _run(app)
    assert refreshed.stats["new_bars"] == 1 and refreshed.stats["reused_bars"] == 3
    assert refreshed.stats["full_feeds"] == 0
    assert any("1 price row loaded" in text.value and "1 bar prepared" in text.value for text in app.caption)
    assert any("Source verification" in text.value and "of data preparation" in text.value for text in app.caption)
    assert refreshed.stats["verified_files"] == refreshed.stats["reused_schemas"] == (2 if layer == "processed" else 1)
    assert refreshed.simulation_id == first.simulation_id
    assert refreshed.as_of > first.as_of
    assert refreshed.frame["close_1d"].item() == 103 * scale
    assert not any("clock has advanced" in text.value for text in app.warning)


def _settle(app):
    monitor = app.session_state["screen-monitor"]
    if monitor.job:
        monitor.job.thread.join(timeout=10)
        assert not monitor.job.thread.is_alive()
        _check(app.run())
    assert not monitor.job and not monitor.error
    return monitor.batch


def test_active_set_follows_committed_clock_and_explains_changes(definition):
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    _choose(app)
    _check(app.multiselect(key="screen-additional").set_value(["longer"]).run())
    _check(app.button(key="screen-activate").click().run())
    first = _settle(app)
    assert list(first.snapshots) == ["daily", "longer"]
    assert first.primary.frame["matched"].item() is False
    page(app, "Historic simulation")
    assert _settle(app) is first
    _advance(app)
    next_batch = _settle(app)
    assert next_batch.primary.stats["new_bars"] == 1
    assert next_batch.snapshots["daily"].changes.rows() == [("ABC", "entered")]
    summary = next(df.value for df in app.dataframe if "Entered" in df.value)
    assert summary["Entered"].tolist() == [1, 0]
    page(app, "Screening")
    _check(app.selectbox(key="screen-active-change-daily").set_value("entered").run())
    _check(app.selectbox(key="screen-active-explain-daily").set_value("ABC").run())
    details = next(df.value for df in app.dataframe if "Rule" in df.value)
    assert details["Status"].tolist() == ["passed", "failed"]
    assert _settle(app) is next_batch
    _check(app.button(key="screen-refresh").click().run())
    repeated = _settle(app)
    assert repeated.primary.stats["new_bars"] == 0
    assert repeated.snapshots["daily"].changes.rows() == [("ABC", "entered")]
    _check(app.selectbox(key="screen-active-inspect").set_value("longer").run())
    assert app.button(key="screen-active-market").disabled
    _check(app.selectbox(key="screen-active-inspect").set_value("daily").run())
    _select_rows(app, "screen-active", 0)
    _check(app.button(key="screen-active-market").click().run())
    assert app.selectbox(key="browse-symbol").options == ["ABC"]
    assert app.button(key="browse-clear-highlights")
    page(app, "Historic simulation")
    _check(app.button(key="simulation-end").click().run())
    assert "screen-monitor" not in app.session_state
    page(app, "Market data")
    assert not any(b.key == "browse-clear-highlights" for b in app.button)


def test_active_latest_tracks_new_symbols_and_pauses_on_edited_python(workspace, definition):
    app = _choose(_check(AppTest.from_string(_APP, default_timeout=20).run()))
    _check(app.button(key="screen-activate").click().run())
    first = _settle(app)
    assert first.primary.frame["ticker"].to_list() == ["ABC", "XYZ"]
    page(app, "Analysis")
    stamp = datetime(2024, 1, 9, tzinfo=UTC)
    frame = pl.DataFrame({"timestamp": [stamp], "symbol": "NEW", "volume": 101.,
                          **dict.fromkeys(("open", "low", "close", "high"), 100.)})
    workspace.pipeline.ingest_frame(DataRequest("NEW", stamp, stamp + timedelta(days=1), "1d", "yahoo"), frame)
    _check(app.run())
    updated = _settle(app)
    assert updated.primary.frame["ticker"].to_list() == ["ABC", "NEW", "XYZ"]
    page(app, "Screening")
    source = definition.read_text()
    marker = definition.with_suffix(".ran")
    definition.write_text(f"open({str(marker)!r}, 'w').close()\n" + source)
    app.run()
    monitor = app.session_state["screen-monitor"]
    assert monitor.error and monitor.batch is updated and not monitor.job
    assert not marker.exists() and any("Reload files" in w.value for w in app.error)
    definition.write_text(source.replace("> 102", "> 500"))
    _check(app.button(key="screen-reload-files").click().run())
    assert monitor.error and monitor.batch is updated
    _check(app.button(key="screen-activate").click().run())
    reviewed = _settle(app)
    assert not reviewed.primary.frame["matched"].any()
    assert reviewed.snapshots["daily"].previous is None
    _check(app.button(key="screen-deactivate").click().run())
    assert "screen-monitor" not in app.session_state
    assert app.button(key="screen-run")


def test_pending_job_coalesces_advances_and_discards_late_results(definition, monkeypatch):
    from threading import Event

    import dashboard.state.screening as state

    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    _choose(app)
    _check(app.button(key="screen-activate").click().run())
    baseline = _settle(app)
    monitor = app.session_state["screen-monitor"]
    run = state.evaluate
    release = Event()
    calls = []

    def delayed(research, *args, **kwargs):
        calls.append(research.simulation.now)
        assert release.wait(10)
        return run(research, *args, **kwargs)

    monkeypatch.setattr(state, "evaluate", delayed)
    try:
        _advance(app)
        pending = monitor.job
        _advance(app)
        _advance(app)
        assert monitor.job is pending and monitor.batch is baseline
    finally:
        release.set()
    pending.thread.join(timeout=10)
    assert pending.result and not pending.error
    _check(app.run())
    latest = _settle(app)
    assert calls == [pending.result.primary.as_of, latest.primary.as_of]
    assert latest.primary.as_of == baseline.primary.as_of + timedelta(days=3)
    assert latest.snapshots["daily"].previous is baseline.primary
    assert latest.snapshots["daily"].changes.rows() == [("ABC", "entered")]


def test_explicit_cutoff_manual_retry_and_active_set_changes(workspace, definition, monkeypatch):
    import dashboard.state.screening as state

    app = _choose(_check(AppTest.from_string(_APP, default_timeout=20).run()))
    _check(app.multiselect(key="screen-additional").set_value(["longer"]).run())
    _check(app.checkbox(key="screen-custom-cutoff").check().run())
    app.date_input(key="screen-date").set_value(date(2024, 1, 4))
    _check(app.time_input(key="screen-time").set_value(time(21)).run())
    _run(app)
    _check(app.button(key="screen-activate").click().run())
    pinned = _settle(app)
    assert pinned.primary.stats["new_bars"] == 0
    _check(app.selectbox(key="screen-active-inspect").set_value("longer").run())
    stamp = datetime(2024, 1, 10, tzinfo=UTC)
    frame = pl.DataFrame({"timestamp": [stamp], "symbol": "ABC", "volume": 101.,
                          **dict.fromkeys(("open", "low", "close", "high"), 100.)})
    workspace.pipeline.ingest_frame(DataRequest("ABC", stamp, stamp + timedelta(days=1), "1d", "yahoo"), frame)
    _check(app.run())
    assert _settle(app) is pinned
    monitor = app.session_state["screen-monitor"]

    def fail(*args, **kwargs):
        raise ValueError("Invalid checksum")

    with monkeypatch.context() as scoped:
        scoped.setattr(state, "evaluate", fail)
        _check(app.button(key="screen-refresh").click().run())
        if monitor.job:
            monitor.job.thread.join(timeout=10)
            _check(app.run())
        assert monitor.batch is pinned and "checksum" in monitor.error
        assert any("stale" in item.value for item in app.warning)
    _check(app.multiselect(key="screen-additional").set_value([]).run())
    _check(app.button(key="screen-activate").click().run())
    current = _settle(app)
    assert list(current.snapshots) == ["daily"]
    assert current.primary.as_of == pinned.primary.as_of
    assert current.primary.frame.equals(pinned.primary.frame)


def test_manual_new_clock_failure_keeps_stale_result_and_retries(definition, monkeypatch):
    from research import Research

    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app, layer="processed")
    _choose(app)
    first = _run(app)
    _advance(app)

    def fail(*args, **kwargs):
        raise ValueError("Invalid checksum")

    with monkeypatch.context() as scoped:
        scoped.setattr(Research, "screen_many", fail)
        app.button(key="screen-run").click().run()
        assert any("checksum" in error.value for error in app.error)
        assert any("stale" in warning.value for warning in app.warning)
        assert app.session_state["screen-result"].primary is first
    _check(app.button(key="screen-activate").click().run())
    current = _settle(app)
    assert current.snapshots["daily"].previous is first
    assert current.primary.stats["new_bars"] == 1
    assert current.primary.frame["close_1d"].item() == 206.
