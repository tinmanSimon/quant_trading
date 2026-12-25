"""A new tab has no executable monitor and must explicitly resume verified results."""

from datetime import UTC, date, datetime, time, timedelta
from threading import Event

import polars as pl
from streamlit.testing.v1 import AppTest

import dashboard.state.screening as state
from dashboard.state.screen_resume import saved_screens
from data_pipeline import DataRequest
from test_dashboard_historic_simulation import _APP, _check, page, start, workspace
from test_dashboard_screening import _choose, _run, _settle, definition
from test_dashboard_simulation_page_refresh import _advance


def _open():
    return _check(AppTest.from_string(_APP, default_timeout=20).run())


def _activate(app):
    _check(app.button(key="screen-activate").click().run())
    result = _settle(app)
    assert not app.session_state["screen-monitor"].storage_warning
    return result


def _resume(app):
    assert "screen-monitor" not in app.session_state and not app.dataframe
    _check(app.button(key="screen-resume").click().run())
    return _settle(app)


def test_pinned_resume_restores_accepted_selection_and_cache_controls(workspace, definition):
    app = _choose(_open())
    _check(app.checkbox(key="screen-all").uncheck().run())
    _check(app.multiselect(key="screen-tickers").set_value(["ABC"]).run())
    _check(app.multiselect(key="screen-additional").set_value(["longer"]).run())
    _check(app.checkbox(key="screen-custom-cutoff").check().run())
    app.date_input(key="screen-date").set_value(date(2024, 1, 4))
    _check(app.time_input(key="screen-time").set_value(time(21)).run())
    baseline = _activate(app)
    # A draft in the editor is separate from the last successful active set.
    _check(app.checkbox(key="screen-all").check().run())
    _check(app.checkbox(key="screen-custom-cutoff").uncheck().run())
    _check(app.multiselect(key="screen-additional").set_value([]).run())
    app = page(_open(), "Screening")
    restored = _resume(app)
    assert restored.settings.ids == ("daily", "longer")
    assert app.multiselect(key="screen-tickers").value == ["ABC"]
    assert app.checkbox(key="screen-custom-cutoff").value
    assert restored.primary.as_of == datetime(2024, 1, 4, 21, tzinfo=UTC)
    assert restored.primary.frame.equals(baseline.primary.frame)
    assert restored.primary.stats["restored_feeds"] == 1
    assert restored.primary.stats["new_bars"] == 0
    assert any("Disk cache" in item.value for item in app.caption)
    _check(app.button(key="screen-cache-clear").click().run())
    assert saved_screens(workspace)
    _check(app.button(key="screen-refresh").click().run())
    assert _settle(app).primary.stats["new_bars"] == 3
    _check(app.button(key="screen-cache-rebuild").click().run())
    assert _settle(app).primary.stats["new_bars"] == 3
    _check(app.button(key="screen-deactivate").click().run())
    assert saved_screens(workspace) is None


def test_simulation_restart_restores_explanations_and_hides_unverified_history(definition, monkeypatch):
    app = _open()
    start(app)
    first = _activate(_choose(app))
    _advance(app)
    second = _settle(app)
    app = page(_open(), "Screening")
    gate = Event()
    evaluate = state.evaluate

    def delayed(*args, **kwargs):
        assert gate.wait(10)
        return evaluate(*args, **kwargs)

    monkeypatch.setattr(state, "evaluate", delayed)
    try:
        _check(app.button(key="screen-resume").click().run())
        monitor = app.session_state["screen-monitor"]
        assert monitor.job and monitor.batch is None and not app.dataframe
    finally:
        gate.set()
    resumed = _settle(app)
    snapshot = resumed.snapshots["daily"]
    assert resumed.primary.simulation_id == first.primary.simulation_id
    assert snapshot.changes.rows() == [("ABC", "entered")]
    assert snapshot.current.explain("ABC") == second.primary.explain("ABC")
    assert snapshot.previous.explain("ABC") == first.primary.explain("ABC")
    assert snapshot.current.stats["verified_files"] == 1
    assert snapshot.current.stats["restored_feeds"] == 1
    _check(app.selectbox(key="screen-active-explain-daily").set_value("ABC").run())
    details = next(df.value for df in app.dataframe if "Rule" in df.value)
    assert details["Status"].tolist() == ["passed", "failed"]
    page(app, "Historic simulation")
    _check(app.button(key="simulation-end").click().run())
    page(app, "Screening")
    assert "screen-resume" not in {button.key for button in app.button}
    start(app)
    page(app, "Screening")
    assert "screen-resume" not in {button.key for button in app.button}


def test_previously_reviewed_source_cannot_run_silently_after_restart(definition):
    _activate(_choose(_open()))
    marker = definition.with_suffix(".ran")
    definition.write_text(f"open({str(marker)!r}, 'w').close()\n" + definition.read_text())
    app = page(_open(), "Screening")
    assert app.button(key="screen-resume").disabled
    assert not marker.exists() and any("changed" in item.value for item in app.warning)
    _check(app.button(key="screen-forget").click().run())
    assert not marker.exists()
    _check(app.button(key="screen-reload-files").click().run())
    assert marker.exists()


def test_failed_update_does_not_replace_success_and_all_tickers_are_rediscovered(workspace, definition, monkeypatch):
    app = _choose(_open())
    _activate(app)
    first = saved_screens(workspace)

    def fail(*args, **kwargs):
        raise ValueError("Invalid checksum")

    with monkeypatch.context() as scoped:
        scoped.setattr(state, "evaluate", fail)
        _check(app.multiselect(key="screen-additional").set_value(["longer"]).run())
        _check(app.button(key="screen-activate").click().run())
        monitor = app.session_state["screen-monitor"]
        if monitor.job:
            monitor.job.thread.join(timeout=10)
            _check(app.run())
        assert monitor.error and saved_screens(workspace) == first
    stamp = datetime(2024, 1, 9, tzinfo=UTC)
    frame = pl.DataFrame({"timestamp": [stamp], "symbol": "NEW", "volume": 101.,
                          **dict.fromkeys(("open", "low", "close", "high"), 100.)})
    workspace.pipeline.ingest_frame(DataRequest("NEW", stamp, stamp + timedelta(days=1), "1d", "yahoo"), frame)
    restored = _resume(page(_open(), "Screening"))
    assert restored.settings.ids == ("daily",)
    assert restored.primary.frame["ticker"].to_list() == ["ABC", "NEW", "XYZ"]


def test_manual_cache_controls_do_not_activate_or_save_screens(workspace, definition):
    app = _choose(_open())
    baseline = _run(app)
    _check(app.button(key="screen-cache-clear").click().run())
    assert not workspace.screen_cache_info()["entries"]
    _check(app.button(key="screen-cache-rebuild").click().run())
    rebuilt = app.session_state["screen-result"].primary
    assert rebuilt.stats["new_bars"] == 12
    assert rebuilt.frame.equals(baseline.frame)
    assert _run(app).stats["new_bars"] == 0
    assert saved_screens(workspace) is None and "screen-monitor" not in app.session_state


def test_saved_python_waits_for_explicit_resume_with_evicted_history(workspace, definition):
    from research.screening.storage import ScreenStore

    marker = definition.with_suffix(".ran")
    definition.write_text(f"with open({str(marker)!r}, 'a') as log: log.write('loaded')\n" + definition.read_text())
    first = _activate(_choose(_open()))
    assert ScreenStore(workspace).remove("dashboard/history-v1")
    before = marker.read_text()
    app = page(_open(), "Screening")
    assert marker.read_text() == before
    resumed = _resume(app)
    assert marker.read_text() != before
    assert resumed.primary.frame.equals(first.primary.frame)
    assert resumed.snapshots["daily"].previous is None


def test_resume_catches_up_to_current_simulation_clock(workspace, definition):
    from research.simulation import Simulator

    app = _open()
    start(app)
    first = _activate(_choose(app))
    simulator = Simulator(workspace)
    current = simulator.advance(simulator.active(), 1, "day")
    resumed = _resume(page(_open(), "Screening"))
    assert resumed.primary.as_of == current.now
    assert resumed.primary.stats["new_bars"] == 1
    assert resumed.primary.stats["restored_feeds"] == 1
    assert resumed.snapshots["daily"].changes.rows() == [("ABC", "entered")]
    assert resumed.snapshots["daily"].previous.frame.equals(first.primary.frame)
