"""Recorded and replayed screening results in both dashboard workspaces."""

from datetime import UTC, date, datetime

from streamlit.testing.v1 import AppTest

from research.simulation import Simulator
from test_dashboard_historic_simulation import _APP, _check, page, start, workspace
from test_dashboard_screening import _choose, _run, _select_rows, _settle, definition
from test_dashboard_simulation_page_refresh import _advance


def _open():
    return _check(AppTest.from_string(_APP, default_timeout=25).run())


def _view(app, name):
    return _check(app.radio(key="screen-view").set_value(name).run())


def _open_study():
    app = _choose(_open())
    app.date_input(key="screen-study-from").set_value(date(2024, 1, 2))
    app.date_input(key="screen-study-to").set_value(date(2024, 1, 9))
    _check(app.button(key="screen-study-run").click().run())
    return _check(app.button(key="screen-study-open").click().run())


def test_range_inspect_compare_export_and_reopen_without_python(definition, workspace):
    app = _open_study()
    assert app.radio(key="screen-view").value == "History"
    assert any("Rule" in df.value for df in app.dataframe)
    assert len(app.get("download_button")) >= 3
    assert [m.value for m in app.metric[:4]] == ["6", "1", "0", "2"]
    _view(app, "Current")
    _check(app.checkbox(key="screen-record-history").check().run())
    result = _run(app)
    assert result.stats["history_written"] == 1
    assert len(workspace.list_screen_histories()) == 2
    _view(app, "History")
    study = next(h for h in workspace.list_screen_histories() if h["metadata"]["kind"] == "study")
    _check(app.selectbox(key="screen-history-selection").set_value(study["history_id"]).run())
    definition.write_text("raise Exception('history should not execute the files')")
    _check(app.run())
    for name in ("Performance", "Compare"):
        _view(app, name)
        if name == "Compare":
            assert len(app.multiselect(key="screen-history-compare").value) == 2
        _check(next(b for b in app.button if b.label == "Calculate returns").click().run())
        summary = next(df.value for df in app.dataframe if "Mean return (%)" in df.value)
        assert summary["complete"].sum() == 1
        assert len(app.get("download_button")) >= 2


def test_send_saved_matches_uses_inspected_close_without_rerunning_screen(definition):
    app = _open_study()
    definition.write_text("raise Exception('history should not execute the files')")
    close = next(box for box in app.selectbox if box.label == "Completed close")
    _check(close.set_value(datetime(2024, 1, 4, 21, tzinfo=UTC)).run())
    _select_rows(app, "screen-history", 1)
    _check(app.button(key="screen-history-market").click().run())
    assert app.selectbox(key="browse-symbol").options == ["XYZ", "ABC"]


def test_active_recording_follows_simulation_and_survives_exit(definition, workspace):
    app = _open()
    start(app)
    _choose(app)
    _check(app.checkbox(key="screen-record-history").check().run())
    _check(app.button(key="screen-activate").click().run())
    first = _settle(app)
    key = first.primary.stats["history_id"]
    page(app, "Historic simulation")
    _advance(app)
    latest = _settle(app)
    assert latest.primary.stats["history_written"] == 1
    assert latest.primary.stats["history_id"] == key
    sim = Simulator(workspace)
    run = sim.active()
    assert sim.research(run).load_screen_history(key).events["change"].to_list() == ["baseline", "entered"]
    _check(app.button(key="simulation-end").click().run())
    assert not workspace.list_screen_histories()
    assert any(p.label == "Screening history" for p in app.expander)
    assert sim.research(sim.result(run.run_id)).load_screen_history(key).info()["decisions"] == 2


def test_use_in_backtest_opens_the_reviewed_screen(definition):
    app = _choose(_open())
    _run(app)
    _check(next(b for b in app.button if b.label == "Use in Backtest").click().run())
    assert app.sidebar.radio(key="dashboard-page").value == "Backtest"
    assert app.checkbox(key="backtest-use-screen").value
    assert app.selectbox(key="backtest-screen-id").value == "daily"


def test_resume_recording_recovers_a_close_skipped_while_dashboard_was_closed(definition, workspace):
    app = _open()
    start(app)
    _choose(app)
    _check(app.checkbox(key="screen-record-history").check().run())
    _check(app.button(key="screen-activate").click().run())
    original = _settle(app)
    simulator = Simulator(workspace)
    run = simulator.advance(simulator.active(), 4, "day")

    restarted = page(_open(), "Screening")
    _check(restarted.button(key="screen-resume").click().run())
    resumed = _settle(restarted)
    assert resumed.settings.record_history
    assert restarted.checkbox(key="screen-record-history").value
    assert resumed.primary.stats["history_id"] == original.primary.stats["history_id"]
    assert resumed.primary.stats["new_bars"] == 2
    saved = simulator.research(run).load_screen_history(resumed.primary.stats["history_id"])
    assert saved.events["origin"].to_list() == ["observed", "replay", "observed"]
    assert saved.events["change"].to_list() == ["baseline", "entered", "still_matched"]
