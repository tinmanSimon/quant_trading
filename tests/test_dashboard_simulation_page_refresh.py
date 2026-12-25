"""Sidebar advances update research inputs without running a job on the user's behalf."""

from datetime import UTC, date, datetime

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.batch_analysis.state import BatchJob
from dashboard.pages import analysis
from dashboard_files import library
from research.analysis import BaseChartLogic, LogicRegistry, LogicResult
from research.simulation import Simulator
from test_dashboard_historic_simulation import _APP, _check, page, start, workspace


def _advance(app):
    current = app.sidebar.radio(key="dashboard-page").value
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert app.sidebar.radio(key="dashboard-page").value == current


@pytest.mark.parametrize("name, prefix", [("Analysis", "batch"), ("Screening", "screen"), ("Backtest", "backtest")])
def test_sidebar_advance_unlocks_first_closed_bar_on_current_page(workspace, name, prefix):
    Simulator(workspace).start(start=datetime(2024, 1, 2, 20, 59, 59, tzinfo=UTC),
                               layer="raw", provider="yahoo", tickers=["ABC"])
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    page(app, name)
    assert any("No bars have closed yet" in info.value for info in app.info)
    _check(app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("second").run())
    _advance(app)
    assert app.selectbox(key=f"{prefix}-provider").value == "yahoo"
    assert app.multiselect(key=f"{prefix}-tickers").options == ["ABC"]


def test_sidebar_advance_updates_batch_end_and_preserves_completed_analysis(workspace, monkeypatch):
    class CountBars(BaseChartLogic):
        name = "count_bars"
        label = "Bar count"

        def calculate(self, context, config, progress=None):
            return LogicResult(data={"analysis": {"text": [f"{context.completed_frame.height} closed bars"]}})

    registry = LogicRegistry()
    registry.register_class(CountBars)
    monkeypatch.setattr(analysis, "load_registry", lambda **kwargs: registry)
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    page(app, "Analysis")
    app.checkbox(key="batch-all-tickers").check().run()
    app.button(key="batch-analysis-add").click().run()

    def run_analysis():
        _check(app.button(key="batch-run").click().run())
        job, = [v for v in app.session_state.filtered_state.values() if isinstance(v, BatchJob)]
        job.thread.join(timeout=10)
        assert not job.running and not job.error
        _check(app.run())
        return job

    first = run_analysis()
    assert app.date_input(key="batch-end").value == date(2024, 1, 6)
    _advance(app)
    assert app.date_input(key="batch-end").value == date(2024, 1, 7)
    assert app.checkbox(key="batch-all-tickers").value
    assert any("Simulation snapshot · 2024-01-05 09:29:53 EST" in w.value for w in app.caption)
    assert any("3 closed bars" in w.value for w in app.markdown)
    second = run_analysis()
    assert first.run_id != second.run_id
    assert second.request.as_of == Simulator(workspace).active().now
    assert any("4 closed bars" in w.value for w in app.markdown)
    _check(app.date_input(key="batch-end").set_value(date(2024, 1, 5)).run())
    _advance(app)
    assert app.date_input(key="batch-end").value == date(2024, 1, 5)


def test_sidebar_advance_refreshes_backtest_inputs_and_keeps_saved_results_fixed(workspace):
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    page(app, "Backtest")
    library(app, "1d")
    app.date_input(key="backtest-start").set_value(date(2024, 1, 4))
    _check(app.button(key="backtest-submit").click().run())
    first = app.session_state["backtest-run"]
    assert first.manifest["sources"]["ABC"][0]["row_count"] == 3
    _advance(app)
    assert app.date_input(key="backtest-start").value == date(2024, 1, 4)
    assert app.date_input(key="backtest-end").value == date(2024, 1, 7)
    assert "backtest-run" not in app.session_state
    _check(app.button(key="backtest-submit").click().run())
    second = app.session_state["backtest-run"]
    assert second.manifest["sources"]["ABC"][0]["row_count"] == 4
    page(app, "Saved runs")
    _check(app.selectbox(key="open-saved-run").set_value(first.run_id).run())
    _advance(app)
    assert app.selectbox(key="open-saved-run").value == first.run_id
    assert set(app.selectbox(key="open-saved-run").options) == {first.run_id, second.run_id}
    assert any("Simulation snapshot · 2024-01-05 09:29:53 EST" in w.value for w in app.caption)
