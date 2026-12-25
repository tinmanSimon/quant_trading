"""Applied Market data calculations follow the simulation clock independently of drafts."""

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.market_data import analysis_controls
from research.analysis import BaseChartLogic, LogicRegistry, LogicResult


_PANEL = """
from datetime import UTC, datetime, timedelta
import polars as pl
import streamlit as st
from dashboard.market_data.analysis_controls import render_logic_controls
from dashboard.market_data.display_controls import render_logic_display_controls
from dashboard.state.workspace import market_memory
from research.analysis import LogicContext

symbol = st.selectbox("Ticker", ["ABC", "XYZ"], key="ticker")
seconds = st.number_input("Seconds", value=st.session_state["initial_seconds"], step=1, key="seconds")
run_id = st.text_input("Run", value="first", key="run")
memory = market_memory(f"simulation:{run_id}")
opened = datetime(2024, 1, 2, 14, 30, tzinfo=UTC)
now = opened + timedelta(seconds=seconds)
frame = pl.DataFrame({
    "timestamp": [opened + timedelta(minutes=n) for n in range(seconds // 60)],
    "close": [100. + n for n in range(seconds // 60)],
})
old_identity = (run_id, symbol, now)
legacy = st.session_state["legacy"]
context = LogicContext(frame, '1m', old_identity if legacy else (run_id, symbol), now, completed_at_source=True)
options = {} if legacy else dict(series_key=symbol, simulation_clock=now, legacy_identity=old_identity)
raw = render_logic_controls(context, memory, **options)
display = render_logic_display_controls(raw, memory)
st.session_state["overlays"] = display.overlays if display else []
st.session_state["applied"] = raw
memory.save()
"""


def _check(app):
    assert not app.exception and not app.error
    return app


@pytest.fixture
def logics(monkeypatch):
    calls = []

    class Levels(BaseChartLogic):
        name = "levels"
        label = "Levels"
        config_schema = {
            "type": "object", "additionalProperties": False,
            "properties": {"offset": {"type": "number", "default": 1.0, "title": "Offset"}},
        }

        def calculate(self, context, config, progress=None):
            calls.append((self.name, context.cutoff, config["offset"]))
            ys = (context.completed_frame["close"] + config["offset"]).to_list()
            return LogicResult(overlays=[{"type": "line", "id": "level", "x": list(range(len(ys))), "y": ys}])

    class ClockLevels(Levels):
        name = "clock_levels"
        label = "Clock levels"
        uses_cutoff = True

    registry = LogicRegistry()
    registry.register_class(Levels)
    registry.register_class(ClockLevels)
    monkeypatch.setattr(analysis_controls, "discover_logics", lambda: registry)
    return calls


def _open(seconds=60, *, legacy=False):
    app = AppTest.from_string(_PANEL, default_timeout=15)
    app.session_state["initial_seconds"] = seconds
    app.session_state["legacy"] = legacy
    return _check(app.run())


def _add(app, name):
    app.selectbox(key="chart-logic-add-choice").set_value((name, "1")).run()
    _check(app.button(key="chart-logic-add").click().run())


def test_refresh_uses_applied_specs_and_respects_display_and_pending_changes(logics):
    app, calls = _open(), logics
    _add(app, "levels")
    _add(app, "clock_levels")
    _check(app.number_input(key="seconds").set_value(61).run())
    assert not calls
    _check(app.button(key="chart-logic-apply").click().run())
    first, second = [spec.instance_id for spec in app.session_state["applied"].specs]
    draft = f"chart-logic-{first}-offset"
    visibility = f"chart-display-{second}-visible"
    app.number_input(key=draft).set_value(9.).run()
    app.checkbox(key=visibility).uncheck().run()
    _check(app.button(key=f"chart-logic-remove-{second}").click().run())
    _check(app.number_input(key="seconds").set_value(62).run())
    # No new bar, but the second calculation explicitly depends on the clock.
    assert [name for name, *_ in calls] == ["levels", "clock_levels", "clock_levels"]
    assert calls[-1][1].second == 2
    _check(app.number_input(key="seconds").set_value(120).run())
    assert [offset for _, _, offset in calls] == [1.] * 5
    assert app.number_input(key=draft).value == 9.
    assert not app.checkbox(key=visibility).value
    assert any("Unapplied changes" in label.value for label in app.caption)
    assert [overlay["y"] for overlay in app.session_state["overlays"]] == [[101., 102.]]
    assert len(app.session_state["applied"].specs) == 2
    _check(app.run())
    assert len(calls) == 5
    _check(app.button(key="chart-logic-apply").click().run())
    assert [overlay["y"] for overlay in app.session_state["overlays"]] == [[109., 110.]]
    assert len(app.session_state["applied"].specs) == 1


def test_refresh_after_reopen_is_scoped_to_applied_series_and_simulation(logics):
    app, calls = _open(), logics
    _add(app, "levels")
    _check(app.button(key="chart-logic-apply").click().run())
    _check(app.selectbox(key="ticker").set_value("XYZ").run())
    _check(app.number_input(key="seconds").set_value(120).run())
    assert app.session_state["applied"] is None and len(calls) == 1
    reopened = _open(180)
    assert [overlay["y"] for overlay in reopened.session_state["overlays"]] == [[101., 102., 103.]]
    assert len(calls) == 2
    same = _open(180)
    assert same.session_state["applied"] is not None and len(calls) == 2
    _check(same.text_input(key="run").set_value("replacement").run())
    _check(same.number_input(key="seconds").set_value(240).run())
    assert same.session_state["applied"] is None and len(calls) == 2


def test_pre_upgrade_snapshot_only_migrates_when_the_original_source_still_matches(logics):
    app = _open(legacy=True)
    _add(app, "levels")
    _check(app.button(key="chart-logic-apply").click().run())
    assert _open(180).session_state["applied"] is None and len(logics) == 1
    migrated = _open()
    assert migrated.session_state["applied"] is not None and len(logics) == 2
    _check(migrated.number_input(key="seconds").set_value(120).run())
    assert migrated.session_state["overlays"][0]["y"] == [101., 102.]
    assert _open(120).session_state["applied"] is not None and len(logics) == 3
