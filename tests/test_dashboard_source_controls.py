"""Historical defaults must not prevent choosing recent analysis dates."""

from datetime import date

import pytest
from streamlit.testing.v1 import AppTest


@pytest.mark.parametrize("remember", [False, True])
def test_old_initial_start_allows_recent_dates_on_first_render_and_reopen(tmp_path, remember):
    script = f'''
from datetime import date
from pathlib import Path
import streamlit as st
from dashboard.components.source_controls import _date_fields
from dashboard.state.workspace import MarketMemory
memory = MarketMemory("source-dates", directory=Path({str(tmp_path)!r})) if {remember!r} else None
start, end = _date_fields("analysis", first=date(1961, 1, 1), last=date(2026, 10, 24), memory=memory)
st.session_state["selected_start"] = start.date()
if memory:
    memory.save()
'''
    app = AppTest.from_string(script).run()
    assert not app.exception
    picker = app.date_input(key="analysis-start")
    assert picker.value == date(1961, 1, 1)
    assert picker.max >= max(date.today(), date(2026, 10, 24))
    picker.set_value(date(2026, 10, 1)).run()
    assert not app.exception
    assert app.session_state["selected_start"] == date(2026, 10, 1)
    if remember:
        reopened = AppTest.from_string(script).run()
        assert not reopened.exception
        assert reopened.date_input(key="analysis-start").value == date(2026, 10, 1)
        assert reopened.date_input(key="analysis-start").max >= date.today()
