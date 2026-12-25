"""Open and compare saved research runs."""

import polars as pl
import streamlit as st

from dashboard.components.run_archive import import_controls
from dashboard.pages.backtest import _show_result
from research import Research, ResearchError


def _runs_page(research: Research):
    st.title("Saved research runs")
    simulation = getattr(research, "simulation", None)
    restored = None if simulation else import_controls(research, st)
    if simulation:
        st.caption("Only backtests from this simulation are available. End the simulation to reopen outside results.")
    runs = research.list_runs()
    if not runs:
        st.info("No backtests in this simulation yet." if simulation else
                "No saved runs yet. Import a ZIP or complete a backtest to record one.")
        return
    st.dataframe(pl.DataFrame(runs), hide_index=True)
    ids = [item["run_id"] for item in runs]
    if restored is not None:
        st.session_state["open-saved-run"] = restored.run_id
    chosen = st.selectbox("Open saved run", ids, key="open-saved-run")
    _show_result(restored if restored is not None and restored.run_id == chosen else research.load_run(chosen))
    compare = st.multiselect("Compare saved runs", ids)
    if len(compare) > 1:
        try:
            st.dataframe(research.compare_runs(compare), hide_index=True)
        except (ResearchError, ValueError) as error:
            st.warning(str(error))


