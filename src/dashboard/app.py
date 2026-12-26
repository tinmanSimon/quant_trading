"""Dashboard startup and routing. Run: streamlit run src/dashboard/app.py."""

from pathlib import Path

import streamlit as st

from dashboard.charts import bar_table
from dashboard.charts.component import render_series_chart
from dashboard.pages import market_data, backtest
from dashboard.pages.fetch import _fetch_page
from dashboard.pages.runs import _runs_page
from dashboard.pages.processing import processing_page
from dashboard.pages.deletion import deletion_page
from dashboard.pages.analysis import _analysis_page
from dashboard.pages.screening import monitor_screens, screening_page
from dashboard.pages.historic_simulation import simulation_page, simulation_sidebar
from dashboard.state.market_time import bind_market_time
from dashboard.state.simulation import bind_simulation
from dashboard.state.workspace import market_memory
from research import Research
from research.simulation import Simulator

# Keep existing entry points and caller-supplied render/export hooks compatible.
_chart_csv = market_data._chart_csv


def _data_page(research):
    return market_data._data_page(
        research, render_chart=render_series_chart, csv_export=_chart_csv, table_factory=bar_table)


def _quality(*args, **kwargs):
    return market_data._quality(*args, **kwargs, ui=st)


def _show_result(run):
    return backtest._show_result(run, ui=st)


_backtest_page = backtest._backtest_page


def main():
    st.set_page_config(page_title="Quant research", page_icon="📈", layout="wide")
    with st.sidebar:
        st.title("Quant research")
        directories = market_memory("dashboard-directories")
        # Empty text inputs resolve to cwd, so two cleared fields accidentally
        # select the same store. Restore defaults before rendering/persisting.
        for key, default in (("data-directory", "data"), ("runs-directory", "runs")):
            value = directories.values["widgets"].get(key)
            if not isinstance(value, str) or not value.strip():
                directories.values["widgets"][key] = default
        # MarketMemory captures edits before the rerun. Check the saved pair
        # first so an active simulation also locks both inputs on a fresh tab.
        saved = directories.values["widgets"]
        data_dir = saved.get("data-directory", "data")
        runs_dir = saved.get("runs-directory", "runs")
        data_path, runs_path = (Path(value).expanduser().resolve() for value in (data_dir, runs_dir))
        overlap = data_path == runs_path or data_path in runs_path.parents or runs_path in data_path.parents
        simulator = active = None
        failure = None
        if not overlap:
            try:
                research = Research(data_dir=data_dir, runs_dir=runs_dir)
                bind_market_time(research.pipeline.store.data_dir)
                simulator = Simulator(research)
                active = simulator.active()
            except Exception as error:
                failure = error
        # Keep the clock and its controls in reach while the folders are locked.
        folders = st.expander("Workspace folders") if active else st
        directories.widget(folders.text_input, "Data directory", value="data", key="data-directory", disabled=bool(active))
        directories.widget(folders.text_input, "Research runs directory", value="runs", key="runs-directory", disabled=bool(active))
        directories.save()
        if directories.warning:
            st.warning(directories.warning)
        folders.caption(f"Data: {data_path}")
        folders.caption(f"Results: {runs_path}")
        pages = ["Market data", "Analysis", "Screening", "Fetch", "Process data", "Backtest", "Historic simulation",
                 "Saved runs", "Delete data"]
        if active:
            pages = ["Historic simulation", "Market data", "Analysis", "Screening", "Backtest", "Saved runs"]
            if st.session_state.get("dashboard-page") not in pages:
                st.session_state["dashboard-page"] = "Historic simulation"
        page = st.radio("Navigate", pages, key="dashboard-page")
        simulation_sidebar(simulator, active)
        st.caption("Local data · reproducible research")
    # A store or simulation switch must never reuse outside results.
    identity = (str(data_path), str(runs_path), active.run_id if active else None)
    if st.session_state.get("store-identity") != identity:
        for key in ("fetch-report", "backtest-run", "backtest-catalog-cache", "backtest-source-identity",
                    "backtest-file-catalog", "backtest-source-fingerprints", "backtest-batch-catalogs",
                    "market-chart-cache", "market-chart-viewport", "market-ticker-catalog", "market-series-menu",
                    "_batch_source_catalog", "open-saved-run",
                    "screen-file-catalog", "screen-result", "screen-cache", "screen-monitor", "screen-stale",
                    "screen-forget-warning", "screen-backtest-request", "backtest-screen-catalog",
                    "screen-market-request", "screen-market-tickers",
                    "screen-view", "screen-history-selection", "screen-history-compare"):
            st.session_state.pop(key, None)
        st.session_state["store-identity"] = identity
    if overlap:
        st.error("Choose separate Data directory and Research runs directory folders in the sidebar. "
                 "Neither folder can be inside the other.")
        st.code(f"Data: {data_path}\nResults: {runs_path}")
        return
    if failure:
        st.error(f"Could not open this workspace. {type(failure).__name__}: {failure}")
        return
    bind_simulation(simulator, active)
    try:
        if active and (page != "Historic simulation" or "screen-monitor" in st.session_state):
            research = simulator.research(active)
        monitor_screens(research, simulator)
        if page == "Historic simulation":
            simulation_page(simulator, active)
            return
        {"Market data": _data_page, "Analysis": _analysis_page, "Screening": screening_page,
         "Fetch": _fetch_page, "Process data": processing_page,
         "Backtest": _backtest_page,
         "Saved runs": _runs_page, "Delete data": deletion_page}[page](research)
    except Exception as error:
        # Domain errors are displayed while preserving the local store; full
        # traceback remains available for diagnosing a failed operation.
        st.error(f"{type(error).__name__}: {error}")
        with st.expander("Error details"):
            st.exception(error)


if __name__ == "__main__":
    main()
