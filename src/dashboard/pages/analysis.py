"""Run unchanged research analyses across many local tickers."""

from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import streamlit as st

from data_pipeline import DataQuery
from data_pipeline.exceptions import DataPipelineError
from dashboard.components.security_histories import (
    catalog_labels, master_labels, raw_universe, selected_master, ticker_label, ticker_text,
)
from dashboard.batch_analysis.state import BatchJob, analysis_memory, job_key
from dashboard.components.analysis_selection import select_analyses
from dashboard.components.source_controls import _date_fields, _provider_choice, _tickers
from dashboard.pages.processing import pipeline_label
from dashboard.state.simulation import refresh_if_changed
from research.errors import ResearchError
from research.analysis.batch import BatchRequest, BatchRunner, BatchStore
from research.analysis.batch.models import default_strict_validation
from research.analysis.scripting.discovery import load_registry
from research.simulation.clock import completed_end


def _source_selection(research, memory):
    simulation = getattr(research, "simulation", None)
    layer = memory.widget(st.radio, "Layer", options=[simulation.layer] if simulation else ["raw", "processed"],
                          horizontal=True, key="batch-layer")
    # Metadata changes invalidate the session cache; settings edits need no
    # catalog connection or store lock. Run preparation still pins fresh data.
    catalog = research.pipeline.store.catalog_path
    revision = tuple((path.stat().st_mtime_ns, path.stat().st_size) if path.exists() else None
                     for path in (catalog, catalog.with_suffix(".duckdb.wal")))
    cache_key = (str(catalog), layer, revision, (simulation.run_id, simulation.now) if simulation else None)
    cached = st.session_state.get("_batch_source_catalog")
    if cached is None or cached[0] != cache_key:
        cached = (cache_key, research.pipeline.choices() if simulation else
                  research.pipeline.list_datasets(DataQuery(layer=layer)))
        st.session_state["_batch_source_catalog"] = cached
    items = cached[1]
    if not items:
        st.info("No bars have closed yet. Advance time in the sidebar." if simulation else
                "No matching active local datasets. Fetch or process data before starting a new run.")
        return None
    provider = _provider_choice((item.request.provider for item in items), key="batch-provider", memory=memory)
    items = [item for item in items if item.request.provider == provider]
    timeframe = memory.widget(st.selectbox, "Timeframe", options=sorted({item.request.timeframe for item in items}),
                              key="batch-timeframe")
    items = [item for item in items if item.request.timeframe == timeframe]
    pipeline_id = None
    if layer == "processed":
        pipeline_id = memory.widget(st.selectbox, "Processing pipeline",
                                    options=sorted({item.pipeline_id for item in items}), key="batch-pipeline",
                                    format_func=lambda value: pipeline_label(research, value, items))
        items = [item for item in items if item.pipeline_id == pipeline_id]
    if not simulation and layer == "raw" and provider == "massive":
        items = raw_universe(memory, items, key="batch-permanent-ids")
    symbols = {item.request.symbol for item in items}
    try:
        master = selected_master(research, items) if not simulation and provider == "massive" else None
        labels = master_labels(master, symbols, dated=True) if master else catalog_labels(research, items)
    except (DataPipelineError, ResearchError) as error:
        st.error(ticker_text(error))
        return None

    def display(symbol):
        return ticker_label(symbol, labels)

    symbols = sorted(symbols, key=display)
    all_symbols = memory.widget(st.checkbox, "Select all available tickers", key="batch-all-tickers")
    selected = memory.widget(st.multiselect, "Tickers", options=symbols, key="batch-tickers",
                             format_func=display, disabled=all_symbols)
    pasted = "" if simulation else memory.widget(
        st.text_area, "Additional tickers", key="batch-extra-tickers",
        placeholder="AAPL, MSFT, NVDA", help="Separate symbols with commas, spaces, or newlines.")
    tickers = list(dict.fromkeys((symbols if all_symbols else selected) + _tickers(pasted, provider)))
    first = min(item.first_timestamp for item in items).date()
    last = None if simulation else (max(item.last_timestamp for item in items) + timedelta(days=1)).date()
    start, end = _date_fields("batch", first=first, last=last, memory=memory,
                              cutoff=simulation.now if simulation else None)
    if master and tickers and start < end:
        try:
            tickers = list(master.resolve(tickers, start=start.date(), end=(end - timedelta(microseconds=1)).date()))
        except DataPipelineError as error:
            st.error(ticker_text(str(error), labels))
            return None
    st.caption(f"{len(tickers):,} tickers selected. Missing local data is reported per ticker.")
    workers = memory.widget(st.number_input, "Concurrent tickers", min_value=1, max_value=8,
                            value=1, step=1, key="batch-workers",
                            help="Each worker loads one ticker. Start with one; more workers use more memory.")
    strict_validation = memory.widget(
        st.checkbox, "Strict data validation", key=f"batch-strict-validation-{provider}",
        value=default_strict_validation(provider),
        help="Check missing and off-grid bars against regular trading sessions, including the raw inputs "
             "behind processed data. Defaults on for Databento and off for Yahoo; either can be changed.",
    )
    st.caption("OHLCV values and stored-file checksums are checked in both modes. Strict validation also "
               "checks regular-session coverage and the raw inputs behind processed data.")
    left, right = st.columns(2)
    calendar = memory.widget(left.text_input, "Trading calendar", value="XNYS",
                             key=f"batch-validation-calendar-{provider}", disabled=not strict_validation,
                             help="Exchange calendar for strict validation. XNYS uses New York Stock Exchange "
                                  "regular sessions, including holidays and early closes.")
    session_timezone = memory.widget(right.text_input, "Session timezone", value="America/New_York",
                                     key=f"batch-session-timezone-{provider}",
                                     help="Timezone used for session boundaries and analysis bar completion.")
    if simulation and strict_validation:
        end = completed_end(end, [timeframe])
    if start >= end:
        st.error("The end must be later than the start.")
        return None
    return dict(tickers=tickers, layer=layer, provider=provider, timeframe=timeframe,
                pipeline_id=pipeline_id, start=start, end=end, workers=workers,
                strict_validation=strict_validation, calendar=calendar, session_timezone=session_timezone,
                as_of=simulation.now if simulation else None)


def _saved_results(store, memory, job, pipeline):
    from dashboard.batch_analysis.results import render_run_results

    refresh_if_changed()
    if job and not job.running and not job.notified:
        job.notified = True
        # End polling and re-enable Run after a background worker completes.
        st.rerun()
    if job and job.error:
        st.error(f"The batch worker stopped: {ticker_text(job.error)}. Completed ticker results remain available in this session.")
    if job and job.running:
        st.caption("The batch is running in the background. You can inspect completed results below.")
        if st.button("Stop after current tickers", key="batch-stop", disabled=job.cancel.is_set()):
            job.cancel.set()
        if job.cancel.is_set():
            st.info("Stopping: running tickers will finish; further tickers will not start.")
    if job and job.run_id is None and job.running:
        st.info("Preparing analysis: selecting local data and freezing run settings…")
        return
    if job and job.run_id is not None and not job.saved:
        st.subheader("Current analysis")
        st.caption("Temporary results. Save this analysis to keep it after this session or a new run.")
        if st.button("Save analysis", key="batch-save", disabled=job.running):
            try:
                store.copy_run(job.runner.store, job.run_id)
            except (OSError, ValueError) as error:
                st.error(f"Could not save this analysis: {error}")
            else:
                job.saved = True
                if job.temporary is not None:
                    job.temporary.cleanup()
                memory.values["selected_run"] = job.run_id
                memory.values["widgets"]["batch-saved-run"] = job.run_id
                st.session_state.pop("batch-saved-run", None)
                memory.save()
                st.rerun()
        render_run_results(job.runner.store, job.runner.store.load_manifest(job.run_id), memory,
                           active=job.running, pipeline=pipeline)
    # Do not render a second, potentially large historical run on every poll.
    if job and job.running:
        return
    st.subheader("Saved results")
    try:
        runs = store.list_runs()
    except (OSError, ValueError) as error:
        st.error(f"Could not read saved batch runs: {error}")
        return
    if not runs:
        st.info("No saved analysis runs yet.")
        return
    lookup = {run["run_id"]: run for run in runs}
    saved_id = memory.values.get("selected_run")
    if saved_id in lookup and "batch-saved-run" not in memory.values["widgets"]:
        memory.values["widgets"]["batch-saved-run"] = saved_id
    run_id = memory.widget(st.selectbox, "Saved analysis run", options=list(lookup), key="batch-saved-run",
                           format_func=lambda value: (
                               f"{lookup[value]['created_at']} · {lookup[value]['status']} · "
                               f"{lookup[value]['counts']['requested']} tickers · {value[:8]}"))
    memory.values["selected_run"] = run_id
    memory.save()
    if st.button("Delete analysis", key="batch-delete"):
        try:
            store.delete_run(run_id)
        except (OSError, ValueError) as error:
            st.error(f"Could not delete this analysis: {error}")
        else:
            if job and job.run_id == run_id:
                st.session_state.pop(job_key(memory), None)
            memory.values.pop("selected_run", None)
            memory.values["widgets"].pop("batch-saved-run", None)
            st.session_state.pop("batch-saved-run", None)
            memory.save()
            st.rerun()
    render_run_results(store, lookup[run_id], memory,
                       active=bool(job and job.running and job.run_id == run_id), pipeline=pipeline)


@st.fragment
def _new_analysis_run(research, memory):
    refresh_if_changed()
    job = st.session_state.get(job_key(memory))
    try:
        with st.expander("New analysis run", expanded=True):
            source = _source_selection(research, memory)
            if source is not None:
                reload = st.button("Reload analyses", key="batch-reload")
                registry = load_registry(reload=reload)
                st.subheader("Analyses")
                specs = select_analyses(registry, memory)
                running = job is not None and job.running
                if st.button("Run analysis", type="primary", key="batch-run",
                             disabled=running or not source["tickers"] or not specs):
                    temporary = None
                    try:
                        request = BatchRequest(**source)
                        temporary = TemporaryDirectory(prefix="quant-analysis-")
                        runner = BatchRunner(research.pipeline, registry, BatchStore(temporary.name))
                    except Exception as error:
                        if temporary is not None:
                            temporary.cleanup()
                        st.error(f"Could not prepare this analysis run: {error}")
                    else:
                        if job and job.temporary is not None:
                            job.temporary.cleanup()
                        job = BatchJob(runner, temporary=temporary, request=request, specs=specs)
                        st.session_state[job_key(memory)] = job
                        job.start()
                        memory.save()
                        st.rerun()
    finally:
        memory.save()


def _analysis_page(research):
    memory = analysis_memory(research)
    store = BatchStore(Path(research.runs_dir) / "analysis")
    st.title("Analysis")
    st.caption("Run research analyses across local tickers, compare their summaries, and reopen saved runs. "
               "This page displays text and tables.")
    _new_analysis_run(research, memory)
    job = st.session_state.get(job_key(memory))
    try:
        st.fragment(run_every=1 if job and job.running else None)(_saved_results)(store, memory, job, research.pipeline)
    finally:
        memory.save()
        if memory.warning:
            st.warning(memory.warning.replace("Market data", "Analysis"))
