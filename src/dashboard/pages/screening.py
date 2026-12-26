"""Screen a local universe at an explicit cutoff or the active simulation clock."""

from datetime import UTC, date, datetime
from functools import partial
from time import monotonic

import streamlit as st

from data_pipeline.exceptions import DataPipelineError
from data_pipeline.storage.recipes import recipe_session
from dashboard.backtest_tables import _stamp, local_datasets
from dashboard.components.research_mode import RESEARCH_MODE_LABELS, research_mode_control
from dashboard.components.screen_cache import activate, cache_controls, resume_controls
from dashboard.components.screen_history import backtest_button, history_page, selectable_report, study_controls
from dashboard.components.screen_tickers import named_frame, screen_tickers
from dashboard.components.security_histories import (
    history_key, master_labels, raw_universe, selected_master, ticker_label, ticker_text,
)
from dashboard.components.simulation_results import count_label
from dashboard.components.source_controls import _provider_choice
from dashboard.components.strategy_controls import _pick
from dashboard.pages.processing import pipeline_label
from dashboard.state.market_time import local_stamp
from dashboard.state.screen_resume import forget_active, save_active
from dashboard.state.screening import ScreenMonitor, ScreenSettings, evaluate
from dashboard.state.simulation import refresh_if_changed
from dashboard.state.workspace import market_memory
from research import discover_screens, load_screens
from research.files import sources_changed


def _definition(memory, saved):
    st.caption("Selecting a file executes local Python. Use trusted definitions in "
               "`private_strategies/alphas/` and `private_strategies/screens/`.")
    alphas, screens = discover_screens()
    left, right, action = st.columns([3, 3, 1], vertical_alignment="bottom")
    alpha = _pick(memory, left, "Alpha file", alphas, "screen-alpha-file", preferred="examples/alphas.py")
    source = _pick(memory, right, "Screen file", screens, "screen-file", preferred="examples/screens.py")
    reload_files = action.button("Reload files", key="screen-reload-files", width="stretch")
    if alpha not in alphas or source not in screens:
        raise ValueError("Restore the missing file or select a different one.")
    cached = st.session_state.get("screen-file-catalog")
    if reload_files or not cached or cached[:2] != (alpha, source):
        expected = memory.values.get("screen_fingerprints", {})
        if saved and (alpha, source) == (saved.alpha_file, saved.screen_file):
            expected = saved.fingerprints
        reviewed = alpha in expected and source in expected
        if not reload_files and reviewed and sources_changed(expected):
            st.warning("The remembered Python files changed. Review them and click Reload files to continue.")
            return None
        # Workspaces from before source pinning cannot establish whether a
        # saved private script has changed since its last execution.
        if (not cached and not reload_files and not reviewed
                and any(path.startswith("private_strategies/") for path in (alpha, source))):
            st.warning("Review the saved Python files and click Reload files to continue.")
            return None
        if (not cached and not reload_files and saved and "screen-monitor" not in st.session_state
                and (alpha, source) == (saved.alpha_file, saved.screen_file)):
            st.caption("Use Resume screens to restore the saved selection or Reload files to start manually.")
            return None
        catalog = load_screens(alpha, source, expected_fingerprints=expected if reviewed and not reload_files else None)
        st.session_state["screen-file-catalog"] = alpha, source, catalog
    else:
        catalog = cached[2]
        if sources_changed(catalog.fingerprints):
            raise ValueError("The files changed. Review the Python sources and click Reload files to continue.")
    memory.values["screen_fingerprints"] = catalog.fingerprints
    if memory.values.get("screen_source") != source:
        memory.values["widgets"].pop("screen-id", None)
        memory.values["widgets"].pop("screen-additional", None)
        memory.values["screen_source"] = source
    identifier = _pick(memory, st, "Screen", catalog.screens, "screen-id", names=catalog.screens)
    if identifier not in catalog.screens:
        raise ValueError("Choose an available screen or restore its definition.")
    available = [key for key in catalog.screens if key != identifier]
    additional = memory.widget(st.multiselect, "Additional screens", options=available, key="screen-additional",
                               format_func=lambda key: f"{catalog.screens[key]} · {key}",
                               disabled=not available, placeholder="Use the same tickers and data source")
    plans = [catalog.resolve(key) for key in (identifier, *additional)]
    for plan in plans:
        history = " · ".join(f"{tf} × {count}" for tf, count in plan.lookbacks.items())
        st.caption(f"{plan.name} · {plan.execution_timeframe}  |  Required bars · {history}")
    return plans


def _selection(research, memory, simulation, saved):
    left, right = st.columns(2)
    layer = memory.widget(left.radio, "Layer", options=[simulation.layer] if simulation else ["raw", "processed"],
                          horizontal=True, key="screen-layer")
    items = research.pipeline.choices() if simulation else local_datasets(research, layer, st.session_state)
    if not items:
        st.info("No bars have closed yet. Advance time in the sidebar." if simulation else
                f"No active {layer} datasets. Choose another layer or prepare local data.")
        return None
    with right:
        provider = _provider_choice((i.request.provider for i in items), key="screen-provider", memory=memory)
    plans = _definition(memory, saved)
    if not plans:
        return None
    if provider == "massive" and not simulation and layer == "raw":
        items = raw_universe(memory, [i for i in items if i.request.provider == provider], key="screen-permanent-ids")
    pipeline_ids, symbols, revisions, selected_items = {}, set(), [], []
    for tf in dict.fromkeys(tf for plan in plans for tf in plan.lookbacks):
        feed = [i for i in items if i.request.provider == provider and i.request.timeframe == tf]
        if not feed:
            st.info(f"This screen needs {tf} bars. No {tf} data is available for this source at present.")
            return None
        if layer == "processed":
            labels = {p: pipeline_label(research, p, feed) for p in sorted({i.pipeline_id for i in feed})}
            pipeline_ids[tf] = memory.widget(
                st.selectbox, f"Processing pipeline · {tf}", options=list(labels),
                key=f"screen-pipeline-{provider}-{tf}", format_func=labels.get,
            )
            feed = [i for i in feed if i.pipeline_id == pipeline_ids[tf]]
        symbols.update(i.request.symbol for i in feed)
        revisions.extend(i.dataset_id for i in feed)
        selected_items.extend(feed)

    mode = "strict"
    if layer == "processed":
        mode = research_mode_control(memory, key="screen-research-mode", simulation=bool(simulation))
    picker, bulk = st.columns([3, 1], vertical_alignment="bottom")
    all_symbols = memory.widget(bulk.checkbox, "All tickers", value=True, key="screen-all")
    try:
        master = selected_master(research, selected_items) if provider == "massive" and not simulation else None
    except DataPipelineError as error:
        st.error(str(error))
        return None
    master_id = history_key(selected_items[0]) if master else None
    names = master_labels(master, symbols) if master else {}
    if simulation and provider == "massive":
        names = screen_tickers(research, dict(provider=provider, tickers=symbols)).labels(symbols, simulation.now)
    display = partial(ticker_label, labels=names)
    available = sorted(symbols, key=display)
    selected = memory.widget(picker.multiselect, "Tickers", options=available, key="screen-tickers",
                             format_func=display, disabled=all_symbols, placeholder="Search by symbol")
    tickers = available if all_symbols else selected
    st.caption(f"{len(tickers):,} of {count_label(len(available), 'ticker')} selected.")
    as_of = None
    if simulation:
        as_of = simulation.now
        st.caption(f"Simulation clock · {local_stamp(as_of)}. Active screens follow the clock automatically.")
    elif memory.widget(st.checkbox, "Set a cutoff", key="screen-custom-cutoff",
                       help="By default, use the latest completed bar available in local data."):
        now = datetime.now(UTC)
        day, clock = st.columns(2)
        chosen = memory.widget(day.date_input, "Cutoff date (UTC)", value=now.date(), min_value=date(1900, 1, 1),
                               max_value=now.date(), key="screen-date")
        at = memory.widget(clock.time_input, "Cutoff time (UTC)", value=now.time().replace(second=0, microsecond=0),
                           step=60, key="screen-time")
        if chosen is None or at is None:
            st.info("Choose both a date and time.")
            return None
        as_of = datetime.combine(chosen, at, UTC)
        if as_of > now:
            st.warning("The cutoff must be in the past.")
            return None
    args = dict(tickers=tuple(tickers), provider=provider, layer=layer, research_mode=mode,
                pipeline_ids=pipeline_ids or None, as_of=as_of)
    record = memory.widget(st.checkbox, "Record screening history", value=False, key="screen-record-history",
                           help="Save each decision, including intervening closes when you advance time. "
                                "History stays available after clearing the cache.")
    first = plans[0]
    return ScreenSettings(first.alpha_file, first.screen_file, tuple(p.id for p in plans), first.fingerprints,
                          tuple(revisions), args, all_symbols, record, security_master=master_id)


def _run(research, settings, previous, pending):
    bar = st.progress(0, text="Preparing market data…")
    last = 0.0

    def update(event):
        nonlocal last
        now = monotonic()
        if event.total and now - last >= 0.2:
            last = now
            bar.progress(event.completed / event.total,
                         text=f"Screening {event.completed:,} of {event.total:,} {event.unit}…")

    try:
        # Streamlit reconstructs Research on every rerun. Keep the checkpoint
        # private to this tab and discard it on workspace or simulation changes.
        return evaluate(research, settings, previous, st.session_state.setdefault("screen-cache", {}),
                        progress=update, pending=pending)
    finally:
        bar.empty()


def _performance(stats):
    if "history_id" in stats:
        st.caption(f"History {stats['history_id'][:8]} · {stats['history_written']:,} new decisions recorded · "
                   f"{stats['history_write_seconds']:.3f} s saving history")
    st.caption(f"{stats['new_bars']:,} new bars · {stats['reused_bars']:,} bars reused · "
               f"{stats['reused_rules']:,} filters reused")
    if stats["fallbacks"]:
        st.caption("Full history required for " + ", ".join(stats["fallbacks"]))
    if "new_alpha_outputs" in stats:
        with st.expander("Screening performance"):
            if "cache_status" in stats:
                st.caption(f"Disk cache · {stats['cache_status']} · {stats['restored_feeds']:,} feeds and "
                           f"{stats['restored_alphas']:,} alphas restored · "
                           f"{stats['cache_load_seconds']:.3f} s loading · {stats['cache_write_seconds']:.3f} s "
                           f"writing {stats['cache_bytes_written']:,} bytes")
                for reason in stats["cache_reasons"]:
                    st.caption(reason)
            if "verified_files" in stats:
                st.caption(f"Source verification · {count_label(stats['verified_files'], 'file')} verified · "
                           f"{count_label(stats['reused_schemas'], 'schema check')} reused · "
                           f"{stats['verification_seconds']:.3f} s of data preparation")
            if "loaded_bars" in stats:
                st.caption(f"Market data · {count_label(stats['loaded_bars'], 'price row')} loaded · "
                           f"{count_label(stats['prepared_bars'], 'bar')} prepared · "
                           f"{count_label(stats['parent_rows'], 'new source timestamp')} · "
                           f"{count_label(stats['full_feeds'], 'feed')} sent through full validation")
            st.caption(f"Alpha outputs · {stats['new_alpha_outputs']:,} new · "
                       f"{stats['reused_alpha_outputs']:,} reused · "
                       f"{stats['replayed_alpha_outputs']:,} recalculated from history")
            if stats.get("backfilled_alpha_outputs"):
                st.caption(f"New calculations or longer lookbacks required "
                           f"{stats['backfilled_alpha_outputs']:,} historical outputs.")
            st.caption(f"Custom windows · {stats['batched_windows']:,} batched · "
                       f"{stats['scalar_windows']:,} individual")
            st.caption(f"Data preparation {stats['data_seconds']:.3f} s · "
                       f"Alphas {stats['alpha_seconds']:.3f} s · "
                       f"Filters and results {stats['filter_seconds']:.3f} s")


def _stamp_label(stamp):
    return local_stamp(stamp) if stamp else "unavailable"


def _summary(batch):
    rows = []
    for key, snapshot in batch.snapshots.items():
        result = snapshot.current
        change = snapshot.changes["change"]
        rows.append({"Screen": batch.names[key], "Closed": _stamp_label(result.closed_at),
                     "Matched": result.frame["matched"].sum(), "Entered": (change == "entered").sum(),
                     "Exited": (change == "exited").sum(), "Still matched": (change == "still_matched").sum(),
                     "Unavailable": (change == "unavailable").sum()})
    st.dataframe(rows, hide_index=True, width="stretch")


def _details(snapshot, ticker):
    rows = []
    for when, result in (("Current", snapshot.current), ("Previous", snapshot.previous)):
        if not result:
            continue
        for rule in result.explain(ticker):
            values = []
            for alias, history in rule["inputs"].items():
                source = rule["sources"][alias]
                numbers = " → ".join(str(number) for number in history)
                values.append(f"{alias} ({source['timeframe']} · {_stamp_label(source['closed_at'])}) = {numbers}")
            required = f"{rule['match']} of " + ", ".join(rule["requires"]) if rule["requires"] else ""
            comparisons = rule["comparisons"]
            outcomes = " · ".join(f"{item['condition']} ({'passed' if item['passed'] else 'failed'})"
                                  for item in comparisons) if len(comparisons) > 1 else ""
            rows.append({"Decision": when, "Rule": rule["rule"], "Status": rule["status"],
                         "Condition": rule["condition"], "Inputs": " · ".join(values), "Comparisons": outcomes,
                         "Rank": rule["rank"], "Cutoff": rule["cutoff"], "Eligible": rule["eligible"],
                         "Reason": ticker_text(rule["reason"]), "Requires": required, "Timeframe": rule["timeframe"],
                         "Closed": _stamp_label(rule["closed_at"])})
    if rows:
        st.caption("Input history runs from oldest to newest. Python filters show their declared inputs and decision.")
        st.dataframe(rows, hide_index=True, width="stretch")
    else:
        st.caption("No rule observations were available for this ticker.")


def _result_picker(label, options, *, key, **kwargs):
    if st.session_state.get(key) not in options:
        st.session_state.pop(key, None)
    return st.selectbox(label, options, key=key, **kwargs)


def _results(research, batch, *, active=False):
    prefix = "active" if active else "manual"
    if len(batch.names) > 1:
        key = _result_picker("Inspect screen", list(batch.names),
                             format_func=lambda value: f"{batch.names[value]} · {value}",
                             key=f"screen-{prefix}-inspect")
    else:
        key = batch.primary.screen_id
    snapshot = batch.snapshots[key]
    result = snapshot.current
    st.subheader(f"{batch.names[key]} · {count_label(result.frame.height, 'ticker')}")
    args = batch.settings.options
    closes = " · ".join(f"{tf} {_stamp_label(stamp)}" for tf, stamp in result.feed_closes.items())
    st.caption(f"Cutoff · {local_stamp(result.as_of)}  |  Completed bars · {closes}")
    source = f"{args['provider']} · {args['layer']}"
    if args["layer"] == "processed":
        source += f" · {RESEARCH_MODE_LABELS[args['research_mode']]}"
    st.caption(f"{source} · {batch.seconds:.2f} s for {count_label(len(batch.names), 'screen')}")
    _performance(result.stats)
    backtest_button(key, batch.settings.alpha_file, batch.settings.screen_file,
                    batch.settings.fingerprints, prefix)
    if snapshot.previous:
        st.caption(f"Decisions · {_stamp_label(snapshot.previous.closed_at)} → {_stamp_label(result.closed_at)}")
    elif snapshot.revised:
        st.caption("Data changed at the same close. This result is the new baseline.")
    else:
        st.caption("Baseline · Changes appear after the next completed decision.")
    frame = result.frame
    changes = snapshot.changes["change"]
    selected = "all"
    if snapshot.previous:
        options = ["all", "entered", "exited", "still_matched", "still_unmatched", "newly_evaluable",
                   "unavailable", "baseline"]
        selected = st.selectbox("Filter changes", options, key=f"screen-{prefix}-change-{key}",
                                format_func=lambda value: value.replace("_", " ").capitalize())
        column = "Change"
        while column in frame.columns:
            column = "Screen " + column
        frame = frame.with_columns(changes.str.replace_all("_", " ").alias(column))
        if selected != "all":
            frame = frame.filter(changes == selected)
    matched = frame["matched"]
    groups = [("Matches", matched.fill_null(False)), ("Nonmatches", (~matched).fill_null(False)),
              ("Unknown", matched.is_null())]
    tabs = st.tabs([f"{label} · {mask.sum():,}" for label, mask in groups])
    symbols = frame["ticker"].to_list()
    names = screen_tickers(research, args, master_id=getattr(batch.settings, "security_master", None))
    labels = names.labels(symbols, result.closed_at or result.as_of)
    display = named_frame(frame, labels)
    decision = (result.simulation_id, key, result.closed_at, result.definition, selected,
                args["layer"], args["provider"], args["pipeline_ids"])
    for tab, (group, mask) in zip(tabs, groups):
        with tab:
            if mask.any() or group == "Matches":
                group_key = f"screen-{prefix}" if group == "Matches" else f"screen-{prefix}-{group.lower()}"
                selectable_report(display.filter(mask), frame["ticker"].filter(mask).to_list(), args, group_key,
                                  decision)
            else:
                st.caption("No tickers in this group.")
    if frame.height:
        ticker = _result_picker("Explain ticker", symbols, index=None, format_func=labels.get if labels else str,
                                key=f"screen-{prefix}-explain-{key}", placeholder="Inspect condition results")
        if ticker:
            _details(snapshot, ticker)


@st.fragment(run_every="1s")
def _watch(monitor, research, simulator, token, simulation_stamp):
    # A full rerun reopens the current workspace and clock before accepting
    # any completion. Poll only lightweight scheduling hints between jobs.
    if ((monitor.job and not monitor.job.thread.is_alive()) or token != monitor.token(research)
            or simulation_stamp != _stamp(simulator.path)):
        st.rerun()
    status = "Updating" if monitor.job else "Stale" if monitor.error else "Active"
    st.caption(f"{status} · {count_label(len(monitor.settings.ids), 'screen')}")


def monitor_screens(research, simulator):
    """Reconcile the committed clock on every page, including historic simulation."""
    monitor = st.session_state.get("screen-monitor")
    if monitor:
        token = monitor.token(research)
        if monitor.job and not monitor.job.thread.is_alive():
            simulation = getattr(research, "simulation", None)
            refresh_if_changed(clock=simulation.now if simulation else None)
        store = monitor.reconcile(research)
        if store:
            try:
                save_active(research, monitor.batch, store)
                monitor.storage_warning = None
            except Exception as error:
                monitor.storage_warning = f"Could not save this decision for resume. {error}"
        with st.sidebar:
            _watch(monitor, research, simulator, token, _stamp(simulator.path))


def active_screens(research=None, *, compact=False):
    monitor = st.session_state.get("screen-monitor")
    if not monitor:
        return
    st.subheader("Active screens")
    if not compact:
        settings = monitor.settings
        st.caption(f"{settings.screen_file} · {', '.join(settings.ids)}")
        with st.container(horizontal=True):
            if st.button("Refresh active screens", key="screen-refresh", disabled=bool(monitor.job)):
                monitor.refresh()
                st.rerun()
            if st.button("Deactivate", key="screen-deactivate"):
                st.session_state.pop("screen-monitor")
                try:
                    forget_active(research)
                except Exception as error:
                    st.session_state["screen-forget-warning"] = str(error)
                st.rerun()
    if monitor.storage_warning:
        st.warning(monitor.storage_warning)
    if monitor.error:
        st.warning(f"Screening failed. {monitor.error} Last successful results, if shown, are stale.")
    elif monitor.job:
        st.caption("Updating in the background. Results shown during refresh belong to the previous decision.")
    if monitor.batch:
        _summary(monitor.batch)
        if not compact:
            _results(research, monitor.batch, active=True)


def screening_page(research):
    simulation = getattr(research, "simulation", None)
    memory = market_memory(f"screen:{research.pipeline.store.data_dir}:{research.runs_dir}")
    st.title("Screening")
    view = st.radio("Screening view", ["Current", "History", "Performance", "Compare"],
                    horizontal=True, key="screen-view", label_visibility="collapsed")
    if view != "Current":
        history_page(research, view)
        return
    st.caption("Check local tickers at the latest completed bar during regular XNYS hours. "
               "Unknown results include the reason a ticker could not be evaluated.")
    if warning := st.session_state.pop("screen-forget-warning", None):
        st.warning(f"Screens deactivated. Could not forget the saved selection. {warning}")
    monitor = st.session_state.get("screen-monitor")
    if monitor:
        active_screens(research)
        st.divider()
        st.subheader("Edit active screens")
        st.caption("Changes here take effect when you click Update active screens.")
    saved = monitor.settings if monitor else resume_controls(research, memory)
    try:
        # Share large processing recipes across the feed menu, labels and
        # ticker choices. The subsequent screen opens its own verification session.
        with recipe_session():
            selection = _selection(research, memory, simulation, saved)
    except Exception as error:
        st.error(f"Could not prepare this screen. {error}")
        selection = None
    memory.save()
    if memory.warning:
        st.warning(memory.warning)
    previous = st.session_state.get("screen-result")
    rebuild = cache_controls(research, monitor, selection)
    if selection:
        disabled = not selection.options["tickers"]
        if simulation:
            trigger = "when the simulation clock advances"
        elif selection.options["as_of"]:
            trigger = "only when refreshed manually, with the cutoff pinned"
        else:
            trigger = "when local market data changes"
        st.caption(f"During this session active screens update {trigger}.")
        with st.container(horizontal=True):
            label = "Refresh screen" if previous else "Run screen"
            if len(selection.ids) > 1:
                label += "s"
            if not monitor and (st.button(label, type="primary", key="screen-run", disabled=disabled) or rebuild):
                try:
                    pending = []
                    batch = _run(research, selection, previous, pending)
                    refresh_if_changed(clock=simulation.now if simulation else None)
                    for recording in pending:
                        recording.commit()
                    st.session_state.pop("screen-stale", None)
                    previous = st.session_state["screen-result"] = batch
                except Exception as error:
                    st.error(f"Screening failed. {error}")
                    if not previous or not previous.settings.comparable(selection):
                        st.session_state.pop("screen-result", None)
                        return
                    st.session_state["screen-stale"] = True
            label = "Update active screens" if monitor else "Activate screens"
            if st.button(label, key="screen-activate", disabled=disabled):
                if monitor:
                    monitor.refresh(selection)
                    st.rerun()
                else:
                    activate(ScreenMonitor(selection, previous=previous, cache=st.session_state.get("screen-cache")))
        if not disabled:
            study_controls(research, selection)
    if previous:
        if st.session_state.get("screen-stale"):
            st.warning("These results are stale. Showing the last successful refresh.")
        if simulation and simulation.now != previous.primary.as_of:
            st.warning("The simulation clock has advanced. Refresh the screen to update these results.")
        elif previous.settings != selection:
            st.warning("The selection, files or local data changed. These results belong to the previous screen.")
        if len(previous.names) > 1:
            _summary(previous)
        _results(research, previous)
