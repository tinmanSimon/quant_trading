"""Local processing workspace, reusable recipes, and exact-output navigation."""
from datetime import time, timedelta
import json
from pathlib import Path
from uuid import uuid4

import streamlit as st

from data_pipeline import DataQuery
from data_pipeline.corporate_actions import ActionSnapshot
from data_pipeline.massive_identities import original_revision
from data_pipeline.security_master import adjustment_master_id, is_security_id, load_master
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.processing import Pipeline, discover_processors
from data_pipeline.processing_batch import action_bounds_for_inputs
from data_pipeline.processing_retry import prepare_failed_retry
from dashboard.backtest_tables import local_datasets
from dashboard.components.corporate_actions import action_workers, render_other_events
from dashboard.components.listing_status import snapshot_checksum
from dashboard.components.security_histories import (
    alias_selection, master_labels, period_labels, raw_universe, selected_master, show_periods, ticker_label, ticker_text,
)
from dashboard.components.schema_controls import processor_controls
from dashboard.components.source_controls import _tickers
from dashboard.fetch_progress import FetchProgressDisplay
from dashboard.processing_progress import ProcessingProgressDisplay, show_interruption
from dashboard.state.workspace import market_memory


def _scope(research):
    return str(Path(research.pipeline.store.data_dir).resolve())


def processing_memory(research):
    return market_memory("processing:" + _scope(research))


def backtest_memory(research):
    return market_memory(f"backtest:{_scope(research)}:{Path(research.runs_dir).resolve()}")


def pipeline_name(research, pipeline_id, items=None):
    if getattr(research, "simulation", None) and items:
        example = next(item for item in items if item.pipeline_id == pipeline_id)
        return research.pipeline.recipe_label(example)
    recipe = processing_memory(research).values.get("recipes", {}).get(pipeline_id, {})
    label = recipe.get("name")
    if label:
        return label
    # The pipeline hash identifies an immutable recipe, sometimes tens of MB.
    # Only cache its short display name, never a user-editable label.
    labels = st.session_state.setdefault("_processor-labels", {})
    if pipeline_id not in labels:
        items = items if items is not None else research.pipeline.list_datasets(DataQuery(layer="processed"))
        item = next((item for item in items if item.pipeline_id == pipeline_id), None)
        if not item:
            return "Pipeline"
        try:
            labels[pipeline_id] = " → ".join(step["name"].replace("_", " ") for step in json.loads(item.processors_json))
        except (ValueError, TypeError, KeyError):
            return "Pipeline"
    return labels[pipeline_id]


def pipeline_label(research, pipeline_id, items=None):
    name = pipeline_name(research, pipeline_id, items)
    if items and not getattr(research, "simulation", None):
        example = next((item for item in items if item.pipeline_id == pipeline_id), None)
        if checksum := snapshot_checksum(getattr(example, "adjustment_json", "")):
            name += f" · snapshot {checksum[:12]}"
            if adjustment_master_id(example.adjustment_json):
                name = "Ticker history · " + name
    return f"{name} · {pipeline_id[:12]}"


def _add_step(memory, identity):
    name, version = identity
    memory.values.setdefault("steps", []).append({"id": uuid4().hex, "name": name, "version": version, "config": {}})
    memory.save()


def _change_step(memory, index, action):
    steps = memory.values["steps"]
    if action == "remove":
        step = steps.pop(index)
        if step["name"] == "adjust_corporate_actions":
            memory.values["widgets"]["process-auto-adjust"] = False
        prefix = "process-step-" + step["id"]
        memory.values["widgets"] = {key: value for key, value in memory.values["widgets"].items() if not key.startswith(prefix)}
    else:
        destination = index + action
        steps[index], steps[destination] = steps[destination], steps[index]
    memory.save()


def _load_recipe(memory, pipeline_id, output=None, *, expected_snapshot=None):
    if output is None:
        recipe = memory.values["recipes"][pipeline_id]
        specs, name = recipe["specs"], recipe["name"]
    else:
        # A processed dataset can outlive its dashboard recipe or come from the CLI.
        specs = json.loads(output.processors_json)
        if expected_snapshot is not None:
            action, = (step for step in specs if step["name"] == "adjust_corporate_actions")
            snapshot = ActionSnapshot.from_dict(action["config"]["snapshot"])
            if snapshot.source != "massive" or snapshot.checksum != expected_snapshot:
                raise ValueError("The pipeline's corporate-action snapshot differs from its catalog entry.")
        name = " → ".join(step["name"] for step in specs)
    memory.values["steps"] = [dict(step, id=uuid4().hex) for step in specs]
    # Replay the exact saved recipe, including older unadjusted recipes.
    memory.values["widgets"]["process-auto-adjust"] = False
    memory.values["widgets"]["process-name"] = name
    memory.save()


def _snapshot_picker(research, memory, raw, timeframe):
    """Offer whole pipelines by pinned snapshot, including resamplers of the selected raw bars."""
    parents = {item.dataset_id for item in raw}
    if not parents or getattr(research, "simulation", None) is not None:
        return
    examples = {}
    for item in local_datasets(research, "processed", st.session_state):
        if (item.active and item.request.provider == "massive" and item.adjustment_json
                and item.pipeline_id not in examples and item.parent_ids
                and parents.issuperset(item.parent_ids)):
            examples[item.pipeline_id] = item
    by_snapshot = {}
    dates = {}
    for key, item in examples.items():
        checksum = snapshot_checksum(item.adjustment_json)
        if not checksum:
            continue
        meta = json.loads(item.adjustment_json)
        if meta.get("source") == "massive":
            dates[checksum] = meta["reference_date"]
            by_snapshot.setdefault(checksum, {})[key] = item
    if not by_snapshot:
        return
    checksum = st.selectbox(
        "Saved corporate-action snapshot", sorted(dates, key=lambda s: (dates[s], s), reverse=True),
        format_func=lambda s: f"snapshot {s[:12]} · {dates[s]}", key="process-snapshot",
        help="Massive snapshots in active processed data made from this source bar size.")
    outputs = by_snapshot[checksum]
    choices = sorted(outputs, key=lambda k: (outputs[k].request.timeframe != timeframe,
                                             outputs[k].request.timeframe, k))
    pipeline_id = st.selectbox(
        "Pipeline for this snapshot", choices, key="process-snapshot-pipeline",
        format_func=lambda k: f"{timeframe} → {outputs[k].request.timeframe} · {k[:12]}")
    st.caption("Load the entire saved pipeline, including its session schedule if present. "
               "This replaces the current steps and keeps your ticker selection. No prices are processed.")
    if st.button("Load snapshot pipeline", key="process-load-snapshot"):
        try:
            _load_recipe(memory, pipeline_id, outputs[pipeline_id], expected_snapshot=checksum)
        except (ValueError, KeyError, TypeError) as error:
            st.error(f"Could not load snapshot {checksum[:12]}. {error}")
        else:
            st.success(f"Loaded snapshot {checksum[:12]} · pipeline {pipeline_id[:12]}")


def _recipe_picker(research, memory, provider, timeframe):
    recipes = memory.values.get("recipes", {})
    labels = {key: f"{recipe['name']} · {key[:12]}" for key, recipe in recipes.items()}
    outputs = {}
    if provider and st.checkbox("Include pipelines from processed data", key="process-include-outputs",
                                help="Reuse a pipeline that produced this provider and bar size, "
                                     "including its pinned adjustments. You can then add a resampler."):
        for item in local_datasets(research, "processed", st.session_state):
            if (item.request.provider == provider and item.request.timeframe == timeframe
                    and item.pipeline_id not in recipes):
                outputs.setdefault(item.pipeline_id, item)
        for key, item in outputs.items():
            labels[key] = f"{provider} {timeframe} · {pipeline_label(research, key, items=[item])}"
        if not labels:
            st.info(f"No saved pipelines or processed {timeframe} outputs for {provider}.")
    if labels:
        choice = memory.widget(st.selectbox, "Saved pipeline", options=list(labels), key="process-recipe",
                               format_func=labels.get)
        st.button("Load saved pipeline", on_click=_load_recipe, args=(memory, choice, outputs.get(choice)))


def _save_recipe(memory, pipeline, name):
    specs = pipeline.identities
    memory.values.setdefault("recipes", {})[pipeline.fingerprint] = {
        "name": name.strip() or " → ".join(item["name"] for item in specs),
        "specs": specs,
    }
    memory.save()


def _massive_step(research, groups, selection, *, requested, workers, pin):
    """Reuse the preview's exact snapshot across edits and saves for the same raw inputs."""
    cache_key = "process-actions:" + _scope(research)
    cached = st.session_state.get(cache_key)
    refresh = st.button("Refresh Massive actions")
    if not refresh and cached and cached[0] == selection:
        return cached[1]
    st.session_state.pop(cache_key, None)
    if not (requested or refresh):
        return None
    with st.spinner("Fetching splits and cash dividends from Massive…"):
        pipeline = research.pipeline.prepare_processing(
            groups, processors=(), adjust_corporate_actions=True, action_workers=workers,
            action_progress=FetchProgressDisplay(st).corporate_actions, refresh_actions=refresh)
    steps = pipeline.identities
    if not steps:
        raise ValueError("No matching active Massive batches. Check the raw input selection.")
    step, = steps
    snapshot = step["config"]["snapshot"]
    failures = [item for item in snapshot["coverage"] if item["status"] != "complete"]
    if failures or any(event["status"] == "pending" for event in snapshot["events"]):
        if pin and len(failures) < len(snapshot["coverage"]):
            st.session_state[cache_key] = (selection, step)
            st.warning("Some corporate actions could not be verified. This save keeps the exact snapshot "
                       "for resuming. Refresh Massive actions to fetch a new snapshot.")
        else:
            st.warning("Some corporate actions could not be verified. The next preview or save will retry the fetch.")
        if failures:
            st.dataframe(failures, hide_index=True)
    else:
        st.session_state[cache_key] = (selection, step)
    return step


def _process_batch(research, groups, pipeline, *, preview, labels=None):
    progress = ProcessingProgressDisplay(st, _scope(research), pipeline.fingerprint,
                                         len(groups), preview=preview)

    def update(event):
        progress(dict(event, ticker=ticker_label(event["ticker"], labels)))

    batch = research.pipeline.process_many(
        groups, processors=pipeline, preview=preview, adjust_corporate_actions=False,
        progress=update, should_stop=progress.should_stop)
    progress.finish(batch.get("stopped", False))
    return batch


def _retry_controls(research, batch):
    """Retry the saved report independently of the current form selection."""
    steps = batch.get("processors", [])
    rows = batch.get("results", [])
    if (len(steps) != 1 or steps[0]["name"] != "adjust_corporate_actions"
            or steps[0]["config"]["snapshot"]["source"] != "massive"
            or not any(row["status"] == "Failed" for row in rows)):
        return None
    sizes = {row["input_timeframe"] for row in rows if row.get("input_timeframe")}
    if len(sizes) != 1:
        return None
    timeframe, = sizes
    reference = steps[0]["config"]["snapshot"]["reference_date"]
    st.caption(f"Retry outstanding {timeframe} failures from the saved report through {reference}. "
               "The retry skips recovered tickers and saves a separate adjustment pipeline. "
               "The current selection and recipe stay unchanged.")
    if not st.button("Retry failed tickers", key="process-retry-failed"):
        return None
    try:
        with st.spinner("Checking saved outputs and fetching outstanding corporate actions…"):
            prepared = prepare_failed_retry(
                research.pipeline, batch, timeframe=timeframe,
                action_progress=FetchProgressDisplay(st).corporate_actions)
        if prepared is None:
            st.info("All failed tickers have already been recovered.")
            return None
        inputs, pipeline = prepared
        result = _process_batch(research, inputs, pipeline, preview=False)
        if result["stopped"]:
            st.info("The previous report is still selected. Retry again to resume.")
            return None
        return result
    except Exception as error:
        st.error(f"Could not retry processing: {error}")
        return None


def _open_output(research, dataset_id, page):
    item = research.pipeline.store.get_metadata(dataset_id)
    if page == "Market data":
        memory = market_memory(_scope(research))
        identity = (item.request.provider, item.request.timeframe, item.pipeline_id)
        window = f"browse-{item.request.symbol}-{identity}-One exact revision-{dataset_id}"
        memory.values["widgets"].update({
            "browse-layer": "processed", "browse-history": False,
            "browse-provider": item.request.provider, "browse-symbol": item.request.symbol,
            "browse-series": identity, "browse-read": "One exact revision", "browse-revision": dataset_id,
            window + "-start": item.first_timestamp.date(),
            window + "-end": (item.last_timestamp + timedelta(days=1)).date(),
        })
    else:
        memory = backtest_memory(research)
        memory.values["widgets"].update({
            "backtest-layer": "processed", "backtest-provider": item.request.provider, "backtest-all": False,
            "backtest-pipeline": item.pipeline_id, "backtest-separate-pipelines": False,
            "backtest-tickers": [item.request.symbol], "backtest-extra": "",
            "backtest-start": item.first_timestamp.date(),
            "backtest-end": (item.last_timestamp + timedelta(days=1)).date(),
            "backtest-start-time": time.min, "backtest-end-time": time.min,
        })
        st.session_state.pop("backtest-run", None)
    memory.save()
    st.session_state["dashboard-page"] = page


def processing_page(research):
    memory = processing_memory(research)
    try:
        _render_processing(research, memory)
    finally:
        memory.save()
        if memory.warning:
            st.warning(memory.warning)


def _massive_histories(memory, raw):
    """Keep local histories and their unsplit originals out of the same selection."""
    raw = raw_universe(memory, raw, key="process-permanent-ids")
    sources = {item.dataset_id: original_revision(item) for item in raw}
    aliases = {key: parent for key, parent in sources.items() if parent is not None}
    if not aliases:
        return raw
    separate = memory.widget(
        st.checkbox, "Use separate histories for reused tickers", value=True,
        key="process-separate-identities",
        help="Replace each affected raw batch with its reviewed local histories. "
             "Uncheck to work with the original Massive symbols, which may span multiple issuers.")
    if not separate:
        return [item for item in raw if item.dataset_id not in aliases]
    stale = {key for key, parent in aliases.items() if parent not in sources}
    if stale:
        st.warning("Some separated histories refer to inactive raw batches and have been omitted. "
                   "Review any replacement batches before processing.")
    hidden = set(aliases.values()) | stale
    return [item for item in raw if item.dataset_id not in hidden]


def _select_raw_inputs(memory, raw, provider, timeframe, *, master=None):
    available = {item.request.symbol for item in raw}

    def show_count(summary, batches):
        label = "batch" if len(batches) == 1 else "batches"
        st.caption(f"{summary} · {len(batches):,} active raw {label} · {provider} · {timeframe}")

    if memory.widget(st.checkbox, "Select all available tickers", key="process-all-tickers",
                     help="Include every active raw batch for this provider and source bar size. "
                          "Uncheck to paste a list or choose tickers manually."):
        # Avoid rendering or persisting thousands of selected tags and batch IDs.
        if len(available) == 1:
            summary = "1 security selected" if master else "1 ticker selected"
        else:
            noun = "securities" if master else "tickers"
            summary = f"All {len(available):,} {noun} selected"
        show_count(summary, raw)
        return sorted(available), raw

    if memory.widget(st.checkbox, "Paste a ticker list", key="process-paste-tickers"):
        text = memory.widget(
            st.text_area, "Tickers (commas, spaces, or new lines)", key="process-ticker-list",
            placeholder="AAPL, MSFT, NVDA",
            help="Each match includes all active raw batches for the selected provider and bar size. "
                 "Duplicates are ignored. Only Yahoo symbols are converted to uppercase.")
        requested = _tickers(text, provider)
        if master:
            tickers, missing, reused, incomplete = alias_selection(master, requested, available)
            if reused:
                st.info(f"The list includes {len(reused):,} reused ticker "
                        f"{'name' if len(reused) == 1 else 'names'}. Each matching security stays separate.")
            if incomplete:
                st.warning(f"{len(set(incomplete)):,} additional histories lack {timeframe} bars.")
        else:
            tickers = [symbol for symbol in requested if symbol in available]
            missing = [symbol for symbol in requested if symbol not in available]
        chosen = set(tickers)
        batches = [item for item in raw if item.request.symbol in chosen]
        if master:
            count = "security" if len(tickers) == 1 else "securities"
            names = "name" if len(requested) == 1 else "names"
            summary = f"{len(tickers):,} {count} from {len(requested):,} unique {names}"
        elif len(requested) == 1:
            summary = "1 ticker selected" if tickers else "No matching ticker"
        else:
            summary = f"{len(tickers):,} of {len(requested):,} unique tickers selected"
        show_count(summary, batches)
        if missing:
            st.warning(f"Skipping {len(missing):,} ticker{'s' if len(missing) != 1 else ''} "
                       f"without active {provider} {timeframe} raw data.")
            with st.expander("Skipped tickers"):
                st.code(", ".join(missing), language=None, wrap_lines=True)
        return tickers, batches

    names = master_labels(master, available, dated=True) if master else {}

    def display(symbol):
        return ticker_label(symbol, names)

    symbols = sorted(available, key=display)
    tickers = memory.widget(st.multiselect, "Tickers to process", options=symbols,
                            format_func=display, default=symbols[:1],
                            key="process-security-tickers" if master else "process-tickers")
    chosen = set(tickers)
    batches = [item for item in raw if item.request.symbol in chosen]
    # Keep an independent batch selection for each manual ticker set.
    batch_key = "process-batches-" + repr((provider, timeframe, tuple(tickers)))
    labels = {
        item.dataset_id: f"{display(item.request.symbol)} · {item.first_timestamp.date()} to "
                         f"{item.last_timestamp.date()} · {item.row_count:,} bars · {item.dataset_id[:8]}"
        for item in batches
    }
    ids = memory.widget(st.multiselect, "Raw batches", options=list(labels), default=list(labels),
                        format_func=labels.__getitem__, key=batch_key)
    selected_ids = set(ids)
    return tickers, [item for item in batches if item.dataset_id in selected_ids]


def _result_details(rows, *, preview, labels):
    """Keep thousands of individual messages and before/after tables out of the browser."""
    if len(rows) <= 20:
        return rows
    failures = sum(row["status"] == "Failed" for row in rows)
    st.caption(f"{len(rows):,} tickers · {failures:,} failed")
    warned = [row for row in rows if row.get("warnings")]
    if warned:
        st.warning(f"Tickers with processing warnings · {len(warned):,}")
        if st.checkbox("Show only tickers with warnings", key=f"process-warnings-only-{preview}"):
            rows = warned
    st.dataframe([{
        "Ticker": ticker_label(row["symbol"], labels), "Status": row["status"],
        "Rows": row.get("output_rows" if preview else "rows"),
        "Error": ticker_text(row.get("error", ""), labels),
        "Warnings": ticker_text(" ".join(row.get("warnings", [])), labels),
    } for row in rows], hide_index=True)
    if not preview:
        return []
    by_symbol = {row["symbol"]: row for row in rows}
    symbol = st.selectbox("Preview ticker", list(by_symbol), key="process-preview-ticker",
                          format_func=lambda value: ticker_label(value, labels))
    return [by_symbol[symbol]]


def _report_labels(research, report):
    """A previous processing request may use a different snapshot than the open editor."""
    symbols = {row["symbol"] for row in report if is_security_id(row["symbol"])}
    if not symbols:
        return {}
    for row in report:
        if key := adjustment_master_id(row.get("adjustment_json")):
            try:
                return master_labels(load_master(research.pipeline.store.data_dir, key), symbols)
            except DataPipelineError:
                break
    return period_labels(symbols, {})


def _render_processing(research, memory):
    st.title("Process data")
    show_interruption(st, _scope(research))
    st.caption("Build an ordered pipeline from installed processors. Preview the full input, then save new processed datasets.")
    registry = discover_processors()
    for issue in registry.issues:
        st.warning(issue)
    definitions = {(definition.name, definition.version): definition for definition in registry.definitions()}
    st.subheader("Raw input")
    raw = research.pipeline.list_datasets(DataQuery(layer="raw"))
    selected = []
    tickers = []
    master = None
    provider = timeframe = ""
    if raw:
        provider = memory.widget(st.selectbox, "Provider", options=sorted({item.request.provider for item in raw}), key="process-provider")
        raw = [item for item in raw if item.request.provider == provider]
        timeframe = memory.widget(st.selectbox, "Source bar size", options=sorted({item.request.timeframe for item in raw}), key="process-timeframe")
        raw = [item for item in raw if item.request.timeframe == timeframe]
        if provider == "massive":
            try:
                raw = _massive_histories(memory, raw)
                master = selected_master(research, raw)
            except DataPipelineError as error:
                st.error(str(error))
                return
            if master:
                st.caption(f"Security master {master.checksum[:12]} · {len(raw):,} histories. "
                           "Search by any ticker or dated alias. Pasted aliases for the same "
                           "holding count once. Reused symbols select all separate histories.")
        tickers, selected = _select_raw_inputs(memory, raw, provider, timeframe, master=master)
        if master:
            show_periods(research, master, tickers, title="Selected histories")
        if provider == "massive":
            mixed_case = [symbol for symbol in tickers if symbol != symbol.upper()]
            if mixed_case:
                st.warning("The Massive corporate-action fetch requires uppercase symbols. Separate these "
                           "tickers before fetching actions. Changing case can select a different security.")
                with st.expander(f"Symbols containing lowercase letters ({len(mixed_case):,})"):
                    st.code(", ".join(mixed_case), language=None, wrap_lines=True)
        if master:
            st.caption("Each security ID is processed once. Its prices stay together across ticker changes.")
        else:
            st.caption("Selected batches are combined per ticker in timestamp order. Each ticker is processed separately.")
    else:
        st.info("No active raw datasets. Open Fetch to download input data; you can still prepare a pipeline here.")
    bounds = (min(item.first_timestamp for item in selected).date(), max(item.last_timestamp for item in selected).date()) if selected else None
    coverage_starts, reference = action_bounds_for_inputs(selected)
    action_bounds = (min(coverage_starts.values()), reference) if selected else None

    def reference_bars(symbol):
        # Load only on an explicit Yahoo fetch, one ticker at a time.
        ids = [item.dataset_id for item in selected if item.request.symbol == symbol]
        parents, frame = research.pipeline.store.read_raw_inputs(ids)
        if any(parent.contract.timeframe != "1m" or parent.contract.adjustment_json
               or parent.contract.source_basis == "vendor_adjusted" or parent.request.provider == "yahoo"
               for parent in parents):
            raise ValueError("Dividend reference closes require unadjusted 1m raw inputs.")
        return frame

    st.subheader("Processing pipeline")
    if provider == "massive":
        _snapshot_picker(research, memory, raw, timeframe)
    local_names = bool(master) or any(original_revision(item) is not None for item in selected)
    if master:
        st.info("Load a snapshot pipeline above to apply the verified splits and dividends. "
                "For 1h or 4h outputs choose the 15m source. These histories use the saved action data offline.")
        st.caption("Payouts are reflected in adjusted prices. Separate securities and cash balances "
                   "are not credited. Some distributions use retrospective prices from the ex-date session.")
    elif local_names:
        st.info("This selection includes local security names. To adjust prices, load the matching snapshot pipeline "
                "or import its snapshot in the adjustment step. Vendor lookups cannot resolve these names.")
    _recipe_picker(research, memory, provider, timeframe)
    name = memory.widget(st.text_input, "Pipeline name", value="", key="process-name", placeholder="My processing pipeline")
    steps = memory.values.setdefault("steps", [])
    auto_adjust = False
    if provider == "massive" and not master and not any(step["name"] == "adjust_corporate_actions" for step in steps):
        auto_adjust = memory.widget(st.checkbox, "Adjust splits and cash dividends with Massive",
                                    value=True, key="process-auto-adjust")
        if auto_adjust and not local_names:
            workers = action_workers(memory, "process-action-workers")
            st.caption("Previewing or saving fetches actions with MASSIVE_API_KEY. Adjustments run before "
                       "any steps below. The recipe keeps the snapshot and raw data stays unchanged. "
                       "Add the adjustment processor manually to choose another source or import a snapshot.")
            if action_bounds:
                st.caption(f"Action coverage from {action_bounds[0]} through {action_bounds[1]}. "
                           "Use Adjusted-price research to backtest these prices.")
    if definitions:
        identity = memory.widget(st.selectbox, "Processor to add", options=list(definitions), key="process-add",
                                 format_func=lambda key: f"{definitions[key].label} (v{key[1]})")
        st.button("Add processor", on_click=_add_step, args=(memory, identity))
    else:
        st.info("No usable processors were discovered in the processors package.")
    st.caption("New processor files are discovered automatically. Restart the dashboard after editing already imported Python code.")
    processors = []
    valid = bool(selected) and not local_names if auto_adjust else bool(steps)
    for index, step in enumerate(steps):
        identity = step["name"], step["version"]
        definition = definitions.get(identity)
        prefix = "process-step-" + step["id"]
        with st.container(border=True):
            st.markdown(f"**{index + 1}. {definition.label if definition else step['name']} (v{step['version']})**")
            left, middle, right = st.columns(3)
            left.button("Move up", key=prefix + "-up", disabled=index == 0,
                        on_click=_change_step, args=(memory, index, -1))
            middle.button("Move down", key=prefix + "-down", disabled=index == len(steps) - 1,
                          on_click=_change_step, args=(memory, index, 1))
            right.button("Remove", key=prefix + "-remove", on_click=_change_step, args=(memory, index, "remove"))
            if definition is None:
                st.error("This processor version is unavailable. Restore its module or remove this step.")
                valid = False
                continue
            st.caption(definition.description)
            if step["name"] == "adjust_corporate_actions":
                st.info("Use Adjusted-price research to backtest these prices.")
            elif not definition.causal:
                st.info("This processor is available for charts; backtesting requires an explicit causal declaration from its author.")
            try:
                config = processor_controls(definition, memory, prefix, step.get("config"), bounds,
                                            context={"tickers": tickers, "provider": provider,
                                                     "local_names": local_names,
                                                     "master": master,
                                                     "security_master": master.checksum if master else None,
                                                     "data_dir": research.pipeline.store.data_dir,
                                                     "action_bounds": action_bounds, "reference_bars": reference_bars,
                                                     "coverage_starts": coverage_starts})
                step["config"] = config
                # Construct each processor once. A verified snapshot can contain
                # tens of thousands of events, even when selecting a single name.
                processors.append(registry.create(step["name"], step["version"], config))
            except Exception as error:
                st.error(f"Step {index + 1}: {error}")
                valid = False
    if not steps and not auto_adjust:
        st.info("Add at least one processor to create processed data.")
    if sum(step.name == "adjust_corporate_actions" for step in processors) > 1:
        st.error("Use only one corporate-action adjustment step per pipeline.")
        valid = False
    groups = {symbol: [] for symbol in tickers}
    for item in selected:
        groups[item.request.symbol].append(item.dataset_id)
    # Revision IDs identify the immutable inputs, including replacements.
    selection = (tuple(tickers), tuple(sorted(item.dataset_id for item in selected)))
    save_recipe = st.button("Save pipeline recipe", disabled=not valid)
    left, right = st.columns(2)
    preview = left.button("Preview processing", disabled=not valid or not groups)
    save = right.button("Process and save", type="primary", disabled=not valid or not groups)
    saveable = True
    if valid and auto_adjust:
        try:
            step = _massive_step(research, groups, selection, requested=preview or save or save_recipe,
                                 workers=workers, pin=save)
        except Exception as error:
            st.error(f"Could not prepare Massive adjustments: {error}")
            return
        if step is None:
            valid = False
        else:
            processors.insert(0, registry.create(step["name"], step["version"], step["config"]))
            saveable = any(item["status"] == "complete" for item in step["config"]["snapshot"]["coverage"])
    pipeline = Pipeline(processors) if valid else None
    if save_recipe:
        if not saveable:
            st.error("Massive returned incomplete coverage for every ticker. The recipe was not saved.")
            return
        _save_recipe(memory, pipeline, name)
        st.success("Pipeline recipe saved.")
    if pipeline:
        with st.expander("Exact pipeline configuration"):
            st.caption(f"Pipeline ID: {pipeline.fingerprint}")
            if len(pipeline.canonical_json) > 500_000 or "SID_" in pipeline.canonical_json:
                st.download_button("Download exact pipeline configuration", pipeline.canonical_json,
                                   "pipeline.json", "application/json", on_click="ignore")
            else:
                st.json(pipeline.identities)
    signature = (pipeline.fingerprint if pipeline else None, selection)
    preview_key = "process-preview:" + _scope(research)
    labels = master_labels(master, tickers) if master else {}
    if preview:
        batch = _process_batch(research, groups, pipeline, preview=True, labels=labels)
        st.session_state[preview_key] = (signature, batch["results"])
        st.session_state[preview_key + ":events"] = (signature, batch["other_events"])
    event_preview = st.session_state.get(preview_key + ":events")
    if event_preview and event_preview[0] == signature and event_preview[1]:
        render_other_events(event_preview[1], key="process-preview-events", labels=labels)
    cached = st.session_state.get(preview_key)
    if cached and cached[0] == signature:
        st.subheader("Preview")
        st.caption("The full selected input was processed. Tables show the first 100 rows. "
                   "Preview saves no processed prices; corporate-action snapshots are retained for reproducibility.")
        for result in _result_details(cached[1], preview=True, labels=labels):
            st.markdown(f"**{ticker_label(result['symbol'], labels)}**")
            if "error" in result:
                st.error(ticker_text(result["error"], labels))
                continue
            st.write(f"{result['input_rows']:,} {result['input_timeframe']} bars → {result['output_rows']:,} {result['output_timeframe']} bars")
            for warning in result.get("warnings", []):
                st.warning(ticker_text(warning, labels))
            before, after = st.columns(2)
            for column, title, frame in ((before, "Raw input", result["before"]),
                                         (after, "Processed output", result["after"])):
                column.caption(title)
                if labels and "symbol" in frame.columns:
                    frame = frame.with_columns(frame["symbol"].replace(labels))
                column.dataframe(frame, hide_index=True)
    if save:
        # Pin before the first write. Even a toolbar Stop leaves the same
        # recipe available after a server restart, including partial coverage.
        if saveable:
            _save_recipe(memory, pipeline, name)
        batch = _process_batch(research, groups, pipeline, preview=False, labels=labels)
        memory.values["report"] = batch["results"]
        # A report can contain a multi-megabyte action snapshot already
        # pinned in the saved recipe. Avoid another copy in the workspace.
        summary = dict(batch)
        if batch.get("pipeline_id") in memory.values.get("recipes", {}):
            summary.pop("processors", None)
            summary.pop("results", None)
        memory.values["corporate_action_report"] = summary
    saved_batch = memory.values.get("corporate_action_report", {})
    report = memory.values.get("report", [])
    if saved_batch.get("other_events") and "processors" not in saved_batch:
        recipe = memory.values["recipes"][saved_batch["pipeline_id"]]
        saved_batch = dict(saved_batch, processors=recipe["specs"], results=report)
    if retried := _retry_controls(research, saved_batch):
        saved_batch = memory.values["corporate_action_report"] = retried
        report = memory.values["report"] = retried["results"]
        st.success(f"Tickers retried · {len(report):,} · Pipeline {retried['pipeline_id'][:12]}")
    labels = _report_labels(research, report)
    if saved_batch.get("other_events"):
        st.caption("Events from the last saved processing request")
        render_other_events(saved_batch["other_events"], key="process-saved-events", labels=labels)
        st.download_button("Download complete processing report", lambda: json.dumps(saved_batch, indent=2),
                           "processing_report.json", "application/json", key="process-report-json", on_click="ignore")
    if report:
        st.subheader("Last processing results")
        for row in _result_details(report, preview=False, labels=labels):
            name = ticker_label(row["symbol"], labels)
            if row["status"] == "Failed":
                st.error(f"{name}: {ticker_text(row['error'], labels)}")
            else:
                st.success(f"{name}: {row['status']} · {row['rows']:,} rows · {row['dataset_id'][:12]}")
            for warning in row.get("warnings", []):
                st.warning(f"{name}: {ticker_text(warning, labels)}")
        active = research.pipeline.store.active_processed_ids()
        outputs = [row for row in report if row.get("dataset_id") in active]
        if outputs:
            lookup = {row["dataset_id"]: ticker_label(row["symbol"], labels) + " · " + row["dataset_id"][:12]
                      for row in outputs}
            chosen = st.selectbox("Saved output", list(lookup), format_func=lookup.__getitem__, key="process-output")
            left, right = st.columns(2)
            left.button("Open in Market data", on_click=_open_output, args=(research, chosen, "Market data"))
            right.button("Use in Backtest", on_click=_open_output, args=(research, chosen, "Backtest"))
