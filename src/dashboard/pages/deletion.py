"""Preview and physically delete local series or processed pipelines in one layer."""

from collections import Counter, defaultdict
from datetime import UTC, datetime, time, timedelta
from functools import partial

import polars as pl
import streamlit as st
from uuid import uuid4

from dashboard.components.security_histories import catalog_labels, ticker_label, ticker_text
from dashboard.pages.processing import pipeline_name
from data_pipeline import DataQuery
from data_pipeline.exceptions import DatasetNotFoundError


def _bytes(value: int) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:,.1f} {unit}"
        value /= 1024
    raise AssertionError("unreachable")


def _clear_preview():
    st.session_state.pop("delete-plan", None)


def _show_report(report):
    st.caption(f"Deletion operation: {report.operation_id}")
    if report.status == "completed":
        st.success(
            f"Physical deletion completed: {report.removed_rows:,} stored rows removed. "
            f"Original files removed: {_bytes(report.removed_bytes)}; "
            f"surviving files written: {_bytes(report.written_bytes)}."
        )
        st.caption("Rows are counted across all matching revisions. Other data layers were left unchanged.")
    elif getattr(report, "phase", "cleanup") == "preparation":
        st.warning("Deletion stopped during preparation, before any selected rows were deleted. "
                   "Temporary files need cleanup; the original datasets remain unchanged.")
    else:
        st.warning("Deletion was recorded, but physical cleanup is still pending. "
                   "Do not treat the selected data as physically removed yet.")
    with st.expander(f"Deletion details · {report.operation_id}"):
        st.json(report.to_dict())


def _refresh_operation(pipeline, report):
    try:
        current = pipeline.deletion_status(report.operation_id)
    except DatasetNotFoundError:
        # Recovery discards an uncommitted preparation, not a completed data
        # deletion. Its journal disappears rather than becoming 'completed'.
        if getattr(report, "phase", "cleanup") != "preparation":
            raise
        if getattr(st.session_state.get("delete-report"), "operation_id", None) == report.operation_id:
            st.session_state.pop("delete-report", None)
        _clear_preview()
        st.session_state["delete-recovery-notice"] = (
            f"Preparation cleanup completed for {report.operation_id}. "
            "No selected rows were deleted by that operation. Create a fresh preview to delete them."
        )
        return None
    st.session_state["delete-report"] = current
    return current


def _operations(pipeline) -> bool:
    """Keep interrupted cleanup discoverable even when no datasets remain."""
    pending = pipeline.list_deletions(pending_only=True)
    last = st.session_state.get("delete-report")
    if last is not None and all(report.operation_id != last.operation_id for report in pending):
        # An operation might have completed in another process since this page ran.
        last = _refresh_operation(pipeline, last)
        if last is not None:
            _show_report(last)
    for report in pending:
        _show_report(report)
        if st.button("Retry physical cleanup", key=f"delete-recover-{report.operation_id}"):
            try:
                with st.spinner("Finishing physical cleanup…"):
                    pipeline.recover()
                _refresh_operation(pipeline, report)
                st.rerun()
            except Exception as error:
                st.error(f"Physical cleanup did not finish: {type(error).__name__}: {error}")
        if st.button("Refresh cleanup status", key=f"delete-refresh-{report.operation_id}"):
            _refresh_operation(pipeline, report)
            st.rerun()
    if st.session_state.get("delete-recovery-notice"):
        st.info(st.session_state["delete-recovery-notice"])
    return bool(pending)


def _affected_files(plan):
    frame = plan.to_frame()
    if "relative_path" in frame and frame["relative_path"].str.contains("symbol=SID_").any():
        # The parent folders use internal IDs. The exact file names and
        # revision checksums still identify every affected file.
        frame = frame.with_columns(file=pl.col("relative_path").str.split("/").list.last()).drop("relative_path")
    st.dataframe(frame, hide_index=True)


def _batch_delete(pipeline, items, labels, *, root, layer, provider, pending):
    display = partial(ticker_label, labels=labels)
    symbols = st.multiselect("Tickers to delete", sorted({item.request.symbol for item in items}, key=display),
                             format_func=display, key="delete-batch-symbols")
    st.caption("Deletes all dates, timeframes, processing pipelines, and historical revisions for the selected tickers in this layer and provider.")
    identity = (root, layer, provider, tuple(sorted(symbols)))
    if st.session_state.get("delete-batch-identity") != identity:
        st.session_state.pop("delete-batch-plan", None)
        st.session_state["delete-batch-identity"] = identity
    if st.button("Preview batch deletion", key="delete-batch-preview", disabled=pending or not symbols):
        st.session_state.pop("delete-batch-plan", None)
        groups = {}
        for item in items:
            if item.request.symbol in symbols:
                groups.setdefault((item.request.symbol, item.request.timeframe, item.pipeline_id), []).append(item)
        try:
            plans = []
            with st.spinner("Verifying all selected ticker data…"):
                for (symbol, timeframe, pipeline_id), group in sorted(groups.items()):
                    plans.append(pipeline.plan_delete(DataQuery(
                        layer=layer, provider=provider, symbol=symbol, timeframe=timeframe,
                        pipeline_id=pipeline_id if layer == "processed" else None,
                        start=min(item.first_timestamp for item in group),
                        end=max(item.last_timestamp for item in group) + timedelta(milliseconds=1),
                        include_history=True,
                    )))
            st.session_state["delete-batch-plan"] = (uuid4().hex, plans)
        except Exception as error:
            st.error(f"Could not prepare batch deletion: {type(error).__name__}: {error}")
    batch = st.session_state.get("delete-batch-plan")
    if batch is None:
        return
    batch_id, plans = batch
    st.subheader("Batch deletion preview")
    st.write(f"{layer} · {provider} · {', '.join(map(display, symbols))}")
    st.dataframe(pl.DataFrame([
        {"ticker": display(plan.query.symbol), "timeframe": plan.query.timeframe,
         "pipeline": plan.query.pipeline_id or "", "rows_to_remove": plan.removed_rows,
         "rows_to_retain": plan.retained_rows, "source_bytes": plan.source_bytes}
        for plan in plans
    ]), hide_index=True)
    with st.expander("Affected files"):
        for plan in plans:
            st.write(f"{display(plan.query.symbol)} · {plan.query.timeframe} · {plan.query.pipeline_id or 'raw'}")
            _affected_files(plan)
    st.write(f"Total rows to remove: {sum(plan.removed_rows for plan in plans):,}")
    st.warning("This permanently removes the previewed data with no undo. Other layers and providers remain unchanged. "
               "Saved results remain available, but deleted source revisions cannot be reread. "
               "Operations run sequentially: if one fails, completed deletions are not rolled back and remaining operations are not attempted.")
    confirmed = st.checkbox("I understand this permanently deletes all previewed ticker data.",
                            key=f"delete-batch-confirm-{batch_id}")
    if st.button("Delete selected tickers permanently", type="primary", key=f"delete-batch-execute-{batch_id}",
                 disabled=not confirmed or pending or not any(plan.removed_rows for plan in plans)) and confirmed and not pending:
        st.session_state.pop("delete-batch-plan", None)
        results = []
        failed = False
        with st.spinner("Deleting selected ticker data…"):
            for plan in plans:
                row = {"ticker": display(plan.query.symbol), "timeframe": plan.query.timeframe,
                       "pipeline": plan.query.pipeline_id or "", "operation_id": plan.operation_id,
                       "status": "not_attempted", "message": ""}
                if not failed:
                    try:
                        report = pipeline.delete(plan, confirm=plan.operation_id)
                        st.session_state["delete-report"] = report
                        row.update(status=report.status, message=f"{report.removed_rows:,} rows removed")
                        failed = report.status != "completed"
                    except Exception as error:
                        failed = True
                        row.update(status="failed", message=f"{type(error).__name__}: {ticker_text(error, labels)}")
                results.append(row)
        st.session_state["delete-batch-results"] = results
        st.rerun()


def _processed_pipelines(research, items, *, root, provider, pending):
    """Resolve names to explicit IDs within one provider before requesting a plan."""
    pipeline = research.pipeline
    groups = defaultdict(list)
    for item in items:
        groups[item.pipeline_id].append(item)
    names = {pid: pipeline_name(research, pid, group) for pid, group in groups.items()}
    select_by = st.radio("Select processed data by", [
        "Pipeline ID", "Pipeline name", "All processed data for this provider",
    ], key=f"delete-pipelines-by-{provider}", horizontal=True)
    if select_by == "Pipeline ID":
        ids = st.multiselect("Pipeline IDs", sorted(groups), key=f"delete-pipeline-ids-{provider}",
                             format_func=lambda pid: f"{names[pid]} · {pid}")
    elif select_by == "Pipeline name":
        st.caption("Pipelines without saved names are listed by their processor steps.")
        counts = Counter(names.values())
        selected = st.multiselect("Pipeline names", sorted(counts), key=f"delete-pipeline-names-{provider}",
                                  format_func=lambda name: f"{name} · {counts[name]} ID" +
                                  ("s" if counts[name] > 1 else ""))
        ids = [pid for pid, name in names.items() if name in selected]
        if len(ids) > len(selected):
            st.warning("A selected name matches several pipeline IDs. Review the IDs below or "
                       "choose Pipeline ID to narrow the selection.")
    else:
        ids = list(groups)
    ids = sorted(ids)
    revisions = frozenset((item.dataset_id, item.active) for pid in ids for item in groups[pid])
    identity = (root, provider, select_by, tuple((pid, names[pid]) for pid in ids), revisions)
    if st.session_state.get("delete-query") != identity:
        _clear_preview()
        st.session_state["delete-query"] = identity
    st.caption("Includes every ticker, timeframe, date and revision for the selected pipelines. "
               "Raw files, other providers and saved recipes stay unchanged.")
    if ids:
        st.dataframe([{
            "Pipeline name": names[pid], "Pipeline ID": pid,
            "Tickers": len({d.request.symbol for d in groups[pid]}),
            "Timeframes": ", ".join(sorted({d.request.timeframe for d in groups[pid]})),
            "Revisions": len(groups[pid]), "Historical": sum(not d.active for d in groups[pid]),
            "Rows": sum(d.row_count for d in groups[pid]),
        } for pid in ids], hide_index=True)
    if st.button("Preview deletion", key="delete-preview", disabled=pending or not ids):
        _clear_preview()
        st.session_state.pop("delete-recovery-notice", None)
        try:
            with st.spinner("Verifying all selected processed files…"):
                plan = pipeline.plan_delete_processed(provider=provider, pipeline_ids=ids)
            if {(item.dataset_id, item.active) for item in plan.items} != revisions:
                st.error("The selected datasets changed. Review the selection and preview again.")
                return
            st.session_state["delete-plan"] = plan
        except Exception as error:
            st.error(f"Could not prepare deletion: {type(error).__name__}: {error}")
    plan = st.session_state.get("delete-plan")
    if plan is None or not plan.removed_rows:
        return
    st.subheader(f"Processed pipeline deletion preview · {provider}")
    tickers = {item.request.symbol for pid in ids for item in groups[pid]}
    columns = st.columns(4)
    columns[0].metric("Tickers", f"{len(tickers):,}")
    columns[1].metric("Files", f"{len(plan.items):,}")
    columns[2].metric("Rows to remove", f"{plan.removed_rows:,}")
    columns[3].metric("File size", _bytes(plan.source_bytes))
    with st.expander("Affected files"):
        _affected_files(plan)
    st.warning("This permanently removes the previewed processed files. There is no undo. "
               "Saved backtest results remain available, but deleted revisions cannot be reread.")
    _confirm_delete(pipeline, plan, pending)


def deletion_page(research):
    """Render the two-step deletion workflow against the public pipeline API."""
    pipeline = research.pipeline
    root = str(pipeline.store.data_dir.resolve())
    if st.session_state.get("delete-root") != root:
        for key in ("delete-plan", "delete-query", "delete-report", "delete-recovery-notice",
                    "delete-batch-plan", "delete-batch-identity", "delete-batch-results"):
            st.session_state.pop(key, None)
        st.session_state["delete-root"] = root

    st.title("Delete local data")
    st.caption("Permanently remove selected data, including historical revisions. "
               "Raw and processed data are independent. Deleting one leaves the other unchanged.")
    pending = _operations(pipeline)
    if pending:
        st.info("Finish the pending physical cleanup before starting another deletion.")

    batch_results = st.session_state.get("delete-batch-results")
    if batch_results:
        st.subheader("Last batch deletion report")
        if all(row["status"] == "completed" for row in batch_results):
            st.success("All selected ticker deletions completed.")
        else:
            st.warning("Batch deletion stopped before completing all operations. Review statuses and any pending cleanup above.")
        st.dataframe(pl.DataFrame(batch_results), hide_index=True)
    mode = st.radio("Deletion mode", ["Single series", "Batch tickers", "Processed pipelines"],
                    horizontal=True, key="delete-mode")
    if st.session_state.get("delete-previous-mode") != mode:
        _clear_preview()
        st.session_state.pop("delete-batch-plan", None)
        st.session_state["delete-previous-mode"] = mode
    if mode == "Processed pipelines":
        layer = "processed"
    else:
        layer = st.radio("Delete from layer", ["raw", "processed"], horizontal=True, key="delete-layer")
    items = pipeline.list_datasets(DataQuery(layer=layer, include_history=True))
    if not items:
        _clear_preview()
        st.session_state.pop("delete-batch-plan", None)
        st.info(f"No local {layer} datasets are available to delete.")
        return
    provider = st.selectbox("Provider", sorted({item.request.provider for item in items}), key="delete-provider")
    items = [item for item in items if item.request.provider == provider]
    if mode == "Processed pipelines":
        _processed_pipelines(research, items, root=root, provider=provider, pending=pending)
        return
    labels = catalog_labels(research, items)
    if mode == "Batch tickers":
        _batch_delete(pipeline, items, labels, root=root, layer=layer, provider=provider, pending=pending)
        return
    display = partial(ticker_label, labels=labels)
    symbol = st.selectbox("Ticker to delete", sorted({item.request.symbol for item in items}, key=display),
                          format_func=display, key="delete-symbol")
    items = [item for item in items if item.request.symbol == symbol]
    timeframe = st.selectbox("Timeframe", sorted({item.request.timeframe for item in items}), key="delete-timeframe")
    items = [item for item in items if item.request.timeframe == timeframe]
    pipeline_id = None
    if layer == "processed":
        pipeline_id = st.selectbox("Processor pipeline", sorted({item.pipeline_id for item in items}),
                                   key="delete-pipeline")
        items = [item for item in items if item.pipeline_id == pipeline_id]

    window = f"delete-window-{root}-{layer}-{provider}-{symbol}-{timeframe}-{pipeline_id}"
    first = min(item.first_timestamp for item in items).date()
    last = max(item.last_timestamp for item in items).date() + timedelta(days=1)
    left, right = st.columns(2)
    start_date = left.date_input("Deletion start date (UTC, inclusive)", first, key=f"{window}-start-date")
    start_time = left.time_input("Deletion start time (UTC)", time.min, key=f"{window}-start-time")
    end_date = right.date_input("Deletion end date (UTC, exclusive)", last, key=f"{window}-end-date")
    end_time = right.time_input("Deletion end time (UTC)", time.min, key=f"{window}-end-time")
    start = datetime.combine(start_date, start_time, tzinfo=UTC)
    end = datetime.combine(end_date, end_time, tzinfo=UTC)
    st.caption("The interval uses stored bar timestamps: start is inclusive and end is exclusive. "
               "Daily and longer bars use midnight-UTC session-date labels, not exchange opening times.")
    identity = (root, layer, provider, symbol, timeframe, pipeline_id, start, end)
    if st.session_state.get("delete-query") != identity:
        _clear_preview()
        st.session_state["delete-query"] = identity
    if start >= end:
        st.error("The deletion end must be later than the start.")
        return
    query = DataQuery(layer=layer, provider=provider, symbol=symbol, timeframe=timeframe,
                      pipeline_id=pipeline_id, start=start, end=end, include_history=True)
    if st.button("Preview deletion", key="delete-preview", disabled=pending):
        _clear_preview()
        st.session_state.pop("delete-recovery-notice", None)
        try:
            with st.spinner("Verifying affected files and counting selected rows…"):
                st.session_state["delete-plan"] = pipeline.plan_delete(query)
        except Exception as error:
            st.error(f"Could not prepare deletion: {type(error).__name__}: {error}")

    plan = st.session_state.get("delete-plan")
    if plan is None:
        return
    if not plan.removed_rows:
        st.info("No stored bars match this interval. Nothing will be deleted.")
        return
    st.subheader("Deletion preview")
    st.write(f"{layer} · {provider} · {display(symbol)} · {timeframe}")
    if pipeline_id:
        st.caption(f"Processor pipeline: {pipeline_id}")
    st.write(f"{start.isoformat()} ≤ timestamp < {end.isoformat()}")
    _affected_files(plan)
    st.write(f"Rows to remove: {plan.removed_rows:,} · Rows to retain: {plan.retained_rows:,}")
    st.caption(f"Affected original files: {_bytes(plan.source_bytes)}. "
               f"Estimated temporary space for surviving data: {_bytes(plan.estimated_temporary_bytes)}. "
               "The estimate is not the final compressed file size or an exact free-space guarantee.")
    st.warning("This physically deletes matching data from all revisions in this selected series. "
               "There is no undo or retained backup. Rows outside the interval remain. "
               "Saved backtest results remain available, but deleted source revisions cannot be reread.")
    _confirm_delete(pipeline, plan, pending)


def _confirm_delete(pipeline, plan, pending):
    confirmed = st.checkbox("I understand this permanently deletes the rows shown above.",
                            key=f"delete-confirm-{plan.operation_id}")
    execute = st.button("Delete permanently", type="primary", key=f"delete-execute-{plan.operation_id}",
                        disabled=not confirmed or pending)
    if execute and confirmed and not pending:
        # Consume this preview on every attempt: a failed/stale plan must never
        # remain armed after an error or after a concurrent storage change.
        _clear_preview()
        try:
            with st.spinner("Deleting previewed data and preserving any remaining rows…"):
                report = pipeline.delete(plan, confirm=plan.operation_id)
            st.session_state["delete-report"] = report
            st.rerun()
        except Exception as error:
            operation_id = getattr(error, "operation_id", None)
            if operation_id is not None:
                st.warning(f"Physical deletion is incomplete. Operation {operation_id} requires cleanup.")
                st.error(f"{type(error).__name__}: {error}")
                # Avoid hiding the original failure if a status lookup also fails.
                try:
                    report = pipeline.deletion_status(operation_id)
                    st.session_state["delete-report"] = report
                    _show_report(report)
                except Exception as status_error:
                    st.error(f"Could not read cleanup status: {status_error}")
                st.info("Refresh this page to retry pending physical cleanup.")
            else:
                st.error(f"Deletion did not complete: {type(error).__name__}: {error}. "
                         "Review the current selection and create a fresh preview before retrying.")
