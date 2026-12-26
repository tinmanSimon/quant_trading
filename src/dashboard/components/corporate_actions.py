"""Acquire and review a frozen corporate-action snapshot before processing."""

import csv
from datetime import date
from io import StringIO
import json

import streamlit as st

from dashboard.components.security_histories import master_labels, ticker_label, ticker_text
from dashboard.fetch_progress import FetchProgressDisplay
from data_pipeline.corporate_actions.cache import MassiveActionCache
from data_pipeline.corporate_actions.reference_closes import massive_reference_closes
from data_pipeline.storage import LocalDataStore
from data_pipeline.corporate_actions.providers.massive import DEFAULT_ACTION_WORKERS, MAX_ACTION_WORKERS

_PROVIDERS = {"Massive": "Massive", "Yahoo Finance (free)": "Yahoo", "Databento Reference (subscription)": "Databento"}


def action_workers(memory, key):
    workers = memory.widget(st.number_input, "Corporate-action workers", min_value=1,
                            max_value=MAX_ACTION_WORKERS, value=DEFAULT_ACTION_WORKERS,
                            step=1, key=key, help="Tickers to fetch in parallel. Use 1 for sequential requests.")
    st.caption("Completed tickers are saved as they finish. Repeat a fetch with the same reference date "
               "to resume. Other bar sizes can reuse actions if the saved dates cover the request. "
               "Refresh Massive actions downloads all selected tickers again.")
    return workers


def _fetch_controls(memory, key, bounds, context, tickers):
    from data_pipeline.corporate_actions.providers import (
        DatabentoActionProvider, MassiveActionProvider, YahooActionProvider,
    )

    event_provider = memory.widget(st.selectbox, "Corporate-action provider",
                                   options=list(_PROVIDERS), key=key + "-provider")
    first, last = context.get("action_bounds") or bounds or (date.today(), date.today())
    left, right = st.columns(2)
    start = memory.widget(left.date_input, "Action coverage start", value=first, key=key + "-start")
    reference = memory.widget(right.date_input, "Adjustment reference date", value=last, key=key + "-reference")
    st.caption("Coverage must span the selected bars through the reference date. "
               "These dates apply to the next fetch; the active snapshot below keeps its own reference date. "
               "Verified JSON imports also work offline.")
    source = _PROVIDERS[event_provider]
    refresh = False
    if source == "Massive":
        workers = action_workers(memory, key + "-workers")
        st.caption("Massive uses MASSIVE_API_KEY to retrieve splits and cash dividends. "
                   "Same-day payouts are checked against the prior session’s raw Massive 1d close. "
                   "Coverage of other corporate actions is unknown.")
        if context.get("action_bounds") and (start > first or reference < last):
            st.warning(f"For the selected batches, set Action coverage start to {first} or earlier "
                       f"and Adjustment reference date to {last} or later before fetching.")
    elif source == "Yahoo":
        st.caption("Yahoo supplies reported splits and cash dividends. Dividend factors use the previous "
                   "regular-session closing minute from your selected unadjusted 1m batches. "
                   "Other-event coverage and historical ticker identity are not verified by Yahoo.")
    else:
        st.caption("Databento requires subscriptions for Security Master, Corporate Actions and Adjustment Factors.")
    can_fetch = bool(tickers) and not context.get("local_names")
    fetch = st.button("Fetch corporate actions from " + source, key=key + "-fetch", disabled=not can_fetch)
    if source == "Massive":
        refresh = st.button("Refresh Massive actions", key=key + "-refresh", disabled=not can_fetch)
    if fetch or refresh:
        try:
            provider = context.get("provider", "")
            basis = "unadjusted" if provider.startswith("databento-") or provider == "massive" else "unknown"
            with st.spinner("Fetching corporate actions and factors for all requested tickers…"):
                if source == "Massive":
                    snapshot = MassiveActionProvider().fetch(
                        tickers, start, reference, source_basis=basis,
                        coverage_starts=context.get("coverage_starts"), workers=workers,
                        progress=FetchProgressDisplay(st).corporate_actions,
                        reference_closes=massive_reference_closes(LocalDataStore(context["data_dir"]), tickers),
                        cache=MassiveActionCache(context["data_dir"]), refresh=refresh)
                elif source == "Yahoo":
                    snapshot = YahooActionProvider().fetch(
                        tickers, start, reference, source_basis=basis,
                        reference_bars=context.get("reference_bars"),
                        coverage_starts=context.get("coverage_starts"))
                else:
                    snapshot = DatabentoActionProvider().fetch(tickers, start, reference, source_basis=basis)
            memory.values["widgets"][key] = json.dumps(snapshot.to_dict(), indent=2)
        except Exception as error:
            st.error(f"Corporate-action fetch failed: {error}")
    return source


def _display_actions(rows, labels):
    """Keep the original snapshot keys intact for processing and reimport."""
    if not labels:
        return rows
    return [{key: ticker_text(value, labels) if isinstance(value, str) and "SID_" in value else value
             for key, value in row.items() if key != "security_id"} for row in rows]


def snapshot_controls(label, value, memory, key, bounds, context):
    from data_pipeline.corporate_actions.providers import import_snapshot

    context = context or {}
    st.markdown(f"**{label}**")
    tickers = context.get("tickers", [])
    if context.get("security_master"):
        source = None
        st.caption("This history uses a saved snapshot for all ticker changes. Share conversions adjust prices "
                   "and volume. Cash and priced distributions adjust prices only. Other events appear in the report.")
    else:
        st.caption("The recipe keeps the snapshot and reference date. Processing adjusts splits and cash dividends "
                   "and reports other events. It only refreshes the snapshot on request.")
        source = _fetch_controls(memory, key, bounds, context, tickers)
    uploaded = st.file_uploader("Import verified corporate-action snapshot", type=["json"], key=key + "-upload")
    if st.button("Use imported snapshot", key=key + "-import", disabled=uploaded is None):
        try:
            snapshot = import_snapshot(uploaded.getvalue())
            memory.values["widgets"][key] = json.dumps(snapshot.to_dict(), indent=2)
        except Exception as error:
            st.error(f"Invalid snapshot: {error}")
    text = memory.values["widgets"].get(key)
    if not isinstance(text, str):
        text = json.dumps(value or {}, indent=2)
    # Don't round-trip many megabytes of editable JSON on every widget
    # interaction. Existing snapshots remain editable on explicit request.
    if "SID_" not in text and (
        len(text) <= 500_000 or st.checkbox("Edit large corporate-action snapshot", key=key + "-edit")
    ):
        text = memory.widget(st.text_area, "Corporate-action snapshot (JSON)",
                             value=text, key=key, height=220)
    else:
        st.download_button("Download corporate-action snapshot", text, "corporate_actions.json",
                           "application/json", key=key + "-download", on_click="ignore")
    try:
        snapshot = import_snapshot(text)
    except Exception as error:
        raise ValueError(f"Load a valid corporate-action snapshot: {error}") from error
    st.caption(f"Source: {snapshot.source} · Reference date: {snapshot.reference_date} · "
               f"Snapshot: {snapshot.checksum[:12]}")
    labels = {}
    if snapshot.security_master:
        st.caption(f"Ticker history · security master {snapshot.security_master[:12]}")
        master = context.get("master")
        if master and master.checksum == snapshot.security_master:
            labels = master_labels(master, (item.symbol for item in snapshot.coverage))
        else:
            labels = {item.symbol: ticker_label(item.symbol) for item in snapshot.coverage}
    if tickers and snapshot.security_master != context.get("security_master"):
        raise ValueError("This snapshot uses a different security history. Load the snapshot for the selected inputs.")
    if (source == "Massive" and snapshot.source == "massive" and not snapshot.security_master
            and any(item.status == "complete" for item in snapshot.coverage)):
        if st.button("Reuse this snapshot for other bar sizes", key=key + "-seed",
                     help="For trusted older snapshots only. New fetches already save completed tickers "
                          "automatically. This keeps newer cached results and makes no network requests."):
            try:
                saved = MassiveActionCache(context["data_dir"]).seed(snapshot)
                st.success(f"Saved {saved:,} completed tickers to the local action cache.")
            except Exception as error:
                st.error(f"Could not cache this snapshot: {error}")
    missing = set(tickers).difference(item.symbol for item in snapshot.coverage)
    if missing:
        st.warning(f"The current snapshot is missing {len(missing):,} of {len(tickers):,} selected tickers. "
                   "Choose or import a snapshot covering the selection.")
    data = snapshot.to_dict()
    st.dataframe(_display_actions(data["coverage"], labels), hide_index=True)
    failures = [item for item in snapshot.coverage if item.status != "complete"]
    if len(failures) > 10:
        st.warning(f"{len(failures):,} tickers have incomplete coverage. See the coverage table for details.")
    else:
        for coverage in failures:
            st.warning(f"{ticker_label(coverage.symbol, labels)}: {ticker_text(coverage.details, labels)}")
    if snapshot.events and (len(snapshot.events) <= 1_000 or st.checkbox(
            f"Show all {len(snapshot.events):,} corporate actions", key=key + "-show-events")):
        st.dataframe(_display_actions(data["events"], labels), hide_index=True)
    return data


def render_other_events(rows, *, key, labels=None):
    st.subheader("Other corporate actions")
    st.caption("These events are reported without automatic adjustment. Coverage is shown for every requested ticker.")
    st.dataframe(_display_actions(rows, labels), hide_index=True)
    stream = StringIO()
    fields = list(dict.fromkeys(field for row in rows for field in row))
    if fields:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    left, right = st.columns(2)
    left.download_button("Download other events CSV", stream.getvalue(), "other_corporate_actions.csv",
                         "text/csv", key=key + "-csv")
    right.download_button("Download other events JSON", json.dumps(rows, indent=2), "other_corporate_actions.json",
                          "application/json", key=key + "-json")
