"""Browse verified local bars and apply research analyses."""

from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from hashlib import sha256
from pathlib import Path
import json

import polars as pl
import streamlit as st

from data_pipeline import DataQuery
from data_pipeline.security_master import is_security_id
from data_pipeline.storage.recipes import compact_metadata, recipe_session
from dashboard.backtest_tables import catalog_revision
from dashboard.charts import bar_table, dated_bar_symbols
from dashboard.charts.cache import BoundedChartCache
from dashboard.charts.component import render_series_chart
from dashboard.components.listing_status import listing_dates
from dashboard.components.security_histories import (
    catalog_labels, master_for_items, master_periods, period_labels, selected_master, show_periods, ticker_label,
)
from dashboard.components.source_controls import _date_fields, _provider_choice
from dashboard.pages.processing import pipeline_label, processing_memory
from dashboard.market_data.analysis_controls import render_logic_controls
from dashboard.market_data.display_controls import render_logic_display_controls
from dashboard.market_data.results import render_logic_results
from dashboard.market_data.navigation import analysis_events
from dashboard.market_data.chart_view import render_chart_view
from dashboard.state.market_time import timezone_selector
from dashboard.state.simulation import scoped_download
from dashboard.state.workspace import market_memory
from research.analysis import LogicContext
from research.analysis.core.omissions import omission_metadata
from research import Research


# A running tab can retain menus from before ticker labels replaced security IDs.
_MENU_VERSION = 2


def _metadata_rows(items, label):
    return [{
        "symbol": label, "provider": item.request.provider,
        "timeframe": item.request.timeframe, "layer": item.layer,
        "first_bar_utc": item.first_timestamp.isoformat(),
        "last_bar_utc": item.last_timestamp.isoformat(), "rows": item.row_count,
        "active": item.active, "dataset_id": item.dataset_id,
        "pipeline_id": item.pipeline_id,
    } for item in items]


def _quality(items, start, end, *, present_timestamps=(), show_details=True, ui=st,
             quality_metadata=None):
    """Show recorded omissions without treating old metadata as proof of completeness."""
    st = ui
    omitted = []
    processed = []
    unknown = []
    present = set(present_timestamps)
    for item in items:
        quality = getattr(item, "quality", None)
        if quality is None or quality.status == "unknown":
            unknown.append(item.dataset_id)
        if quality is None:
            continue
        if getattr(item, "layer", "raw") == "processed":
            processed.extend((bar, item.dataset_id) for bar in quality.omitted_bars)
            continue
        for bar in quality.omitted_bars:
            if start <= bar.timestamp < end:
                omitted.append((bar, item.dataset_id))
    if omitted:
        absent = {bar.timestamp for bar, _ in omitted if bar.timestamp not in present}
        restored = {bar.timestamp for bar, _ in omitted if bar.timestamp in present}
        if absent:
            st.warning(f"{len(absent)} recorded omitted bars are still absent in this window.")
        if restored:
            st.info(f"{len(restored)} previously omitted bars are present in the selected data. Their omission records are historical.")
        if show_details:
            st.dataframe(pl.DataFrame([{
                "timestamp_utc": bar.timestamp, "reason": bar.reason, "dataset_id": dataset_id,
                "current_state": "present in selected data" if bar.timestamp in present else "absent from selected data",
            } for bar, dataset_id in omitted]), hide_index=True)
    if processed:
        # Parent timestamps and resampled output labels are different domains.
        # Only verified raw parent contents can establish a historical repair.
        unresolved = ({stamp for source in quality_metadata.get("processed_omission_sources", [])
                       for stamp in source["omitted_bar_timestamps"]}
                      if quality_metadata is not None else
                      {bar.timestamp.isoformat() for bar, _ in processed})
        if unresolved:
            st.warning(f"Processed data has {len(unresolved)} unresolved omitted raw-input bars. "
                       "Flat analysis is unavailable until those source omissions are resolved.")
        else:
            st.info("Previously omitted source bars are present in the verified raw parents. "
                    "Their omission records are historical.")
        if show_details:
            st.dataframe(pl.DataFrame([{
                "raw_timestamp_utc": bar.timestamp, "reason": bar.reason, "dataset_id": dataset_id,
                "current_state": ("unresolved in raw inputs" if bar.timestamp.isoformat() in unresolved
                                  else "present in verified raw inputs"),
            } for bar, dataset_id in processed]), hide_index=True)
    if unknown:
        st.caption(f"Omission history is unavailable for {len(unknown)} selected revision(s).",
                   help="Valid stored values and first/last bounds do not establish complete coverage.")
    elif not omitted and not processed:
        st.caption("No ingestion omissions were recorded in this window.",
                   help="Backtest preflight checks expected bar coverage separately.")
    return sorted({bar.timestamp for bar, _ in omitted if bar.timestamp not in present})


def _chart_csv(pipeline, query, dataset_id=None):
    """Read and verify again at download time, including after storage changes."""
    frame = pipeline.read(query) if dataset_id is None else pipeline.read_dataset(dataset_id)
    timestamp = pl.col("timestamp").cast(pl.Datetime("us", "UTC"))
    if query.start is not None:
        frame = frame.filter(timestamp >= pl.lit(query.start, dtype=pl.Datetime("us", "UTC")))
    if query.end is not None:
        frame = frame.filter(timestamp < pl.lit(query.end, dtype=pl.Datetime("us", "UTC")))
    if not frame.is_empty() and is_security_id(query.symbol):
        if hasattr(pipeline, "ticker_periods"):
            periods = pipeline.ticker_periods([query.symbol])
        else:
            items = [pipeline.get_metadata(dataset_id)] if dataset_id else pipeline.list_datasets(query)
            master = master_for_items(pipeline, items)
            periods = master_periods(master, [query.symbol]) if master else {}
        frame = dated_bar_symbols(frame, timeframe=query.timeframe, periods=periods.get(query.symbol, ()))
    return frame.write_csv()


def _data_page(research: Research, **render_options):
    scope = str(Path(research.pipeline.store.data_dir).resolve())
    if simulation := getattr(research, "simulation", None):
        scope += f":simulation:{simulation.run_id}"
    memory = market_memory(scope)
    try:
        # Share verified recipe bytes between menu discovery and the chart read
        # for this rerun only. Each lookup still checks the file signature.
        with recipe_session():
            _render_data_page(research, memory, **render_options)
    finally:
        memory.save()
        if memory.warning:
            st.warning(memory.warning)


def _ticker_picker(field, memory, symbols, *, select_first, labels=None):
    received = st.session_state.get("screen-market-tickers", ())
    pinned = list(dict.fromkeys(ticker for ticker in received if ticker in symbols))

    def display(symbol):
        return ticker_label(symbol, labels)

    options = pinned + sorted(symbols.difference(pinned), key=display)
    if select_first and pinned:
        # The dropdown opens scrolled to the current option, even on a new list.
        memory.values["widgets"]["browse-symbol"] = pinned[0]
    help_text = "Type in the dropdown to search all tickers from the selected provider."
    if received:
        if not pinned:
            st.caption("None of the tickers from screening are available for this source.")
        # Streamlit virtualizes and filters rows, but keeps each option's original
        # zero-based data-key. Keep the badge out of the searchable ticker text.
        keys = ",".join(f'[data-key="{i}"]' for i in range(len(pinned)))
        st.html(f"""
            <style>
            .st-key-browse-ticker-heading {{ padding-bottom: .125rem; }}
            .st-key-browse-ticker-heading p {{ font-size: .875rem; }}
            .st-key-browse-clear-highlights button {{ min-height: 1.5rem; padding: 0 .375rem; }}
            .st-key-browse-clear-highlights button p {{ font-size: .75rem; }}
            [role="listbox"][aria-label="Ticker"] [role="option"]:is({keys}) [data-item-hl] {{
                background-image: linear-gradient(#14b8a624, #14b8a624);
                font-weight: 600;
                &::after {{
                    content: "from screening";
                    margin-left: auto;
                    padding: .125rem .5rem;
                    border-radius: 1rem;
                    background: #0f766e;
                    color: white;
                    font-size: .75rem;
                    font-weight: 500;
                }}
            }}
            </style>
        """)
        field = field.container(gap=None)
        with field.container(key="browse-ticker-heading", horizontal=True, horizontal_alignment="distribute",
                             vertical_alignment="center", gap="xsmall"):
            st.markdown("Ticker", help=help_text, width="content")
            st.button("Remove ticker highlight", key="browse-clear-highlights",
                      on_click=st.session_state.pop, args=("screen-market-tickers", None))
    return memory.widget(field.selectbox, "Ticker", options=options, key="browse-symbol",
                         format_func=display,
                         label_visibility="collapsed" if received else "visible",
                         help=None if received else help_text)


def _ticker_catalog(research, query, revision):
    """Keep only the picker options, never the entire layer's processing recipes."""
    key = (_MENU_VERSION, revision, query)
    if revision is None:
        items = research.pipeline.choices()
    else:
        cached = st.session_state.get("market-ticker-catalog")
        if cached and cached[0] == key:
            return cached[1]
        items = research.pipeline.list_datasets(query)

    providers = defaultdict(list)
    for item in items:
        providers[item.request.provider].append(item)
    catalog = {provider: ({item.request.symbol for item in group}, catalog_labels(research, group))
               for provider, group in providers.items()}
    if revision is not None and catalog:
        st.session_state["market-ticker-catalog"] = (key, catalog)
    return catalog


def _series_picker(field, research, memory, query, revision):
    """Keep the last processed ticker's menu without retaining its recipes."""
    key = None
    if query.layer == "processed" and revision is not None:
        # A saved recipe can be renamed without publishing any new data.
        recipes = processing_memory(research).values.get("recipes", {})
        key = (_MENU_VERSION, revision, query, {pid: recipe.get("name") for pid, recipe in recipes.items()})
    cached = st.session_state.get("market-series-menu")
    if key and cached and cached[0] == key:
        labels = cached[1]
        items = None
    else:
        items = research.pipeline.list_datasets(query)
        identities = sorted({(item.request.provider, item.request.timeframe, item.pipeline_id) for item in items})
        labels = {}
        for source, timeframe, recipe in identities:
            suffix = f" · {pipeline_label(research, recipe, items)}" if recipe else ""
            labels[source, timeframe, recipe] = f"{source} · {timeframe}{suffix}"
        if key and labels:
            st.session_state["market-series-menu"] = (key, labels)

    if not labels:
        return None, []
    identity = memory.widget(field.selectbox, "Data series", options=list(labels), key="browse-series",
                             format_func=labels.get,
                             help="Choose a timeframe and processing pipeline. Intraday candles show their "
                                  "opening time. The last bar of a session can be shorter than the interval.")
    if items is None:
        # Only load the selected recipe. A ticker can have large, independent
        # adjustment snapshots for each of its other timeframes.
        items = research.pipeline.list_datasets(replace(query, timeframe=identity[1], pipeline_id=identity[2]))
    return identity, [item for item in items
                      if (item.request.provider, item.request.timeframe, item.pipeline_id) == identity]


def _market_controls(research, memory, simulation):
    help_text = (
        "Drag or scroll to zoom, use the navigator to pan, and double-click to reset. "
        "Charts open on the latest 50 bars. Prices and volume scale to the visible bars. "
        "Missing periods are compressed. Zoom out for summaries grouped by New York trading dates. "
        "Zoom in for more detail on sampled overlays."
    )
    if simulation:
        help_text += " Charts, indicators and exports use only bars closed by the simulation clock."
    with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
        st.subheader("Market data", help=help_text, anchor=False, width="content")
        sources = st.popover("Source & revisions", icon=":material/database:", key="browse-sources")
    layer_field, ticker_field, series_field = st.columns(3)
    if request := st.session_state.pop("screen-market-request", None):
        tickers, screen_layer, screen_provider = request
        st.session_state["screen-market-tickers"] = tickers
        memory.values["widgets"].update({"browse-layer": screen_layer, "browse-provider": screen_provider})
    layer = memory.widget(layer_field.radio, "Layer", options=[simulation.layer] if simulation else ["raw", "processed"],
                          horizontal=True, key="browse-layer",
                          help="Raw bars come from the provider. Processed bars use a saved pipeline.")
    # Simulation visibility follows the clock, independent of catalog writes.
    revision = None if simulation else catalog_revision(research)
    include_history = not simulation and memory.widget(
        sources.checkbox, "Include historical revisions", key="browse-history")
    selection = DataQuery(layer=layer, include_history=include_history)
    catalog = _ticker_catalog(research, selection, revision)
    if not catalog:
        st.info("No bars have closed yet. Advance time in the sidebar." if simulation else
                "No matching local datasets. Open Fetch to download your first batch.")
        return
    with sources:
        provider = _provider_choice(catalog, key="browse-provider", memory=memory)
    if request and provider != screen_provider:
        st.warning(f"The screening provider {screen_provider} is unavailable. Showing {provider} data instead.")
    symbols, labels = catalog[provider]
    symbol = _ticker_picker(ticker_field, memory, symbols, select_first=bool(request), labels=labels)
    identity, matching = _series_picker(series_field, research, memory,
                                        replace(selection, provider=provider, symbol=symbol), revision)
    if not matching:
        st.info("This ticker is no longer available. Choose another ticker.")
        return
    mode = memory.widget(sources.radio, "Read", options=["Active batches together", "One exact revision"],
                         key="browse-read")
    dataset_id = None
    if mode == "One exact revision":
        labels = {item.dataset_id: f"{item.dataset_id[:12]} · {item.first_timestamp.date()} to "
                  f"{item.last_timestamp.date()} · {'active' if item.active else 'historical'}" for item in matching}
        dataset_id = memory.widget(sources.selectbox, "Revision", options=list(labels), key="browse-revision",
                                   format_func=labels.get)
        selected = [item for item in matching if item.dataset_id == dataset_id]
    else:
        selected = [item for item in matching if item.active]
        if not selected:
            st.info("No active revisions. Open Source & revisions and choose One exact revision.")
            return
    lower = min(item.first_timestamp for item in selected)
    upper = max(item.last_timestamp for item in selected)
    window_key = f"browse-{symbol}-{identity}-{mode}-{dataset_id or 'active'}"
    left, middle, right = st.columns(3)
    start, end = _date_fields(window_key, first=lower.date(), last=(upper + timedelta(days=1)).date(), memory=memory,
                              cutoff=simulation.now if simulation else None, columns=(left, middle))
    with right:
        timezone = timezone_selector("Display timezone", key="browse-timezone",
                                     memory=None if simulation else memory)
    if start >= end:
        st.error("The end must be later than the start.")
        return
    query = DataQuery(layer=layer, provider=identity[0], symbol=symbol, timeframe=identity[1],
                      pipeline_id=identity[2] or None, start=start, end=end)
    periods = {}
    if master := selected_master(research, selected):
        periods = master_periods(master, [symbol])
        show_periods(research, master, [symbol])
    elif simulation and is_security_id(symbol):
        periods = research.pipeline.ticker_periods([symbol])
    elif dates := listing_dates(research, selected).get(symbol):
        delisted, otc = dates
        st.caption(" · ".join(label for label in (
            f"Delisted on {delisted}" if delisted else "", f"First known OTC date {otc}" if otc else ""
        ) if label))
    label = ticker_label(symbol, period_labels([symbol], periods))
    return query, selected, dataset_id, window_key, timezone, label, periods.get(symbol, ())


def _render_data_page(research: Research, memory, *, render_chart=render_series_chart,
                      csv_export=_chart_csv, table_factory=bar_table):
    simulation = getattr(research, "simulation", None)
    # Reserve most of the first screen for candles, volume and indicator panels.
    st.html("""
        <style>
        [data-testid="stMainBlockContainer"]:has(.st-key-market-toolbar) {
            padding-top: 4rem;
            padding-inline: clamp(1rem, 3vw, 3.5rem);
        }
        </style>
    """)
    with st.container(key="market-toolbar", gap="xsmall"):
        controls = _market_controls(research, memory, simulation)
    if not controls:
        return
    query, selected, dataset_id, window_key, timezone, label, periods = controls
    timeframe, start, end = query.timeframe, query.start, query.end
    upper = max(item.last_timestamp for item in selected)
    # Controls below the plot still supply the overlays for this same render.
    plot = st.container(key="market-plot", gap=None)
    # A verified pipeline fingerprint covers the whole recipe, which may contain
    # tens of MB of corporate actions. Keep the simulation's projected metadata.
    revisions = sorted(selected, key=lambda item: item.dataset_id)
    metadata_json = tuple(item.to_json() if simulation else compact_metadata(item) for item in revisions)
    quality_metadata = omission_metadata([json.loads(value) for value in metadata_json], pipeline=research.pipeline)
    omitted = [bar.timestamp for item in selected if item.quality is not None and item.layer == "raw"
               for bar in item.quality.omitted_bars if start <= bar.timestamp < end]
    cache = st.session_state.get("market-chart-cache")
    if not isinstance(cache, BoundedChartCache):
        cache = BoundedChartCache()
        st.session_state["market-chart-cache"] = cache
    session_timezone = "America/New_York"
    series = cache.load(research.pipeline, query, dataset_id=dataset_id, timeframe=timeframe,
                        session_timezone=session_timezone, omitted_timestamps=omitted, include_support=True)
    metadata = memory.widget(st.expander, "Dataset metadata", key="browse-metadata-open")
    with metadata:
        st.dataframe(pl.DataFrame(_metadata_rows(selected, label)), hide_index=True)
    has_omissions = bool(omitted) or any(item.layer == "processed" and item.quality and item.quality.omitted_bars
                                         for item in selected)
    details = has_omissions and memory.widget(
        st.checkbox, "Show omission details", key="browse-omission-details",
        help="Hover over missing-bar markers for timestamps. Processed data inherits omissions from its "
             "raw inputs. Output timestamps alone cannot verify that missing inputs were restored.")
    # Keep known gaps visible even with the metadata collapsed.
    _quality(selected, start, end, present_timestamps=series.timestamps if series else (),
             show_details=details, quality_metadata=quality_metadata, ui=st if has_omissions else metadata)
    if series is None:
        plot.info("No saved bars fall inside this window.")
        return
    source = (str(research.pipeline.store.data_dir), query, dataset_id, metadata_json)
    logic_identity = chart_source = source
    logic_options = {}
    following_clock = simulation is not None and (end == simulation.now or end.date() > upper.date())
    follow_id = None
    if simulation:
        # The run pins immutable revisions. The projected query end and creation
        # times may change every second even when no new candle has closed.
        # LogicRunner checks actual data, omissions and clock-dependent inputs.
        logic_identity = (simulation.run_id, window_key)
        logic_options = dict(simulation_clock=simulation.now, series_key=window_key, legacy_identity=source)
        chart_source = (logic_identity, series.timestamps[0], series.timestamps[-1], series.total_count, omitted)
        if following_clock:
            # One view across successive completed bars, isolated from other
            # tickers, manually shortened date windows and simulation runs.
            follow_id = sha256(repr((logic_identity, start, timezone)).encode()).hexdigest()
    elif query.layer == "processed":
        # Expand recipes only for a one-time check of a pre-fingerprint snapshot.
        logic_options["previous_source"] = lambda: (*source[:3], tuple(item.to_json() for item in revisions))
    chart_id = sha256(repr((*chart_source, timezone, session_timezone)).encode()).hexdigest()
    rebased = simulation and any(item.adjustment_json for item in selected)
    bar_kind = "simulation" if rebased else "original"
    # Calendar start/end selectors filter session labels, not UTC completion
    # instants. Intraday bounds are instants and also limit the completion cutoff.
    cutoff = simulation.now if simulation else datetime.now(UTC)
    if not following_clock and not timeframe.endswith(("d", "wk", "mo")):
        cutoff = min(cutoff, end)
    context = LogicContext(frame=series.frame, timeframe=timeframe, identity=logic_identity,
                           cutoff=cutoff, session_timezone=session_timezone, support_frame=series.support_frame,
                           metadata=quality_metadata,
                           completed_at_source=bool(simulation and cutoff == simulation.now))
    # A stable container prevents conditional controls from moving the chart's
    # Streamlit element path, unmounting it, and losing browser-local navigation.
    with st.container():
        applied = render_logic_controls(context, memory, **logic_options)
    with st.container():
        displayed = render_logic_display_controls(applied, memory)
    overlays = displayed.overlays if displayed is not None else []
    # Overlay changes have their own sequence. Browser navigation requests keep
    # their sequence and range even when applied logic changes.
    # A new calculation can keep identical chart layers but replace findings.
    # Advance the revision too, so the browser clears an obsolete selection
    # and rejects delayed commands from the preceding analysis result.
    signature = repr((chart_id, overlays, applied.source_key if applied else None,
                      applied.keys if applied else {}))
    if st.session_state.get("chart-logic-overlay-signature") != signature:
        st.session_state["chart-logic-overlay-signature"] = signature
        st.session_state["chart-logic-overlay-revision"] = st.session_state.get("chart-logic-overlay-revision", 0) + 1
    with plot:
        render_chart_view(series, applied=applied, event_data=analysis_events(applied, series),
                          chart_id=chart_id, timeframe=timeframe, timezone=timezone,
                          title=f"{label} · {timeframe}", overlays=overlays, memory=memory,
                          overlay_revision=st.session_state.get("chart-logic-overlay-revision", 0),
                          render_chart=render_chart, follow_id=follow_id)
    render_logic_results(displayed, memory=memory)
    bar_help = ("Prices and volume in this table and CSV use fixed units from the simulation start."
                if rebased else "View individual stored bars without display grouping.")
    if memory.widget(st.checkbox, f"Show {bar_kind} bars", key="browse-show-original-bars", help=bar_help):
        pages = (series.total_count + 499) // 500
        page = memory.widget(st.number_input, f"{bar_kind.title()} bar page", min_value=1, max_value=pages, value=pages,
                               step=1, key=f"browse-original-page-{chart_id}")
        first_row = (page - 1) * 500
        frame = series.frame.slice(first_row, 500)
        frame = dated_bar_symbols(frame, timeframe=timeframe, periods=periods)
        st.caption(f"{bar_kind.title()} rows {first_row + 1:,}–{first_row + frame.height:,} of {series.total_count:,}.")
        st.dataframe(table_factory(frame, timeframe=timeframe, timezone=timezone), hide_index=True,
                     column_config={column: st.column_config.NumberColumn(format="plain")
                                    for column in ("open", "high", "low", "close", "volume")})
    st.download_button(f"Download {bar_kind} bars in selected date range as CSV",
                       data=scoped_download(partial(csv_export, research.pipeline, query, dataset_id)),
                       file_name=f"{label.replace(' → ', '-')}-{timeframe}.csv", mime="text/csv",
                       key=f"browse-csv-{chart_id}", on_click="ignore")
