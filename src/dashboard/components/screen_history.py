"""Reopen stored decisions without executing the Python files that produced them."""

from datetime import UTC, datetime, time, timedelta
from hashlib import sha256
from time import perf_counter

import polars as pl
import streamlit as st

from dashboard.components.screen_tickers import named_frame, screen_tickers
from dashboard.state.market_time import local_stamp
from research import load_screens
from research.files import sources_changed
from research.screening import track


def _backtest(request):
    st.session_state["screen-backtest-request"] = request
    st.session_state["dashboard-page"] = "Backtest"


def backtest_button(screen_id, alpha_file, screen_file, fingerprints, prefix):
    request = dict(screen_id=screen_id, alpha_file=alpha_file, screen_file=screen_file, fingerprints=fingerprints)
    st.button("Use in Backtest", key=f"screen-{prefix}-backtest", on_click=_backtest, args=(request,),
              help="Use the screen definition to select eligible tickers at each strategy decision.")


def _send_to_market(tickers, layer, provider):
    if not tickers:
        return
    st.session_state["screen-market-request"] = tickers, layer, provider
    st.session_state["dashboard-page"] = "Market data"


@st.fragment
def selectable_report(display, symbols, source, prefix, decision):
    """Keep row selection local to the displayed decision, even during an active refresh."""
    toolbar = st.container(horizontal=True, vertical_alignment="center")
    selected = ()
    if symbols:
        # A row index must never carry over to another filter, revision or universe.
        revision = sha256(repr((decision, symbols)).encode()).hexdigest()[:20]
        event = st.dataframe(display, hide_index=True, width="stretch", on_select="rerun",
                             selection_mode="multi-row", key=f"{prefix}-rows-{revision}")
        # Streamlit returns original row positions in *visible* order, including
        # Shift-click ranges and the header checkbox. Keep that order intact.
        selected = tuple(symbols[i] for i in event.selection.rows if type(i) is int and 0 <= i < len(symbols))
    else:
        st.caption("No tickers in this group.")
    with toolbar:
        clicked = st.button("Send to Market data", key=f"{prefix}-market", disabled=not selected,
                            on_click=_send_to_market, args=(selected, source["layer"], source["provider"]),
                            help="Replace the highlights with the selected tickers in the order shown.")
        if symbols:
            st.caption(f"**{len(selected):,} of {len(symbols):,} selected** · Shift-click for a range. "
                       "The header checkbox selects all. Sorting clears the selection.")
    if clicked:
        st.rerun()  # Navigate outside this fragment.


def _show_saved(history_id):
    st.session_state["screen-view"] = "History"
    st.session_state["screen-history-selection"] = history_id


def _run(research, ids, files, options, start, end, *, rebuild=False):
    progress = st.progress(0, text="Preparing verified feeds…")
    began = perf_counter()

    def update(event):
        if event.total:
            progress.progress(event.completed / event.total, text=f"{event.completed:,} of {event.total:,} decisions")

    try:
        catalogs = {}
        plans = []
        for key in ids:
            spec = files[key]
            pair = spec["alpha_file"], spec["screen_file"]
            if pair not in catalogs:
                catalogs[pair] = load_screens(*pair, expected_fingerprints=spec["fingerprints"])
            plans.append(catalogs[pair].resolve(key))
        history = research.screen_history(plans, start=start, end=end, **options, progress=update, rebuild=rebuild)
    finally:
        progress.empty()
    stats = history.stats
    st.success(f"{stats['history_written']:,} new decisions · {stats['reused_decisions']:,} reused · "
               f"{stats['loaded_bars']:,} price rows loaded · {perf_counter() - began:.2f} s")
    return history.history_id


def _dates(prefix, earliest, cutoff):
    if earliest.date() == cutoff.date():
        st.caption("Includes all completed decisions since the simulation started.")
        return earliest, cutoff
    left, right = st.columns(2)
    start = left.date_input("From (UTC)", value=max(earliest.date(), cutoff.date() - timedelta(days=30)),
                            min_value=earliest.date(), max_value=cutoff.date(), key=prefix + "from")
    end = right.date_input("Through (UTC)", value=cutoff.date(), min_value=earliest.date(),
                           max_value=cutoff.date(), key=prefix + "to")
    return max(earliest, datetime.combine(start, time.min, UTC)), min(cutoff, datetime.combine(end, time.max, UTC))


def study_controls(research, selection):
    sim = getattr(research, "simulation", None)
    cutoff = selection.options["as_of"] or datetime.now(UTC)
    earliest = sim.start if sim else datetime(1900, 1, 1, tzinfo=UTC)
    with st.expander("Historical screening"):
        st.caption("Save every completed decision for the current selection. Keep the start date and move "
                   "the end forward to extend the study. A changed definition creates a new history.")
        start, end = _dates("screen-study-", earliest, cutoff)
        if st.button("Run historical screening", key="screen-study-run"):
            files = dict.fromkeys(selection.ids, dict(alpha_file=selection.alpha_file, screen_file=selection.screen_file,
                                                      fingerprints=selection.fingerprints))
            try:
                options = {k: v for k, v in selection.options.items() if k != "as_of"}
                key = _run(research, selection.ids, files, options, start, end)
                st.button("Open history", key="screen-study-open", on_click=_show_saved, args=(key,))
            except Exception as error:
                st.error(f"Could not run historical screening. {error}")


def _label(info):
    meta = info["metadata"]
    label = "Study" if meta["kind"] == "study" else "Recorded"
    dates = f"{info['start']:%Y-%m-%d} – {info['end']:%Y-%m-%d}" if info["start"] else "No closes"
    return (f"{label} · {', '.join(meta['timeframes'])} · {meta['provider']} {meta['layer']} · "
            f"{dates} · {info['history_id'][:8]}")


def _download(label, frame, prefix):
    st.download_button(label, frame.write_csv(), file_name=f"{prefix}.csv", mime="text/csv", key=prefix,
                       on_click="ignore")


def _manage(research, info, history, names):
    meta, uid = info["metadata"], info["history_id"]
    with st.expander("Definition and history settings"):
        st.caption(f"{len(meta['tickers']):,} tickers · {meta['research_mode']} · {meta['definition'][:12]}")
        for key, spec in meta["files"].items():
            st.text(f"{key} · v{spec['version']} · {spec['alpha_file']} · {spec['screen_file']}")
        labels = names.labels(meta["tickers"], info["end"], since=info["start"])
        st.text(", ".join(labels.get(s, s) for s in meta["tickers"]))
        if meta["pipeline_ids"]:
            st.json(meta["pipeline_ids"])
        if meta["kind"] == "study":
            st.caption("Resuming or rebuilding runs the saved Python definitions after checking their fingerprints.")
            through = meta["through"]
            cutoff = history.limit
            changed = any(sources_changed(s["fingerprints"]) for s in meta["files"].values())
            if changed:
                st.warning("The saved files changed. Review them in Current and start a new study.")
            elif through <= cutoff:
                day = st.date_input("Extend through (UTC)", value=cutoff.date(), min_value=through.date(),
                                    max_value=cutoff.date(), key=f"extend-{uid}")
                rebuild = st.checkbox("Recheck the entire range", key=f"rebuild-{uid}")
                if st.button("Resume historical calculation", key=f"resume-{uid}"):
                    options = {k: meta[k] for k in ("tickers", "provider", "layer", "pipeline_ids", "research_mode")}
                    end = min(cutoff, datetime.combine(day, time.max, UTC))
                    _run(research, meta["timeframes"], meta["files"], options, meta["requested_start"], end,
                         rebuild=rebuild)
        confirm = st.checkbox("Delete all decisions and revisions in this history", key=f"confirm-{uid}")
        if st.button("Delete saved history", disabled=not confirm, key=f"delete-{uid}"):
            history.delete()
            st.rerun()


def _inspect(history, info, prefix, names, *, archived=False):
    from dashboard.pages.screening import _details

    uid = info["history_id"]
    meta = info["metadata"]
    if not info["decisions"]:
        st.info("No completed screen decisions in this range.")
        return
    screen = st.selectbox("Saved screen", list(meta["timeframes"]), key=f"{prefix}-id-{uid}")
    rows = history.decisions.filter(pl.col("screen_id") == screen)
    if rows.is_empty():
        st.info("No completed decisions for this screen.")
        return
    first, last = rows["closed_at"].min(), rows["closed_at"].max()
    day = st.date_input("Decision dates (UTC)", value=(first.date(), last.date()), min_value=first.date(),
                        max_value=last.date(), key=f"{prefix}-days-{uid}-{screen}-{last.date()}")
    if len(day) != 2:
        return
    dates = pl.col("closed_at").dt.date().is_between(*day)
    rows = rows.filter(dates)
    if rows.is_empty():
        st.info("No completed decisions in this date range.")
        return
    events = history.events.filter((pl.col("screen_id") == screen) & dates)
    episodes = history.episodes.filter(pl.col("screen_id") == screen)
    a, b, c, d = st.columns(4)
    a.metric("Decisions", f"{rows.height:,}")
    b.metric("Entries", f"{rows['entered'].sum():,}")
    c.metric("Exits", f"{rows['exited'].sum():,}")
    d.metric("Matched at last close", f"{rows['matched'][-1]:,}")
    if rows.height > 1:
        st.line_chart(rows, x="closed_at", y=["matched", "entered", "exited"], height=220)
    st.caption("Observed decisions were captured on refresh. Replay includes reconstructed intermediate closes. "
               "The first observation for each ticker is a baseline.")
    st.dataframe(rows, hide_index=True, width="stretch")
    ticker, change = st.columns(2)
    symbols = events["ticker"].unique().to_list()
    labels = names.labels(symbols, rows["closed_at"].max(), since=rows["closed_at"].min())
    display = labels.get if labels else str
    ticker = ticker.selectbox("History ticker", sorted(symbols, key=display), index=None, format_func=display,
                              placeholder="All tickers", key=f"{prefix}-ticker-{uid}")
    selected = change.multiselect("Changes", sorted(events["change"].unique()), key=f"{prefix}-changes-{uid}")
    if ticker:
        events = events.filter(pl.col("ticker") == ticker)
        episodes = episodes.filter(pl.col("ticker") == ticker)
    if selected:
        events = events.filter(pl.col("change").is_in(selected))
    named_events = names.dated(events)
    st.dataframe(named_events, hide_index=True, width="stretch")
    with st.container(horizontal=True):
        _download("Export decisions", rows, f"{prefix}-decisions-{uid}")
        _download("Export events", named_events, f"{prefix}-events-{uid}")
    with st.expander("Qualification periods across the full history"):
        named_periods = names.dated(episodes, through=last)
        st.dataframe(named_periods, hide_index=True, width="stretch")
        _download("Export periods", named_periods, f"{prefix}-episodes-{uid}")

    st.subheader("Inspect a decision")
    closes = rows["closed_at"].to_list()[::-1]
    closed = st.selectbox("Completed close", closes, format_func=local_stamp, key=f"{prefix}-close-{uid}")
    revisions = history.revisions.filter((pl.col("screen_id") == screen) & (pl.col("closed_at") == closed))
    revision = st.selectbox("Revision", sorted(revisions["revision"], reverse=True), key=f"{prefix}-revision-{uid}")
    result = history.result(screen, closed, revision=revision)
    st.caption(f"Observed through {local_stamp(result.as_of)} · {meta['timeframes'][screen]}")
    symbols = result.frame["ticker"].to_list()
    labels = names.labels(symbols, result.closed_at)
    display = named_frame(result.frame, labels)
    if archived:
        st.dataframe(display, hide_index=True, width="stretch")
    else:
        selectable_report(display, symbols, meta, prefix, (uid, screen, closed, revision))
    symbol = st.selectbox("Explain saved ticker", symbols, key=f"{prefix}-explain-{uid}-{ticker}",
                          format_func=labels.get if labels else str,
                          index=symbols.index(ticker) if ticker in symbols else 0)
    _details(track(None, result), symbol)
    if not archived:
        spec = meta["files"][screen]
        with st.container(horizontal=True):
            backtest_button(screen, spec["alpha_file"], spec["screen_file"], spec["fingerprints"], prefix)


def _performance(histories, prefix):
    st.caption("Measure price returns after a screening decision. The comparison includes tickers with a known "
               "decision and a complete outcome at that horizon. Returns exclude trading costs.")
    with st.form(f"{prefix}-settings"):
        a, b, c = st.columns(3)
        horizons = a.text_input("Horizons", value="1, 5, 20", key=f"{prefix}-horizons")
        unit = b.selectbox("Horizon unit", ["sessions", "bars"], key=f"{prefix}-unit")
        entry = c.selectbox("Entry price", ["close", "next_open"], format_func={
            "close": "Decision close", "next_open": "Next bar open"}.get, key=f"{prefix}-entry")
        left, right = st.columns(2)
        sample = left.radio("Sample", ["entered", "all"], format_func={"entered": "New entries",
                            "all": "Every match"}.get, horizontal=True, key=f"{prefix}-sample")
        grouping = right.selectbox("Breakdown", ["Screen", "Screen and ticker", "Screen and month"],
                                   key=f"{prefix}-group")
        if not st.form_submit_button("Calculate returns"):
            return
    groups = {"Screen": (), "Screen and ticker": ("ticker",), "Screen and month": ("period",)}[grouping]
    values = tuple(int(n.strip()) for n in horizons.split(","))
    rows, summaries = [], []
    for history in histories:
        report = history.performance(values, sample=sample, entry=entry, horizon_unit=unit,
                                     group_by=("screen_id", *groups))
        names = screen_tickers(history.research, history.metadata)
        labels = {}
        if "ticker" in groups:
            labels = names.labels(report.summary["ticker"], report.rows["closed_at"].max(),
                                  since=report.rows["closed_at"].min())
        for output, frame in ((rows, names.dated(report.rows)), (summaries, named_frame(report.summary, labels))):
            output.append(frame.with_columns(history=pl.lit(history.history_id[:8])))
    summary = pl.concat(summaries)
    outcomes = pl.concat(rows)
    if summary.is_empty():
        st.info("This sample contains no matching observations. Try Every match to include baseline matches.")
        return
    percentages = ["positive_rate", "mean_return", "median_return", "mean_favorable", "mean_adverse",
                   "mean_universe_return", "mean_excess_return"]
    labels = {key: key.replace("_", " ").capitalize() + " (%)" for key in percentages}
    display = summary.with_columns((pl.col(k) * 100).round(3) for k in percentages).rename(labels)
    st.dataframe(display, hide_index=True, width="stretch")
    if summary["complete"].sum():
        chart = display.with_columns(pl.concat_str(["history", "screen_id", *groups,
                                                   pl.col("horizon").cast(pl.String)], separator=" · ").alias("Series"))
        st.bar_chart(chart, x="Series", y=["Mean return (%)", "Mean universe return (%)"],
                     stack=False, height=270)
    st.caption("Pending horizons stay hidden until the clock reaches them. Missing or revised prices are "
               "excluded from return statistics. CSV return fields use fractions.")
    with st.expander("Individual outcomes"):
        st.dataframe(outcomes, hide_index=True, width="stretch")
    with st.container(horizontal=True):
        _download("Export summary", summary, f"{prefix}-summary")
        _download("Export outcomes", outcomes, f"{prefix}-outcomes")


def history_page(research, view, *, archived=False):
    try:
        infos = {item["history_id"]: item for item in research.list_screen_histories()}
        if not infos:
            st.info("Run historical screening or enable Record screening history in Current to save decisions.")
            return
        prefix = "past-" + research.simulation.run_id if archived else "screen-history"
        if view == "Compare":
            chosen = st.multiselect("Compare saved histories", list(infos), format_func=lambda key: _label(infos[key]),
                                    default=list(infos)[:2], key=f"{prefix}-compare")
            if chosen:
                st.caption("Each history uses its own dates, ticker universe and price basis.")
                _performance([research.load_screen_history(k) for k in chosen], f"{prefix}-comparison")
            return
        key = st.selectbox("Saved history", list(infos), format_func=lambda uid: _label(infos[uid]),
                           key=f"{prefix}-selection")
        info = infos[key]
        history = research.load_screen_history(key)
        if view == "History":
            names = screen_tickers(research, info["metadata"])
            if not archived:
                _manage(research, info, history, names)
            _inspect(history, history.info(), prefix, names, archived=archived)
        else:
            _performance([history], prefix)
    except Exception as error:
        st.error(f"Could not display screening history. {error}")
