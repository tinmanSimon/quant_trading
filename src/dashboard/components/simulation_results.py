"""Portfolio and execution ledgers shared by live and completed simulations."""

from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

import plotly.graph_objects as go
import polars as pl
import streamlit as st

from dashboard.backtest_tables import paged_table
from dashboard.charts import CHART_CONFIG
from dashboard.components.security_histories import period_labels, ticker_label
from dashboard.state.market_time import display_zone, local_stamp
from dashboard.state.simulation import scoped_download
from data_pipeline.exceptions import DataPipelineError
from research import ResearchError
from research.analysis.batch import BatchStore


def simulation_snapshot_caption(manifest, *, ui=st):
    """Distinguish a research run's frozen inputs from the advancing sidebar clock."""
    context = manifest.get("historic_simulation")
    if not isinstance(context, dict):
        return
    try:
        cutoff = datetime.fromisoformat(context.get("cutoff"))
    except (TypeError, ValueError):
        # Optional metadata in imported backtests must not block their reports.
        return
    if cutoff.tzinfo is not None:
        ui.caption(f"Simulation snapshot · {local_stamp(cutoff)}. Advancing time keeps these inputs fixed.")


def money(amount):
    return f"{'-' if amount < 0 else ''}${abs(amount):,.2f}"


def count_label(count, name):
    return f"{count:,} {name}{'' if count == 1 else 's'}"


def _return(pnl, initial):
    ratio = pnl / initial
    return f"{ratio:+.4%}" if 0 < abs(ratio) < 0.0001 else f"{ratio:+.2%}"


def _number(amount):
    return float(amount) if amount is not None else None


def metrics(run):
    pnl = run.equity - run.initial_cash
    with st.container(horizontal=True, horizontal_alignment="distribute"):
        for label, amount in (("Portfolio value", run.equity), ("Total P&L", pnl), ("Cash", run.cash),
                              ("Realized P&L", run.realized), ("Unrealized P&L", pnl - run.realized)):
            delta = _return(pnl, run.initial_cash) if label == "Total P&L" and pnl else None
            st.metric(label, money(amount), delta, width="content")


def growth(run):
    st.subheader("Portfolio growth")
    points = run.curve
    zone = display_zone()
    # Keep elapsed time on the x-axis. A local wall clock can repeat or even
    # run backwards during the fall DST transition.
    start = points[0].when
    seconds = int((points[-1].when - start).total_seconds())
    intervals = min(3, seconds)
    ticks = ([start + timedelta(seconds=round(seconds * i / intervals)) for i in range(intervals + 1)]
             if intervals else [start])
    color = "#128571" if run.equity >= run.initial_cash else "#D95642"
    figure = go.Figure(go.Scatter(
        x=[round(p.when.timestamp() * 1000) for p in points], y=[float(p.equity) for p in points],
        text=[local_stamp(p.when, zone) for p in points],
        customdata=[[float(p.cash), float(p.equity - run.initial_cash)] for p in points],
        mode="lines+markers" if len(points) < 60 else "lines",
        line={"color": color, "width": 2.5}, marker={"size": 6},
        hovertemplate=("%{text}<br>Equity  $%{y:,.2f}"
                       "<br>Cash  $%{customdata[0]:,.2f}<br>P&L  $%{customdata[1]:,.2f}<extra></extra>"),
    ))
    figure.add_hline(y=float(run.initial_cash), line_dash="dot", line_color="#8C99A6")
    figure.update_layout(
        height=355, margin=dict(t=38, b=12, l=12, r=12), hovermode="x",
        xaxis=dict(type="date", title=f"Simulation time ({zone.key})", showgrid=False, automargin=True,
                   tickmode="array", tickvals=[round(t.timestamp() * 1000) for t in ticks],
                   ticktext=[local_stamp(t, zone).replace(" ", "<br>", 1) for t in ticks]),
        yaxis=dict(tickprefix="$", tickformat=",.2f", zeroline=False),
    )
    if len(points) == 1:
        figure.update_yaxes(range=[float(run.initial_cash) * .99, float(run.initial_cash) * 1.01])
    st.plotly_chart(figure, key=f"simulation-growth-{run.run_id}", config=CHART_CONFIG, width="stretch")
    st.caption(f"Started with {money(run.initial_cash)} at {local_stamp(run.start, zone)}. "
               "Valuations include cash and open positions at the last observed price.")


def _order_name(order):
    return order.side.title() + (" stop-limit" if order.stop else " limit")


def _table(run, name, rows, *, empty):
    if not rows:
        st.caption(empty)
        return
    frame = pl.DataFrame(rows, infer_schema_length=None)
    key = f"simulation-{name}-{run.run_id}"
    config = {
        column: st.column_config.NumberColumn(format="$%.2f")
        for column in ("Cash", "Portfolio value", "Value", "Realized P&L", "Unrealized P&L", "P&L")
        if column in frame.columns
    }
    for column in ("Shares", "Available", "Filled shares", "Unfilled shares"):
        if column in frame.columns:
            config[column] = st.column_config.NumberColumn(format="plain")
    paged_table(st, frame, key=key, label=name.title(), column_config=config)
    st.download_button(f"Download {name} CSV", scoped_download(frame.write_csv), key=f"{key}-csv",
                       file_name=f"{name}-{run.run_id[:8]}.csv", mime="text/csv", on_click="ignore")


def simulation_tickers(research, run):
    """Stay within the pinned simulation clock, including for a finished run."""
    if run.provider != "massive":
        return {}, {}
    try:
        periods = research.pipeline.ticker_periods(run.by_symbol)
    except (DataPipelineError, ResearchError, OSError):
        periods = {}
        st.warning("Ticker history could not be verified for this simulation.")
    return period_labels(run.by_symbol, periods), periods


def ledgers(run, labels, periods):
    zone = display_zone()
    exchange = ZoneInfo("America/New_York")

    def name(symbol, when):
        if symbol in periods:
            day = when.astimezone(exchange).date()
            for start, end, ticker in periods[symbol]:
                if start <= day <= end:
                    return ticker
        return ticker_label(symbol, labels)

    st.caption(f"Times and CSV exports use {zone.key}. Realized P&L uses the average cost of the shares sold.")
    positions, trades, orders, account = st.tabs([
        f"Positions ({len(run.positions)})", f"Trades ({len(run.trades)})",
        f"Orders ({len(run.orders)})", "Account history",
    ])
    with positions:
        _table(run, "positions", [{
            "Ticker": name(s, run.now), "Shares": p.quantity, "Available": run.available_shares(s),
            "Average cost": float(p.average_cost), "Last price": float(p.mark),
            "Value": float(p.value), "Unrealized P&L": float(p.value - p.cost),
            "Price time": local_stamp(p.marked_at, zone),
        } for s, p in sorted(run.positions.items())], empty="No open positions.")
    with trades:
        _table(run, "trades", [{
            "Fill": o.fill_number, "Filled": local_stamp(o.filled_at, zone), "Ticker": name(o.symbol, o.filled_at),
            "Order": o.number,
            "Type": _order_name(o), "Shares": o.quantity, "Price": float(o.price), "Value": float(o.price * o.quantity),
            "Realized P&L": _number(o.realized), "Cash": float(o.cash_after),
        } for o in run.trades], empty="No orders have filled.")
    with orders:
        _table(run, "orders", [{
            "Order": o.number, "Ticker": name(o.symbol, o.submitted_at), "Type": _order_name(o), "Status": o.status,
            "Shares": o.quantity, "Filled shares": o.filled_quantity, "Unfilled shares": o.remaining,
            "Average fill price": _number(o.price), "Limit": float(o.limit), "Stop": _number(o.stop),
            "Submitted": local_stamp(o.submitted_at, zone), "Placed": local_stamp(o.placed_at, zone),
            "Triggered": local_stamp(o.triggered_at, zone), "Filled": local_stamp(o.filled_at, zone),
            "Cancelled": local_stamp(o.cancelled_at, zone),
        } for o in run.orders], empty="No orders submitted.")
    with account:
        _table(run, "account", [{
            "Time": local_stamp(p.when, zone), "Cash": float(p.cash), "Portfolio value": float(p.equity),
            "P&L": float(p.equity - run.initial_cash), "Return (%)": float(100 * (p.equity / run.initial_cash - 1)),
        } for p in run.curve], empty="No valuations.")


def _research_time(value, zone, timeframe=""):
    """Keep exclusive calendar date labels on their original session day."""
    if not value:
        return "—"
    instant = datetime.fromisoformat(value)
    if timeframe and timeframe.endswith(("d", "wk", "mo")) and instant.time() == time.min:
        return instant.date().isoformat()
    return local_stamp(instant, zone) if instant.tzinfo else value


def _saved_research(research):
    """Keep archived backtests and saved analyses accessible after leaving the run."""
    if not research.runs_dir.is_dir():
        return
    store = BatchStore(research.runs_dir / "analysis")
    backtests = research.list_runs()
    analyses = {m["run_id"]: m for m in store.list_runs()}
    zone = display_zone()
    labels = {}
    for r in backtests:
        end = _research_time(r["end"], zone, r["timeframe"])
        labels[r["run_id"]] = f"Backtest · {r['timeframe']} · {end} · {r['run_id'][:8]}"
    for key, manifest in analyses.items():
        request = manifest["request"]
        cutoff = _research_time(request["as_of"], zone)
        labels[key] = f"Analysis · {request['timeframe']} · {cutoff} · {key[:8]}"
    if not labels:
        return
    selected = st.selectbox("Saved research from this simulation", list(labels), format_func=labels.get,
                            index=None, key=f"simulation-research-{research.simulation.run_id}",
                            placeholder="Open a backtest or saved analysis")
    if selected in analyses:
        from dashboard.batch_analysis.results import render_run_results
        from dashboard.batch_analysis.state import analysis_memory

        render_run_results(store, analyses[selected], analysis_memory(research), pipeline=research.pipeline)
    elif selected:
        from dashboard.pages.backtest import _show_result

        _show_result(research.load_run(selected))


def history(simulator):
    st.subheader("Past simulations")
    results = simulator.history()
    if not results:
        st.caption("Finished runs will appear here with their trades, P&L and portfolio history.")
        return
    zone = display_zone()
    frame = pl.DataFrame([{
        "Run": r["run_id"][:8], "Start": local_stamp(r["start"], zone), "End": local_stamp(r["end"], zone),
        "Provider": r["provider"], "Layer": r["layer"], "Tickers": r["tickers"], "Fills": r["fills"],
        "Starting cash": float(r["initial_cash"]), "Final value": float(r["equity"]), "Total P&L": float(r["pnl"]),
        "Return": _return(r["pnl"], r["initial_cash"]),
    } for r in results])
    paged_table(st, frame, key="simulation-history-page", label="Past simulations", column_config={
        column: st.column_config.NumberColumn(format="$%.2f")
        for column in ("Starting cash", "Final value", "Total P&L")
    })
    labels = {r["run_id"]: f"{local_stamp(r['start'], zone)} · {r['provider']} · {r['layer']} · {r['run_id'][:8]}"
              for r in results}
    chosen = st.selectbox("Inspect simulation", list(labels), format_func=labels.get, key="simulation-result")
    run = simulator.result(chosen)
    research = simulator.research(run)
    labels, periods = simulation_tickers(research, run)
    with st.expander(f"Selected tickers ({len(run.by_symbol):,})"):
        st.text(", ".join(ticker_label(s, labels) for s in run.by_symbol))
    metrics(run)
    growth(run)
    ledgers(run, labels, periods)
    _saved_research(research)
    try:
        histories = research.list_screen_histories()
    except ResearchError as error:
        st.warning(f"Could not read the screening archive. {error}")
        return
    if histories:
        from .screen_history import history_page

        with st.expander("Screening history", key=f"past-screens-{chosen}", on_change="rerun") as panel:
            if panel.open:
                view = st.radio("Saved screens", ["History", "Performance", "Compare"],
                                horizontal=True, key=f"past-view-{chosen}")
                history_page(research, view, archived=True)
