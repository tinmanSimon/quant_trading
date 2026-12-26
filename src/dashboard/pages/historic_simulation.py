"""Start, trade, advance and revisit a historical paper account."""

from datetime import date, datetime, time
import re
import sqlite3

import streamlit as st

from dashboard.components.security_histories import period_labels, ticker_label, ticker_text
from dashboard.components.simulation_results import (
    count_label, growth, history, ledgers, metrics, money, simulation_tickers,
)
from dashboard.pages.screening import active_screens
from dashboard.state.market_time import display_zone, local_stamp, start_instants, timezone_selector
from dashboard.state.workspace import market_memory
from data_pipeline import DataQuery
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.security_master import is_security_id
from research.simulation import SimulationError


_ERRORS = (SimulationError, DataPipelineError, ValueError, OSError, sqlite3.Error)
_TIME = re.compile(r"(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d")


def _start_time(state):
    day, clock = state["simulation-start-date"], state["simulation-start-time"]
    if not day:
        raise SimulationError("Choose a start date.")
    if not _TIME.fullmatch(clock):
        raise SimulationError("Use a 24-hour time including seconds, for example 09:29:59.")
    zone = display_zone()
    instants = start_instants(day, time.fromisoformat(clock), zone)
    if not instants:
        raise SimulationError(f"This time does not exist in {zone.key} because the clocks move forward. "
                              "Choose another time.")
    if len(instants) == 1:
        return instants[0]
    choice = state.get("simulation-start-occurrence")
    if choice not in instants:
        raise SimulationError(f"This time occurs twice in {zone.key}. Choose which occurrence to use.")
    return choice


def _submit(simulator, run, action, pipelines=None, *, prefix="simulation", universe=None, ticker=None):
    """Commit against the version the user saw, before the next page render."""
    state = st.session_state
    try:
        if action == "start":
            simulator.start(start=_start_time(state), layer=state["simulation-layer"], provider=state["simulation-provider"],
                            pipelines=pipelines, cash=state["simulation-cash"], previous=run,
                            tickers=universe if state["simulation-all"] else state["simulation-tickers"])
            for key in ("simulation-symbol", "simulation-type", "simulation-quantity", "simulation-limit",
                        "simulation-stop", "simulation-pending", "simulation-result"):
                state.pop(key, None)
            message = "Previous simulation saved. A new account is active." if run else "Simulation started."
        elif action == "advance":
            updated = simulator.advance(run, state[f"{prefix}-step-count"], state[f"{prefix}-step-unit"])
            fills = len(updated.trades) - len(run.trades)
            message = f"Advanced to {local_stamp(updated.now)}. {count_label(fills, 'new fill')}."
        elif action == "place":
            choice = state["simulation-type"]
            symbol = state["simulation-symbol"]
            stop_limit = "stop" in choice
            stop = state["simulation-stop"] if stop_limit else None
            limit = state["simulation-limit"]
            if limit is None or stop_limit and stop is None:
                raise SimulationError("Enter both prices." if stop_limit else "Enter a limit price.")
            updated = simulator.place(run, symbol=symbol, side=choice.split()[0].lower(),
                                      quantity=state["simulation-quantity"], limit=limit, stop=stop)
            message = (f"Order #{updated.orders[-1].number} queued. It activates at the next {ticker} open. "
                       "Advance through bar close to confirm fills.")
        elif action == "cancel":
            number = state["simulation-pending"]
            updated = simulator.cancel(run, number)
            order = updated.orders[number - 1]
            message = (f"Order #{number} cancelled. Previous fills were kept." if order.filled_quantity
                       else f"Order #{number} cancelled.")
        elif action == "end":
            simulator.finish(run)
            state.pop("simulation-result", None)
            message = "Simulation saved. Normal dashboard access is restored."
        else:
            raise SimulationError("Unknown simulation action.")
    except _ERRORS as error:
        state[f"{prefix}-error"] = ticker_text(error)
    else:
        state[f"{prefix}-notice"] = message


def _feedback(prefix):
    if error := st.session_state.pop(f"{prefix}-error", None):
        st.error(error)
    if notice := st.session_state.pop(f"{prefix}-notice", None):
        st.success(notice)


def _setup(simulator, active, periods=None):
    left, right = st.columns(2)
    layer = left.radio("Layer", ["raw", "processed"], horizontal=True, key="simulation-layer")
    try:
        catalog = simulator.catalog(layer)
    except _ERRORS as error:
        st.error(f"Cannot open the local catalog. {error}")
        return
    if not catalog:
        st.info(f"No active {layer} data. Choose another layer or prepare local data before starting.")
        return
    provider = right.selectbox("Provider", sorted({r.provider for r in catalog}), key="simulation-provider")
    refs = [r for r in catalog if r.provider == provider]
    pipelines = {}
    if layer == "processed":
        for tf in sorted({r.timeframe for r in refs}):
            candidates = [r for r in refs if r.timeframe == tf]
            choices = sorted({r.pipeline_id for r in candidates})
            if len(choices) > 1:
                labels = simulator.recipe_labels(candidates)
                pipelines[tf] = st.selectbox(
                    f"Processing pipeline · {tf}", choices, key=f"simulation-pipeline-{provider}-{tf}",
                    format_func=labels.get,
                )
        refs = [r for r in refs if pipelines.get(r.timeframe, r.pipeline_id) == r.pipeline_id]
        st.caption("Prices use the selected processing pipelines. Split and dividend adjustments use "
                   "fixed units from the start of the simulation.")
    labels = {}
    universe = None
    if provider == "massive" and any(is_security_id(r.symbol) for r in refs):
        if any(not is_security_id(r.symbol) for r in refs):
            permanent = st.checkbox("Follow ticker changes", value=True, key="simulation-permanent-ids")
            refs = [r for r in refs if is_security_id(r.symbol) == permanent]
        universe = tuple(sorted({r.symbol for r in refs}))
        if active is None:
            try:
                labels = {s: label.removesuffix(f" · {s}") for s, label in simulator.setup_labels(refs).items()}
            except _ERRORS as error:
                st.error(str(error))
                return
        else:
            labels = period_labels(universe, periods)
        if labels:
            if active is None:
                st.caption("Setup shows retrospective ticker history. During replay, orders and positions "
                           "stay with the same security across name changes.")
            else:
                st.caption("Ticker names are limited to the active simulation’s selected feeds and clock.")
            if layer == "processed":
                st.caption("Some distributions use the ex-date open or close to calculate adjusted returns. "
                           "During that session, earlier intraday prices can reflect a later valuation.")

    def display(symbol):
        return ticker_label(symbol, labels)

    symbols = sorted({r.symbol for r in refs}, key=display)
    tickers, bulk = st.columns([3, 1], vertical_alignment="bottom")
    all_symbols = bulk.checkbox("All tickers", key="simulation-all")
    selected = tickers.multiselect("Tickers", symbols, disabled=all_symbols, key="simulation-tickers",
                                   format_func=display,
                                   placeholder=f"All {len(symbols):,} tickers" if all_symbols else "Search by symbol")
    selected_set = set(symbols if all_symbols else selected)
    st.caption(f"{len(selected_set):,} of {count_label(len(symbols), 'ticker')} selected. "
               "All available timeframes for these tickers will be included.")
    zone = display_zone()
    today = datetime.now(zone).date()
    earliest = min((r.first_timestamp.astimezone(zone) if r.timeframe.endswith(("h", "m"))
                    else r.first_timestamp).date() for r in refs if not selected_set or r.symbol in selected_set)
    default_day = active.now.astimezone(zone).date() if active else min(earliest, today)
    with st.form("simulation-setup", border=False):
        day, clock, initial = st.columns(3)
        start_day = day.date_input(f"Start date ({zone.key})", value=default_day,
                                   format="YYYY-MM-DD", min_value=min(earliest, date(1900, 1, 1)),
                                   max_value=today, key="simulation-start-date")
        start_clock = clock.text_input(f"Start time ({zone.key})", value="09:30:00", key="simulation-start-time",
                                       placeholder="HH:MM:SS", max_chars=8, help="24-hour time with seconds, HH:MM:SS.")
        initial.number_input("Starting cash (USD)", min_value=0.01, value=10000.0,
                             step=100.0, format="%.2f", key="simulation-cash")
        if start_day and _TIME.fullmatch(start_clock):
            instants = start_instants(start_day, time.fromisoformat(start_clock), zone)
            if len(instants) > 1:
                st.radio("Repeated start time", instants, index=None, key="simulation-start-occurrence",
                         format_func=lambda t: f"{local_stamp(t, zone)} ({t:%H:%M:%S} UTC)")
        if active:
            st.warning("Starting a new run ends the current one and cancels its open orders. "
                       "The account and trades are saved automatically.")
        st.form_submit_button("Start new simulation", key="simulation-start", type="primary",
                              disabled=not selected_set, icon=":material/play_arrow:", on_click=_submit,
                              args=(simulator, active, "start", pipelines), kwargs={"universe": universe})


def _advance_controls(simulator, run, step, unit, action, *, prefix):
    memory = market_memory(f"simulation-advance:{simulator.path}")
    memory.widget(step.number_input, "Advance by", min_value=1, value=1, step=1,
                  key=f"{prefix}-step-count", saved_key="simulation-step-count")
    memory.widget(unit.selectbox, "Unit", options=["day", "hour", "minute", "second"],
                  format_func=str.title, key=f"{prefix}-step-unit", saved_key="simulation-step-unit")
    memory.save()
    if memory.warning:
        st.warning(memory.warning)
    action.button("Advance time", type="primary", width="stretch", icon=":material/fast_forward:",
                  key=f"{prefix}-advance", on_click=_submit, args=(simulator, run, "advance"),
                  kwargs={"prefix": prefix})


def simulation_sidebar(simulator, run):
    if run:
        st.badge("Historic simulation", color="blue")
        st.markdown(f"**{local_stamp(run.now)}**")
        step, unit = st.columns([1.1, 1])
        _advance_controls(simulator, run, step, unit, st, prefix="simulation-sidebar")
    # An advance from an old tab can fail because the run has already ended.
    _feedback("simulation-sidebar")
    if run:
        st.caption(f"{run.provider} · {run.layer} · {count_label(len(run.by_symbol), 'ticker')}  \n"
                   rf"Equity \${run.equity:,.2f} · Cash \${run.cash:,.2f}")


def _clock(simulator, run):
    with st.container(border=True):
        clock, step, unit, action = st.columns([2, 1, 1.1, 1.25], vertical_alignment="bottom")
        local = run.now.astimezone(display_zone())
        clock.caption(f"Simulation time ({local:%Z})")
        clock.markdown(f"### {local:%Y-%m-%d %H:%M:%S}")
        _advance_controls(simulator, run, step, unit, action, prefix="simulation")


def _clear_ticket_prices():
    for key in ("simulation-limit", "simulation-stop"):
        st.session_state.pop(key, None)


def _shares(quantity):
    return f"{quantity:,.8f}".rstrip("0").rstrip(".")


def _ticket(simulator, run, labels):
    st.subheader("Place order")
    ticker, kind = st.columns([1, 1.4])
    symbol = ticker.selectbox("Ticker", list(run.by_symbol), key="simulation-symbol",
                              format_func=lambda value: ticker_label(value, labels), on_change=_clear_ticket_prices)
    name = ticker_label(symbol, labels)
    choice = kind.selectbox("Order type", ["Buy limit", "Sell limit", "Sell stop-limit", "Buy stop-limit"],
                            key="simulation-type")
    stop_limit = "stop" in choice
    tf = run.execution_feed(symbol)
    try:
        data = simulator.research(run).pipeline.read(
            DataQuery(layer=run.layer, provider=run.provider, symbol=symbol, timeframe=tf),
            columns=["timestamp", "close"])
        quote = "No completed bars yet"
        if data.height:
            stamp = data["timestamp"][-1]
            label = local_stamp(stamp) if tf.endswith(("m", "h")) else stamp.date().isoformat()
            quote = f"Last close ${data['close'][-1]:,.4f}  \nBar label · {label}"
        st.caption(f"{name} · {tf} execution · {quote}")
    except _ERRORS as error:
        st.error(f"Cannot verify the selected feed. {ticker_text(error, labels)}")
        return
    with st.form(f"simulation-ticket-{run.run_id}", border=False):
        st.number_input("Shares", min_value=0.00000001, value=1.0, step=0.01,
                        format="%.8f", key="simulation-quantity")
        if stop_limit:
            st.number_input("Stop price", min_value=0.000001, value=None, step=0.01,
                            format="%.6f", key="simulation-stop")
        st.number_input("Limit price", min_value=0.000001, value=None, step=0.01,
                        format="%.6f", key="simulation-limit")
        st.caption("Fractional shares and partial fills require shares × limit price to exceed $5.")
        available = run.available_shares(symbol)
        st.caption(f"Available to buy · {money(run.available_cash)}   |   "
                   f"Available to sell · {_shares(available)} {'share' if available == 1 else 'shares'}")
        st.form_submit_button("Place order", key="simulation-place", width="stretch",
                              on_click=_submit, args=(simulator, run, "place"), kwargs={"ticker": name})


def _pending(simulator, run, labels):
    pending = {o.number: o for o in run.orders if o.pending}
    if not pending:
        return
    st.subheader("Open orders")

    def label(number):
        order = pending[number]
        stop = f" · Stop {order.stop:f}" if order.stop else ""
        size = _shares(order.quantity)
        if order.filled_quantity:
            size = f"{_shares(order.remaining)} of {size} left"
        return (f"#{number} · {ticker_label(order.symbol, labels)} · {order.side.title()} {size} · "
                f"Limit {order.limit:f}{stop} · {order.status}")

    order, action = st.columns([4, 1], vertical_alignment="bottom")
    order.selectbox("Pending order", list(pending), format_func=label, key="simulation-pending")
    action.button("Cancel order", width="stretch", key="simulation-cancel",
                  on_click=_submit, args=(simulator, run, "cancel"))


def _active(simulator, run):
    with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
        st.caption(f"{run.provider} · {run.layer} · {count_label(len(run.by_symbol), 'ticker')} · "
                   f"Started {local_stamp(run.start)}", width="content")
        st.button("End simulation", key="simulation-end", icon=":material/stop_circle:",
                  on_click=_submit, args=(simulator, run, "end"),
                  help="Cancel open orders and save the account at its last observed prices.")
    _clock(simulator, run)
    metrics(run)
    active_screens(compact=True)
    labels, periods = simulation_tickers(simulator.research(run), run)
    trade, portfolio = st.columns([1, 1.35], border=True)
    with trade:
        _ticket(simulator, run, labels)
    with portfolio:
        growth(run)
    _pending(simulator, run, labels)
    ledgers(run, labels, periods)
    with st.expander("How orders work"):
        st.write("The first bar that opens strictly after submission on the ticker’s shortest interval "
                 "activates the order. The clock moves only when you advance it. Orders remain open until "
                 "filled, cancelled or the simulation ends.")
        st.write("Fills are confirmed at bar close, when volume is known. A marketable limit gets the "
                 "opening price. A later touch gets the limit price. A stop-limit activates when the stop "
                 "is crossed. A gap through the limit leaves it working until the price returns.")
        st.write("Opening matches use the bar’s volume first, followed by later touches. Each group fills "
                 "in submission order. Unfilled shares carry forward, with cash or shares reserved until "
                 "filled or cancelled. Zero-volume bars cannot fill orders.")
        st.write("Enter up to eight decimal places for shares. The $5 threshold applies to the original "
                 "order, so smaller fills can complete it. Whole-share orders of $5 or less must fill "
                 "in full. Short sales, commissions and separate dividend payments are disabled.")
    with st.expander("Start another simulation", key=f"replace-{run.run_id}", on_change="rerun") as setup:
        if setup.open:
            _setup(simulator, run, periods)
    st.caption("End this simulation to review past simulations and access other data sources.")


def simulation_page(simulator, active):
    title, timezone = st.columns([2, 1], vertical_alignment="center")
    title.title("Historic simulation")
    with timezone:
        timezone_selector("Simulation and chart timezone", key="simulation-timezone")
    _feedback("simulation")
    if active:
        _active(simulator, active)
        return
    st.caption("Practice trading with local data. Market data, Analysis and Backtest follow your simulation clock.")
    with st.container(border=True):
        st.subheader("New simulation")
        _setup(simulator, None)
    history(simulator)
