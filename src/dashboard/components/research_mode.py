"""Explicit opt-in and saved-result context for retrospective adjusted prices."""

import streamlit as st


RESEARCH_MODE_LABELS = {
    "strict": "Strict (causal processors only)",
    "adjusted_price": "Adjusted-price research",
}
ADJUSTED_PRICE_EXPLANATION = (
    "Adjusted-price research uses retrospective split and cash-dividend adjustments, including events after "
    "the simulated date. Trades use adjusted price and share units; cash dividends are reflected in the "
    "price series without additional cash credits. This does not reproduce historical share counts or "
    "dividend cash payments. Absolute price thresholds and whole-share rounding can change results."
)
SIMULATION_ADJUSTMENTS = (
    "Adjusted prices and shares use fixed units from the start of this simulation. "
    "Splits and dividends affect returns as time advances. There is no separate dividend credit. "
    "Price thresholds and whole-share sizing use these same units."
)


def research_mode_control(memory, *, key, simulation=False):
    mode = memory.widget(
        st.radio, "Research mode", options=list(RESEARCH_MODE_LABELS),
        format_func=RESEARCH_MODE_LABELS.get, key=key,
        help="Adjusted-price research requires a pipeline containing Adjust prices: splits and cash dividends. "
             "Other processors that use future information remain blocked.",
    )
    if mode == "adjusted_price":
        st.info(SIMULATION_ADJUSTMENTS if simulation else ADJUSTED_PRICE_EXPLANATION)
    elif simulation:
        st.caption("If the selected pipeline adjusts splits and dividends, choose Adjusted-price research "
                   "to backtest it in the simulation's starting units.")
    return mode


def show_research_mode(manifest, *, ui=st):
    mode = manifest.get("research_mode", "strict")
    ui.caption(f"Research mode: {RESEARCH_MODE_LABELS.get(mode, mode)}.")
    if mode == "adjusted_price":
        ui.info(SIMULATION_ADJUSTMENTS if manifest.get("historic_simulation") else ADJUSTED_PRICE_EXPLANATION)

