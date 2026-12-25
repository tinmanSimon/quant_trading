"""Recheck the workspace for interactions that bypass the main dashboard rerun."""

import streamlit as st

from research.simulation import SimulationError


def bind_simulation(simulator, active):
    st.session_state["simulation-scope"] = simulator, active.run_id if active else None


def refresh_if_changed(*, clock=None):
    """A fragment in another tab may still hold a chart or an outside research job."""
    scope = st.session_state.get("simulation-scope")
    if not scope:
        return
    if clock is not None:
        active = scope[0].active()
        if active is None or (active.run_id, active.now) != (scope[1], clock):
            st.rerun()
    elif scope[0].active_id() != scope[1]:
        st.rerun()


def scoped_download(generate):
    # Deferred downloads execute off the script thread. Capture the identity
    # here, and keep the original (possibly earlier) cutoff when still valid.
    scope = st.session_state.get("simulation-scope")
    if not scope:
        return generate
    simulator, run_id = scope

    def download():
        if simulator.active_id() != run_id:
            raise SimulationError("The simulation changed. Refresh the dashboard before downloading.")
        return generate()

    return download
