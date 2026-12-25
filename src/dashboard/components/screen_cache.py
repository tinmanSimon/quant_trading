"""Screening checkpoint controls and explicit resume of a reviewed selection."""

from datetime import UTC

import streamlit as st

from dashboard.state.market_time import local_stamp
from dashboard.state.screen_resume import forget_active, resume_active, saved_screens
from research.files import sources_changed


def _restore_editor(memory, settings, simulation):
    options = settings.options
    provider = options["provider"]
    widgets = memory.values["widgets"]
    widgets.update({
        "screen-alpha-file": settings.alpha_file, "screen-file": settings.screen_file,
        "screen-id": settings.ids[0], "screen-additional": list(settings.ids[1:]),
        "screen-provider": provider, "screen-layer": options["layer"], "screen-research-mode": options["research_mode"],
        "screen-all": settings.all_tickers, "screen-tickers": list(options["tickers"]),
        "screen-record-history": settings.record_history,
    })
    for tf, pipeline in (options["pipeline_ids"] or {}).items():
        widgets[f"screen-pipeline-{provider}-{tf}"] = pipeline
    if not simulation:
        cutoff = options["as_of"]
        widgets["screen-custom-cutoff"] = cutoff is not None
        if cutoff:
            widgets["screen-date"] = cutoff.astimezone(UTC).date()
            widgets["screen-time"] = cutoff.astimezone(UTC).time()
    memory.values["screen_source"] = settings.screen_file
    memory.values["screen_fingerprints"] = settings.fingerprints
    memory.save()


def activate(monitor):
    st.session_state["screen-monitor"] = monitor
    for key in ("screen-result", "screen-cache", "screen-stale"):
        st.session_state.pop(key, None)
    st.rerun()


def _request_resume(token):
    st.session_state["screen-resume-request"] = token


def resume_controls(research, memory):
    try:
        saved = saved_screens(research)
        if not saved:
            return
        simulation = getattr(research, "simulation", None)
        settings = saved.settings
        changed = sources_changed(settings.fingerprints)
        options = settings.options
        target = ("simulation clock" if simulation else
                  local_stamp(options["as_of"]) if options["as_of"] else "latest local data")
        universe = "All tickers" if settings.all_tickers else f"{len(options['tickers']):,} selected tickers"
        with st.container(border=True):
            st.subheader("Saved screens")
            st.caption(f"{settings.alpha_file} · {settings.screen_file} · {', '.join(settings.ids)}")
            st.caption(f"{options['provider']} · {options['layer']} · {universe} · "
                       f"Last run {local_stamp(saved.as_of)} · Resume at {target}")
            if changed:
                st.warning("The saved Python sources changed. Review them, reload the files and activate again.")
            with st.container(horizontal=True):
                if st.button("Resume screens", key="screen-resume", disabled=changed,
                             on_click=_request_resume, args=(saved.token,),
                             help="Run reviewed Python and reverify market data before showing results."):
                    if st.session_state.pop("screen-resume-request", None) != saved.token:
                        raise ValueError("The saved selection changed in another tab. Review it and retry.")
                    monitor = resume_active(research, saved)
                    _restore_editor(memory, settings, simulation)
                    activate(monitor)
                if st.button("Forget saved screens", key="screen-forget"):
                    forget_active(research)
                    st.rerun()
        return settings
    except Exception as error:
        st.warning(f"Could not restore the saved screens. {error}")


def cache_controls(research, monitor, selection):
    """Return True to rebuild a manual selection using its normal progress UI."""
    with st.expander("Screening cache"):
        busy = bool(monitor and monitor.job)
        st.caption("Clear removes calculation checkpoints from this workspace and tab. "
                   "Saved screens and their comparison history are kept. Rebuild clears first and runs again.")
        with st.container(horizontal=True):
            clear = st.button("Clear cache", key="screen-cache-clear", disabled=busy)
            unavailable = not monitor and (not selection or not selection.options["tickers"])
            rebuild = st.button("Rebuild cache", key="screen-cache-rebuild", disabled=busy or unavailable)
        try:
            if clear or rebuild:
                if research.screen_cache_bytes and not research.clear_screen_cache():
                    raise ValueError("Could not clear the calculation checkpoints.")
                st.session_state.pop("screen-cache", None)
                if monitor:
                    monitor.clear_cache()
                    if rebuild:
                        monitor.refresh()
                        st.rerun()
                st.success("Calculation checkpoints cleared.")
            info = research.screen_cache_info()
            if info.get("error"):
                st.warning(info["error"])
            st.caption(f"{info['status']} · {info['entries']:,} entries · "
                       f"{info['bytes']:,} of {info['max_bytes']:,} bytes")
            st.caption(str(info["path"]))
            return rebuild
        except Exception as error:
            st.warning(f"Screening cache unavailable. {error}")
