"""Share the chart timezone across a workspace while keeping simulation instants in UTC."""

from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import streamlit as st

from dashboard.state.workspace import market_memory


DISPLAY_ZONES = ("America/New_York", "UTC", "Asia/Shanghai")
_PREFERENCE = "browse-timezone"


def bind_market_time(data_dir):
    # Bind before rendering the sidebar. Widget callbacks have already saved
    # changes from either page to this same Market data preference.
    st.session_state["market-time-scope"] = str(Path(data_dir).resolve())


def display_zone():
    scope = st.session_state.get("market-time-scope")
    name = market_memory(scope).values["widgets"].get(_PREFERENCE) if scope else None
    return ZoneInfo(name if name in DISPLAY_ZONES else DISPLAY_ZONES[0])


def timezone_selector(label, *, key, memory=None):
    # A simulation has separate chart settings, except for this preference.
    shared = memory or market_memory(st.session_state["market-time-scope"])
    name = shared.widget(st.selectbox, label, options=DISPLAY_ZONES, key=key, saved_key=_PREFERENCE,
                         help="Sets the intraday bar labels and simulation clock. Changing timezone preserves "
                              "the current instant. Daily and longer bars keep their session dates.")
    if memory is None and shared.warning:
        st.warning(shared.warning)
    return name


def local_stamp(value, zone=None):
    if value is None:
        return None
    return value.astimezone(zone or display_zone()).strftime("%Y-%m-%d %H:%M:%S %Z")


def start_instants(day, clock, zone):
    """Return zero, one or two UTC instants for a local clock reading.

    Attaching ZoneInfo alone silently accepts skipped times and chooses the
    first occurrence of repeated times. Round-trip each fold to verify it.
    """
    local = datetime.combine(day, clock)
    candidates = {local.replace(tzinfo=zone, fold=fold).astimezone(UTC) for fold in (0, 1)}
    return sorted(t for t in candidates if t.astimezone(zone).replace(tzinfo=None) == local)
