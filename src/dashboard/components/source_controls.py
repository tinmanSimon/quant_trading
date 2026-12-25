"""Common source selection and date controls."""

from datetime import UTC, date, datetime, time, timedelta
from calendar import monthrange
import streamlit as st

from dashboard.state.market_time import local_stamp

def _utc_date(value: date) -> datetime:
    return datetime.combine(value, time.min, tzinfo=UTC)


def _tickers(text: str, provider: str = "yahoo") -> list[str]:
    items = text.replace(",", " ").split()
    return list(dict.fromkeys(item.upper() if provider == "yahoo" else item for item in items))


def _provider_choice(names, *, key, result_key=None, memory=None):
    names = sorted(set(names))
    if not names:
        st.info("No providers are available here. Fetching requires a registered provider; browsing and backtesting require local datasets.")
        return None
    provider = (memory.widget(st.selectbox, "Provider", options=names, key=key) if memory else
                st.selectbox("Provider", names, key=key))
    if result_key and st.session_state.get(f"{key}-previous") != provider:
        st.session_state.pop(result_key, None)
    st.session_state[f"{key}-previous"] = provider
    return provider


def _date_fields(prefix: str, *, first: date | None = None, last: date | None = None,
                 intraday: bool = False, memory=None, history_years: int | None = None,
                 cutoff: datetime | None = None, columns=None):
    left, right = columns or st.columns(2)
    today = cutoff.date() if cutoff else date.today()
    first = first or today - timedelta(days=30)
    last = last or (today + timedelta(days=1) if cutoff else today)
    # Streamlit otherwise caps each picker ten years after its own initial
    # value, so a dataset starting in 1961 cannot select a recent start date.
    latest = max(first, last, date.today())
    if memory:
        for name in ("start", "end"):
            saved = memory.values["widgets"].get(f"{prefix}-{name}")
            if type(saved) is date:
                latest = max(latest, saved)
    bounds = {"max_value": date.fromordinal(min(date.max.toordinal(), latest.toordinal() + 3650))}
    if cutoff:
        # "End" is an exclusive date label. Keep the end following the clock
        # until the user deliberately narrows the historical window.
        bounds = {"min_value": min(first, date(1900, 1, 1)), "max_value": today + timedelta(days=1)}
        if memory:
            defaults = memory.values.setdefault("simulation_ends", {})
            saved = memory.values["widgets"]
            key = f"{prefix}-end"
            if key in saved and saved[key] == defaults.get(key):
                saved[key] = last
            defaults[key] = last
    if history_years is not None:
        today = date.today()
        year = max(1, today.year - history_years)
        earliest = today.replace(year=year, day=min(today.day, monthrange(year, today.month)[1]))
        bounds["min_value"] = min(earliest, first, last)

    def date_field(column, name, value, boundary, explanation):
        label = f"{name.title()} date"
        options = dict(bounds, value=value, key=f"{prefix}-{name}")
        if columns is None:
            label += f" (UTC, {boundary})"
        else:
            options["help"] = explanation
        if memory:
            return memory.widget(column.date_input, label, **options)
        return column.date_input(label, **options)

    end_help = "Bars from this UTC date onward are excluded."
    if cutoff and columns is not None:
        end_help += f" Only bars closed by {local_stamp(cutoff)} are available."
    start = date_field(left, "start", first, "inclusive", "Include bars starting on this UTC date.")
    end = date_field(right, "end", last, "exclusive", end_help)
    if intraday:
        start_time = (memory.widget(left.time_input, "Start time (UTC)", value=time.min, step=60, key=f"{prefix}-start-time") if memory else
                      left.time_input("Start time (UTC)", time.min, step=60, key=f"{prefix}-start-time"))
        end_time = (memory.widget(right.time_input, "End time (UTC)", value=time.min, step=60, key=f"{prefix}-end-time") if memory else
                    right.time_input("End time (UTC)", time.min, step=60, key=f"{prefix}-end-time"))
        lower, upper = datetime.combine(start, start_time, UTC), datetime.combine(end, end_time, UTC)
    else:
        lower, upper = _utc_date(start), _utc_date(end)
    if cutoff and upper > cutoff:
        upper = cutoff
        if columns is None:
            st.caption(f"Effective end · {local_stamp(cutoff)}. Only completed bars are available.")
    return lower, upper

