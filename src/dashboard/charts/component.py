"""Local Plotly renderer serving bounded, display-only candle windows."""

from functools import lru_cache
from bisect import bisect_left
from collections import defaultdict
from importlib.resources import files
import json
import math

from plotly.offline import get_plotlyjs
import streamlit as st

from .figures import CHART_CONFIG, window_price_chart
from .overlays import window_overlays
from .trend_overlays import trend_descriptors


@lru_cache(maxsize=1)
def _plotly_bundle():
    # Streamlit's native charts can install a different Plotly on window.
    # Our plots must use the same local runtime for creation and subsequent fits.
    return get_plotlyjs() + "\nwindow.__quantPlotly = window.Plotly;\n"


def _javascript():
    """Self-contained bundle for offline browser tests."""
    return _plotly_bundle() + "\n" + _chart_javascript()


def _chart_javascript():
    return files("dashboard.charts").joinpath("assets/bar_chart.js").read_text(encoding="utf-8")


def _renderer():
    # The large bundle has its own constant Streamlit message, so changing a
    # window does not resend it with each figure. All assets stay local.
    loader = st.components.v2.component("chart_plotly_runtime", js=_plotly_bundle() +
        '\nexport default function() { window.dispatchEvent(new Event("quant-plotly-ready")); }')
    loader(key="chart-plotly-runtime", height=0)
    return st.components.v2.component("bar_chart", js=_chart_javascript(), isolate_styles=False)


def render_price_chart(figure, *, key="market-price-chart"):
    """Mount a chart whose zoom/pan events stay entirely in the browser."""
    component = _renderer()
    component(data={"figure": json.loads(figure.to_json()), "config": CHART_CONFIG},
              key=key, height=figure.layout.height or 650, width="stretch")


def viewport_request(value, chart_id):
    """Validate client navigation before allowing it to select a server window."""
    if not isinstance(value, dict) or value.get("chart_id") != chart_id:
        return None
    sequence = value.get("request_id")
    if type(sequence) is not int or not 0 < sequence < 2**53:
        return None
    for name in ("start", "end", "width"):
        number = value.get(name)
        if (isinstance(number, bool) or not isinstance(number, (float, int))
                or not -2**53 < number < 2**53 or not math.isfinite(number)):
            return None
    if value["start"] >= value["end"] or not 0 < value["width"] <= 10000:
        return None
    return {name: value[name] for name in ("chart_id", "request_id", "start", "end", "width")}


def navigation_request(value, chart_id, total_count):
    """Reject stale datasets and malformed event commands before transport."""
    if (not isinstance(value, dict) or value.get("chart_id") != chart_id
            or type(value.get("sequence")) is not int or not 0 < value["sequence"] < 2**53
            or not isinstance(value.get("result_id"), str) or not value["result_id"]
            or not isinstance(value.get("event_id"), str) or not value["event_id"]
            or not isinstance(value.get("label"), str)):
        return None
    first, last = value.get("source_index"), value.get("end_index", value.get("source_index"))
    if type(first) is not int or type(last) is not int or not 0 <= first <= last < total_count:
        return None
    return {key: value[key] for key in ("chart_id", "sequence", "result_id", "event_id", "label", "source_index")} | {"end_index": last}


def window_payload(series, *, chart_id, timeframe, timezone, title="", request=None,
                   trends=(), overlays=(), overlay_revision=0, navigation_command=None):
    request = viewport_request(request, chart_id)
    navigation = navigation_request(navigation_command, chart_id, series.total_count)
    window = series.window(request["start"] if request else None, request["end"] if request else None,
                           width=request["width"] if request else 900)
    markers = defaultdict(list)
    for stamp in series.omitted_timestamps:
        boundary = bisect_left(series.timestamps, stamp) - 0.5
        if window.loaded_range[0] <= boundary <= window.loaded_range[1]:
            group = bisect_left(window.last_indices, boundary)
            # Between groups, mark the compressed boundary. Only an omission
            # inside a grouped candle belongs on that summary's midpoint.
            position = (window.positions[group] if group < len(window.positions)
                        and window.first_indices[group] < boundary < window.last_indices[group]
                        else boundary)
            markers[position].append(stamp.isoformat())
    # Count every omission, but bound the number and length of annotations.
    positions = sorted(markers, key=lambda position: (
        not window.view_range[0] <= position <= window.view_range[1], position))[:80]
    gaps = [(position, len(markers[position]), markers[position][:5]
             + (["More timestamps in omission details"] if len(markers[position]) > 5 else []))
            for position in positions]
    trend_layers = trend_descriptors(trends)
    primitives = [{"type": "log_line", "id": f"legacy-trend:{index}:{item['trend_id']}", **item}
                  for index, item in enumerate(trend_layers)] + list(overlays)
    bounded_overlays = window_overlays(primitives, window.loaded_range)
    figure = window_price_chart(window, timeframe=timeframe, timezone=timezone, title=title,
                                gap_markers=gaps, overlays=bounded_overlays)
    overview = series.window(-0.5, series.total_count - 0.5, width=300)
    return {"figure": json.loads(figure.to_json()), "config": CHART_CONFIG, "chart_id": chart_id,
            "navigation_command": navigation,
            "navigation_result_id": navigation["result_id"] if navigation else None,
            "trend_overlays": trend_layers, "overlays": bounded_overlays,
            "overlay_coverage": window.loaded_range, "overlay_revision": overlay_revision,
            "request_id": request["request_id"] if request else 0, "total_count": series.total_count,
            "width_budget": max(200, min(1000, int(request["width"] if request else 900))),
            "view_range": window.view_range, "loaded_range": window.loaded_range,
            "resolution": window.resolution, "source_counts": window.source_counts,
            "omission_marker_note": (f"Showing 80 of {len(markers)} omission markers; see omission details."
                                     if len(markers) > 80 else ""),
            "first_indices": window.first_indices, "last_indices": window.last_indices,
            "overview": {"positions": overview.positions, "close": overview.frame["close"].to_list(),
                         "label": "Full history · grouped closing prices",
                         "first_label": series.timestamps[0].isoformat(),
                         "last_label": series.timestamps[-1].isoformat()}}


def render_series_chart(series, *, chart_id, timeframe, timezone, title="", trends=(), overlays=(),
                        overlay_revision=0, navigation_command=None, follow_id=None):
    key = "market-price-chart-" + chart_id
    state = st.session_state.get(key, {})
    viewport = state.get("viewport") if isinstance(state, dict) else getattr(state, "viewport", None)
    # Streamlit discards the component's state when switching pages. Keep only
    # the last requested bounds so the first reply on return covers the saved
    # browser view, with candles and overlays rebuilt from the current series.
    request = viewport_request(viewport, chart_id)
    saved = viewport_request(st.session_state.get("market-chart-viewport"), chart_id)
    if saved and (not request or request["request_id"] <= saved["request_id"]):
        request = saved
    elif request:
        st.session_state["market-chart-viewport"] = request
    payload = window_payload(series, chart_id=chart_id, timeframe=timeframe, timezone=timezone,
                             title=title, request=request, trends=trends, overlays=overlays,
                             overlay_revision=overlay_revision, navigation_command=navigation_command)
    if follow_id is not None:
        payload["follow_id"] = follow_id
    payload["fit_viewport"] = True
    component = _renderer()
    component(data=payload, key=key, height="content",
              width="stretch", default={"viewport": None},
              on_viewport_change=lambda: None)
