"""The Massive progress panel tolerates out-of-order workers and frequent HTTP events."""

from streamlit.testing.v1 import AppTest

from dashboard.fetch_progress import FetchProgressDisplay


def event(index, elapsed, *, status="fetching", done=0, size=0, eta=None):
    return dict(ticker=f"T{index}", index=index, status=status, elapsed_seconds=elapsed, completed=done,
                total=3, downloaded_bytes=size, bytes_per_second=size / elapsed if elapsed else 0,
                tickers_per_minute=60 * done / elapsed if elapsed else 0, eta_seconds=eta,
                requests_completed=4, fetch_ranges=[])


def test_progress_uses_actual_completions_and_estimates_finish():
    app = AppTest.from_string("""
import streamlit as st
from dashboard.fetch_progress import FetchProgressDisplay
progress = FetchProgressDisplay(st)
for event in st.session_state.events:
    progress(event)
""")
    events = [event(1, 0), event(3, 0.1), event(3, 4, status="saved", done=1, size=4096, eta=8)]
    events[0]["fetch_ranges"] = [{"start": "2022-01-01", "end": "2025-01-01", "status": "fetching"}]
    app.session_state.events = events
    app.run()
    assert not app.exception
    assert {m.label: m.value for m in app.metric} == {
        "Download speed": "1.0 KiB/s", "Tickers/min": "15.0", "Elapsed": "4s", "Estimated time left": "8s"}
    assert "1 / 3 tickers complete" in app.get("progress")[0].text
    assert "Estimated finish" in app.caption[0].value
    assert "4 responses" in app.caption[0].value
    assert "T1" in app.text[0].value and "T3" not in app.text[0].value
    assert "2022-01-01 → 2025-01-01" in app.text[0].value
    app.session_state.events = events + [event(1, 4.1, status="failed", done=2, size=4096, eta=2),
                                        event(2, 4.2, status="skipped", done=3, size=4096, eta=0)]
    app.run()
    assert not app.exception
    assert "3 / 3 tickers complete" in app.get("progress")[0].text
    assert "1 skipped" in app.caption[0].value and "1 failed" in app.caption[0].value
    assert "Estimated finish" not in app.caption[0].value
    assert app.metric[3].value == "0s" and app.metric[0].label == "Average download speed"


def test_speed_uses_recent_traffic_and_redraws_are_bounded():
    from unittest.mock import Mock
    ui = Mock()
    ui.columns.return_value = [Mock() for _ in range(4)]
    display = FetchProgressDisplay(ui)
    display(event(1, 0))
    assert display.remaining.metric.call_args.args[-1] == "Estimating…"
    for i in range(1, 100):
        display(event(1, i / 100, size=i * 1024))
    display(event(1, 1, size=102400))
    assert display.bar.progress.call_count <= 5
    display(event(1, 11, size=102400))
    assert display.speed.metric.call_args.args[-1] == "0 B/s"
    display(event(2, 12, size=112640, done=1, eta=90000))
    assert display.remaining.metric.call_args.args[-1] == "25h 00m"
    assert len(display.active) == 2
