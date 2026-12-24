"""Offline concurrency, progress, and interrupted corporate-action fetches."""
from datetime import date
import json
from threading import Barrier, Event, Lock, get_ident

import pytest
import requests

from data_pipeline.corporate_actions.providers import MassiveActionProvider
from data_pipeline.providers import MassiveProvider

START = date(2024, 1, 1)
END = date(2024, 6, 30)


def response(*rows, status=200):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps({"status": "OK", "results": list(rows)}).encode()
    result._content_consumed = True
    result.headers["Content-Length"] = str(len(result.content))
    return result


@pytest.mark.parametrize("workers", [None, 1, 3])
def test_parallel_requests_use_bounded_private_sessions_and_caller_progress(monkeypatch, workers):
    count = workers or 8
    symbols = [f"T{i:02}" for i in range(12)]
    caller = get_ident()
    barrier = Barrier(count, timeout=5)
    lock = Lock()
    sessions, closed, events = {}, [], []
    calls = {symbol: [] for symbol in symbols}
    client = MassiveProvider(api_key="mock-key", max_retries=0)
    original_callback = client.on_response = lambda size: None

    def get(session, url, *, params, **kwargs):
        symbol = params["ticker"]
        with lock:
            assert sessions.setdefault(get_ident(), session) is session
            calls[symbol].append(url.rsplit("/", 1)[1])
        if symbol in symbols[:count] and url.endswith("/splits"):
            barrier.wait()
        if symbol == symbols[-1] and url.endswith("/dividends"):
            return response(status=403)
        if url.endswith("/splits"):
            return response(dict(ticker=symbol, id="s", execution_date="2024-06-10",
                                 split_from=1, split_to=10, adjustment_type="forward_split"))
        return response()

    def progress(event):
        assert get_ident() == caller
        events.append(event)

    original_close = requests.Session.close

    def close(session):
        closed.append(session)
        original_close(session)

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr(requests.Session, "close", close)
    options = {} if workers is None else {"workers": workers}
    snapshot = MassiveActionProvider(client=client).fetch(
        symbols + symbols[:1], START, END, progress=progress, **options)
    assert len(set(sessions.values())) == len(closed) == count
    assert set(sessions.values()) == set(closed)
    assert client.on_response is original_callback and client.cancel_event is None
    assert all(value == ["splits", "dividends"] for value in calls.values())
    assert [item.symbol for item in snapshot.coverage] == symbols
    assert [e.symbol for e in snapshot.events] == symbols[:-1]
    assert snapshot.coverage[-1].status == "error"
    assert events[0]["completed"] == 0 and events[0]["eta_seconds"] is None
    final = events[-1]
    assert final["completed"] == final["total"] == len(symbols)
    assert final["workers"] == count and final["failed"] == 1
    assert final["eta_seconds"] == 0 and final["tickers_per_minute"] > 0
    assert final["requests_completed"] == 2 * len(symbols)
    assert final["downloaded_bytes"] > 0 and final["bytes_per_second"] > 0
    assert "mock-key" not in repr(events)


@pytest.mark.parametrize("workers", [True, 0, -1, 33, 2.5, "2", None])
def test_invalid_worker_count_rejected_before_credentials(monkeypatch, workers):
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    with pytest.raises(ValueError, match="workers"):
        MassiveActionProvider().fetch(["A"], START, END, workers=workers)


def test_progress_heartbeat_reports_in_flight_requests_and_retry(monkeypatch):
    release = Event()
    calls = []
    events = []

    def get(session, url, **kwargs):
        calls.append(url)
        if len(calls) == 1:
            retry = response(status=429)
            retry.headers["Retry-After"] = "0"
            return retry
        assert release.wait(5)
        return response()

    def progress(event):
        events.append(event)
        if not event["completed"] and event["requests_completed"] == 1:
            release.set()

    monkeypatch.setattr(requests.Session, "get", get)
    MassiveActionProvider(api_key="mock-key").fetch(["A"], START, END, progress=progress)
    assert release.is_set() and events[-1]["requests_completed"] == 3
    assert events[-1]["failed"] == 0


def test_caller_checkpoints_before_interrupt_and_resumes_only_unfinished(monkeypatch):
    caller = get_ident()
    calls, events = [], []
    saved = {}

    class Checkpoints:
        def lookup(self, starts, reference_date, source_basis):
            assert get_ident() == caller
            return dict(saved)

        def invalidate(self, starts, reference_date, source_basis):
            assert get_ident() == caller
            saved.clear()

        def save(self, snapshot):
            assert get_ident() == caller and len(snapshot.coverage) == 1
            item, = snapshot.coverage
            assert item.status == "complete"
            saved[item.symbol] = snapshot

    def get(session, url, *, params, **kwargs):
        calls.append(params["ticker"])
        return response()

    def interrupt(event):
        if event["completed"] == 1:
            assert list(saved) == ["A"]
            raise KeyboardInterrupt

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    provider = MassiveActionProvider(api_key="mock-key")
    cache = Checkpoints()
    with pytest.raises(KeyboardInterrupt):
        provider.fetch(["A", "B"], START, END, workers=1, cache=cache, progress=interrupt)
    assert calls == ["A", "A"]
    snapshot = provider.fetch(["B", "A"], START, END, cache=cache, progress=events.append)
    assert calls == ["A", "A", "B", "B"]
    assert events[0]["cached"] == events[0]["completed"] == 1
    assert events[0]["eta_seconds"] is None
    assert events[-1]["completed"] == 2
    reused = MassiveActionProvider().fetch(["A", "B"], START, END, cache=cache, progress=events.append)
    assert reused.checksum == snapshot.checksum
    assert events[-1]["cached"] == 2 and events[-1]["tickers_per_minute"] == 0
    assert events[-1]["eta_seconds"] == events[-1]["requests_completed"] == 0
    with pytest.raises(KeyboardInterrupt):
        provider.fetch(["A", "B"], START, END, workers=1, cache=cache, refresh=True, progress=interrupt)
    assert calls == ["A", "A", "B", "B", "A", "A"]
