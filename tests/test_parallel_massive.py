"""Offline concurrency, progress and publication across the Massive batch path."""
from datetime import UTC, datetime, timedelta
from threading import Barrier, Event, Lock, get_ident

import polars as pl
import pytest

from data_pipeline import (DataPipeline, DataRequest, FetchQuality, FetchResult,
                           InvalidDataRequestError, OHLCV_SCHEMA)
from data_pipeline.providers import MassiveProvider

START = datetime(2025, 6, 2, tzinfo=UTC)
END = START + timedelta(days=3)
BOUNDS = dict(start=START, end=END, timeframe="1d", provider="massive")


def bars(request):
    dates = pl.datetime_range(request.start, request.end, interval="1d", closed="left", eager=True)
    return pl.DataFrame({"timestamp": dates, "symbol": [request.symbol] * len(dates),
                         **{key: [10.] * len(dates) for key in ("open", "high", "low", "close", "volume")}},
                        schema=OHLCV_SCHEMA)


@pytest.mark.parametrize("workers", [None, 1, 3])
def test_bounded_downloads_and_caller_thread_publication(monkeypatch, tmp_path, workers):
    app = DataPipeline(tmp_path)
    limit = 8 if workers is None else workers
    barrier = Barrier(limit, timeout=5)
    lock = Lock()
    started = active = peak = 0
    caller = get_ident()
    writer_threads, observers = [], []

    def download(self, request):
        nonlocal started, active, peak
        with lock:
            active += 1
            peak = max(active, peak)
            started += 1
            first_wave = started <= limit
        try:
            if first_wave:
                barrier.wait()
            self.on_response(512)
            return FetchResult(bars(request), FetchQuality())
        finally:
            with lock:
                active -= 1

    def observe(event):
        observers.append((get_ident(), event))
        if event["status"] == "saved":
            raise ValueError("observer failure after commit")

    write = app.store.write_raw

    def publish(*args, **kwargs):
        writer_threads.append(get_ident())
        return write(*args, **kwargs)

    monkeypatch.setattr(app.store, "write_raw", publish)
    monkeypatch.setattr(MassiveProvider, "fetch_result", download)
    options = {} if workers is None else {"massive_workers": workers}
    symbols = [f"S{i}" for i in range(10)]
    report = app.fetch_many(symbols, progress=observe, **BOUNDS, **options)
    assert report.ok and [item.ticker for item in report.outcomes] == symbols
    assert peak == limit
    assert writer_threads == [caller] * len(symbols)
    assert {thread for thread, _ in observers} == {caller}
    finished = [event for _, event in observers if event["status"] == "saved"]
    assert [event["completed"] for event in finished] == list(range(1, 11))
    assert finished[-1]["downloaded_bytes"] == 5120
    assert finished[-1]["requests_completed"] == 10
    assert finished[-1]["eta_seconds"] == 0
    assert finished[-1]["bytes_per_second"] > 0
    assert finished[-1]["tickers_per_minute"] > 0
    assert finished[0]["eta_seconds"] == pytest.approx(finished[0]["elapsed_seconds"] * 9)


def test_progress_during_blocked_request_and_out_of_order_failure(monkeypatch, tmp_path):
    app = DataPipeline(tmp_path)
    response = Event()
    release = Event()
    events = []

    def download(self, request):
        if request.symbol == "FIRST":
            self.on_response(1024)
            response.set()
            assert release.wait(5), "heartbeat missing during an in-flight download"
        elif request.symbol == "BAD":
            assert response.wait(5)
            raise RuntimeError("unavailable")
        return FetchResult(bars(request), FetchQuality())

    def observer(event):
        events.append(event)
        if event["completed"] == 2 and event["status"] == "fetching" and event["ticker"] == "FIRST":
            release.set()

    monkeypatch.setattr(MassiveProvider, "fetch_result", download)
    report = app.fetch_many(["FIRST", "BAD", "LAST"], massive_workers=2, progress=observer, **BOUNDS)
    assert [row.status for row in report.outcomes] == ["saved", "failed", "saved"]
    assert report.outcomes[1].error_message == "unavailable"
    assert [e["index"] for e in events if e["status"] != "fetching"] == [2, 3, 1]
    assert events[0]["eta_seconds"] is None
    assert events[-2]["downloaded_bytes"] == 1024
    assert events[-1]["completed"] == 3


@pytest.mark.parametrize("policy", ["fetch_missing", "refresh_overlap"])
def test_parallel_replans_duplicates_and_keeps_failed_originals(monkeypatch, tmp_path, policy):
    app = DataPipeline(tmp_path)
    days = timedelta(days=1)
    original = {}
    for symbol in ("GOOD", "BAD"):
        request = DataRequest(symbol, START + days, END - days, timeframe="1d", provider="massive")
        original[symbol] = app.ingest_frame(request, bars(request)).raw
    calls = []

    def download(self, request):
        calls.append(request)
        if request.end == END and request.symbol == "BAD":
            raise RuntimeError("Last range failed")
        return FetchResult(bars(request), FetchQuality())

    monkeypatch.setattr(MassiveProvider, "fetch_result", download)
    report = app.fetch_many(["GOOD", "BAD", "GOOD"], overlap_policy=policy, **BOUNDS)
    expected = "merged" if policy == "fetch_missing" else "refreshed"
    assert [r.status for r in report.outcomes] == [expected, "failed", "skipped"]
    assert report.outcomes[2].dataset_ids == report.outcomes[0].dataset_ids
    assert len(calls) == (4 if policy == "fetch_missing" else 2)
    assert app.get_metadata(original["BAD"].dataset_id).active
    assert not app.get_metadata(original["GOOD"].dataset_id).active
    assert len(app.list_datasets()) == 2


@pytest.mark.parametrize("value", [True, False, 0, -1, 33, 1.5, "8"])
def test_invalid_worker_count_rejected_before_fetch(tmp_path, value):
    with pytest.raises(InvalidDataRequestError, match="massive_workers"):
        DataPipeline(tmp_path).fetch_many(["A"], massive_workers=value, **BOUNDS)


def test_non_massive_rejects_worker_option(tmp_path):
    with pytest.raises(InvalidDataRequestError, match="Massive-specific"):
        DataPipeline(tmp_path).fetch_many(["A"], massive_workers=2, start=START, end=END)


def test_interrupt_cancels_waiters_and_never_queues_the_rest(monkeypatch, tmp_path):
    app = DataPipeline(tmp_path)
    ready = Barrier(2, timeout=5)
    cancelled = Event()
    calls = []

    def download(self, request):
        calls.append(request.symbol)
        ready.wait()
        if request.symbol == "STOP":
            raise KeyboardInterrupt
        if self.cancel_event.wait(5):
            cancelled.set()
        return FetchResult(bars(request), FetchQuality())

    monkeypatch.setattr(MassiveProvider, "fetch_result", download)
    with pytest.raises(KeyboardInterrupt):
        app.fetch_many(["WAIT", "STOP", "LATER"], massive_workers=2, **BOUNDS)
    assert cancelled.is_set()
    assert sorted(calls) == ["STOP", "WAIT"]
    assert not app.list_datasets()
