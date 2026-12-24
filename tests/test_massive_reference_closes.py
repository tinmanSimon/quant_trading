"""Local close evidence for verifying multiple dividends on one ex-date."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.corporate_actions.reference_closes import massive_reference_closes
from data_pipeline.exceptions import DataIntegrityError, ProviderError
from data_pipeline.schemas import OHLCV_SCHEMA
from data_pipeline.storage import LocalDataStore


def _bar(store, day, close, *, symbol="ABC", provider="massive", timeframe="1d", old=None):
    stamp = datetime.fromisoformat(day).replace(tzinfo=UTC)
    request = DataRequest(symbol, stamp, stamp + timedelta(days=1), timeframe, provider)
    frame = pl.DataFrame([(stamp, symbol, close, close, close, close, 100.)],
                         schema=OHLCV_SCHEMA, orient="row")
    if old:
        return store.replace_raw(old, frame, confirm=old)
    return store.write_raw(request, frame)


def test_lookup_uses_exact_preceding_session_and_active_daily_revision(isolated_data_dir):
    store = LocalDataStore(isolated_data_dir)
    old = _bar(store, "2023-12-29", 50.)
    _bar(store, "2023-12-29", 51., old=old.dataset_id)
    _bar(store, "2024-01-02", 52.)
    _bar(store, "2024-03-28", 60.)  # Thursday before Good Friday
    _bar(store, "2024-03-29", 61.)  # Holiday, never a valid previous session.
    _bar(store, "2024-11-29", 70.)  # Friday early close after Thanksgiving.
    lookup = massive_reference_closes(store, ["ABC"])
    assert lookup("ABC", date(2024, 1, 2)) == 51.
    assert lookup("ABC", date(2024, 1, 3)) == 52.
    assert lookup("ABC", date(2024, 4, 1)) == 60.
    assert lookup("ABC", date(2024, 12, 2)) == 70.
    assert lookup("ABC", date(2024, 3, 29)) is None
    assert lookup("ABC", date(2024, 4, 2)) is None  # April 1 missing, no fallback.


def test_lookup_does_not_substitute_other_tickers_providers_or_after_hours(isolated_data_dir):
    store = LocalDataStore(isolated_data_dir)
    _bar(store, "2024-01-02", 10., symbol="XYZ")
    _bar(store, "2024-01-02", 20., provider="yahoo")
    _bar(store, "2024-01-02T22:00", 30., timeframe="15m")
    lookup = massive_reference_closes(store, ["ABC"])
    assert lookup("XYZ", date(2024, 1, 3)) is None
    assert lookup("ABC", date(2024, 1, 3)) is None


def test_lookup_lazily_reads_a_symbol_once_per_fetch_across_workers(isolated_data_dir, monkeypatch):
    store = LocalDataStore(isolated_data_dir)
    old = _bar(store, "2024-01-02", 10.)
    read, calls = store.read_raw_inputs, []

    def counted(ids):
        calls.append(ids)
        return read(ids)

    monkeypatch.setattr(store, "read_raw_inputs", counted)
    lookup = massive_reference_closes(store, ["ABC", "XYZ"])
    assert not calls
    with ThreadPoolExecutor(4) as pool:
        assert list(pool.map(lambda _: lookup("ABC", date(2024, 1, 3)), range(8))) == [10.] * 8
    assert calls == [[old.dataset_id]]
    _bar(store, "2024-01-02", 11., old=old.dataset_id)
    assert massive_reference_closes(store, ["ABC"])("ABC", date(2024, 1, 3)) == 11.


def test_rejects_adjusted_or_unverifiable_daily_evidence(isolated_data_dir, monkeypatch):
    store = LocalDataStore(isolated_data_dir)
    item = _bar(store, "2024-01-02", 10.)
    with monkeypatch.context() as patch:
        patch.setattr(store, "list_datasets", lambda query: [replace(item, source_basis="vendor_adjusted")])
        assert massive_reference_closes(store, ["ABC"])("ABC", date(2024, 1, 3)) is None

    def corrupt(_):
        raise DataIntegrityError("private path")

    monkeypatch.setattr(store, "_verified_path", corrupt)
    with pytest.raises(ProviderError, match="DataIntegrityError") as error:
        massive_reference_closes(store, ["ABC"])("ABC", date(2024, 1, 3))
    assert "private path" not in str(error.value)
