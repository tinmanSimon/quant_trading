"""Bulk source verification for persistent market snapshots."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
import json
import os

import duckdb
import polars as pl
import pytest

from data_pipeline import DataQuery, DataRequest, LocalDataStore
from data_pipeline.exceptions import DataIntegrityError, DatasetNotFoundError
from data_pipeline.storage import store as storage


def _raw(store, frame, provider="yahoo"):
    request = DataRequest(frame["symbol"][0], frame["timestamp"][0],
                          frame["timestamp"][-1] + timedelta(hours=1), provider=provider)
    return store.write_raw(request, frame)


def test_window_is_exclusive_to_the_current_verified_batch(tmp_path, sample_ohlcv_frame):
    store = LocalDataStore(tmp_path / "data")
    frame = sample_ohlcv_frame
    revision = _raw(store, frame)
    query = DataQuery(provider="yahoo", timeframe="1h")
    start, end = frame["timestamp"][1], frame["timestamp"][2]

    def window(selected):
        return store._read_verified_window(selected, start, end)

    with store.read_session():
        with pytest.raises(DataIntegrityError):
            window([revision])
        selected, _ = store.verify_snapshot_sources(query, ("AAPL",), prefetch=True)["AAPL"]
        assert window(selected)[revision.dataset_id].equals(frame.slice(1, 1))
        with pytest.raises(DataIntegrityError):
            window([replace(selected[0], checksum_sha256="changed")])
        store.verify_snapshot_sources(query, ("OTHER",), prefetch=True)
        with pytest.raises(DataIntegrityError):
            window(selected)
        selected, _ = store.verify_snapshot_sources(query, ("AAPL",), prefetch=True)["AAPL"]
    with pytest.raises(DataIntegrityError):
        window(selected)


def test_bulk_selection_matches_active_queries_and_preserves_empty_symbols(tmp_path, sample_ohlcv_frame):
    store = LocalDataStore(tmp_path / "data")
    frame = sample_ohlcv_frame
    query = DataQuery(provider="yahoo", timeframe="1h", start=frame["timestamp"][0],
                      end=frame["timestamp"][2])
    assert store.verify_snapshot_sources(query, ("MISSING",)) == {"MISSING": ((), ())}
    assert not store.catalog_path.exists()
    _raw(store, frame.tail(1))  # starts exactly at the exclusive end
    later = _raw(store, frame.slice(1, 1))
    old = _raw(store, frame.head(1))  # ends exactly at the inclusive start
    first = store.replace_raw(old.dataset_id, frame.head(1), confirm=old.dataset_id)
    other = _raw(store, frame.with_columns(pl.lit("aapl").alias("symbol")), "massive")
    result = store.verify_snapshot_sources(query, ("MISSING", "aapl"))
    assert result == {"MISSING": ((), ()), "aapl": ((first, later), ())}
    assert list(result["aapl"][0]) == store.list_datasets(replace(query, symbol="aapl"))
    assert store.verify_snapshot_sources(replace(query, provider="massive"), ("AAPL", "aapl")) == {
        "AAPL": ((), ()), "aapl": ((other,), ()),
    }


@pytest.fixture
def processed(tmp_path, sample_ohlcv_frame):
    store = LocalDataStore(tmp_path / "data")
    parents = [_raw(store, sample_ohlcv_frame.head(1)), _raw(store, sample_ohlcv_frame.tail(2))]
    text = '[{"config":{},"name":"keep","version":"1"}]'
    pipeline_id = sha256(text.encode()).hexdigest()
    output = store.write_processed([item.dataset_id for item in parents], sample_ohlcv_frame,
                                   pipeline_id=pipeline_id, processors_json=text)
    with duckdb.connect(str(store.catalog_path)) as db:
        db.execute("UPDATE datasets SET active=false WHERE dataset_id=?", [parents[0].dataset_id])
    parents[0] = replace(parents[0], active=False)
    query = DataQuery(layer="processed", provider="yahoo", timeframe="1h", pipeline_id=pipeline_id,
                      start=output.last_timestamp, end=output.request.end)
    return store, query, output, parents


def test_prefetched_selection_is_bounded_by_query_and_read_lock(tmp_path, sample_ohlcv_frame, monkeypatch):
    store = LocalDataStore(tmp_path / "data")
    frame = sample_ohlcv_frame
    old = _raw(store, frame.head(1))
    later = _raw(store, frame.tail(2))
    query = DataQuery(provider="yahoo", timeframe="1h", end=later.last_timestamp)
    calls = []
    get, select = storage.catalog.get, storage.catalog.select

    def lookup(connection, key):
        calls.append(key)
        return get(connection, key)

    def find(connection, selection):
        calls.append(selection)
        return select(connection, selection)

    monkeypatch.setattr(storage.catalog, "get", lookup)
    monkeypatch.setattr(storage.catalog, "select", find)
    lower = replace(query, start=later.first_timestamp, symbol="AAPL")
    with store.read_session():
        store.verify_snapshot_sources(query, ("AAPL",), prefetch=True)
        with store.read_session():
            assert store.list_datasets(lower) == [later]
            assert store.get_metadata(old.dataset_id) == old
            assert store.read_dataset(later.dataset_id).equals(frame.tail(2))
        assert not calls
        different = replace(lower, end=None)
        assert store.list_datasets(different) == [later]
        assert calls == [different]
    assert store.list_datasets(lower) == [later]
    assert store.get_metadata(later.dataset_id) == later
    assert calls == [different, lower, later.dataset_id]


@pytest.mark.parametrize("pinned", [False, True])
def test_prefetch_never_waives_file_integrity_checks(processed, pinned):
    store, query, output, _ = processed
    with store.read_session():
        if pinned:
            store._prefetch_pins([output.dataset_id])
        else:
            store.verify_snapshot_sources(query, ("AAPL",), prefetch=True)
        (store.data_dir / output.relative_path).write_bytes(b"corrupt")
        with pytest.raises(DataIntegrityError, match="Checksum mismatch"):
            store.read_dataset(output.dataset_id)


def test_checks_every_file_and_pinned_history_without_reading_bars(processed, monkeypatch):
    store, query, output, parents = processed
    calls = []
    checksum = storage._checksum

    def checked(path):
        calls.append(path.stem)
        return checksum(path)

    monkeypatch.setattr(storage, "_checksum", checked)
    monkeypatch.setattr(pl, "read_parquet", lambda *a, **k: pytest.fail("materialized bars"))
    ordered = tuple(sorted(parents, key=lambda item: item.dataset_id))
    for _ in range(2):
        assert store.verify_snapshot_sources(query, ("AAPL",)) == {"AAPL": ((output,), ordered)}
    assert sorted(calls) == sorted([output.dataset_id, *output.parent_ids] * 2)
    other = replace(query, pipeline_id="unrelated")
    assert store.verify_snapshot_sources(other, ("AAPL",)) == {"AAPL": ((), ())}


def test_split_processed_revisions_share_one_set_of_verified_parents(processed, monkeypatch):
    store, query, output, parents = processed
    middle = replace(query, symbol="AAPL", start=output.first_timestamp + timedelta(hours=1),
                     end=output.last_timestamp)
    plan = store.plan_delete(middle)
    store.delete(plan, confirm=plan.operation_id)
    full = replace(query, start=output.first_timestamp)
    expected = store.list_datasets(replace(full, symbol="AAPL"))
    assert len(expected) == 2
    checked = []
    verify = store._verified_path

    def checked_once(item):
        checked.append(item.dataset_id)
        return verify(item)

    monkeypatch.setattr(store, "_verified_path", checked_once)
    sources, pinned = store.verify_snapshot_sources(full, ("AAPL",))["AAPL"]
    assert sources == tuple(expected)
    assert pinned == tuple(sorted(parents, key=lambda item: item.dataset_id))
    assert sorted(checked) == sorted([item.dataset_id for item in expected + parents])


@pytest.mark.parametrize("damage", ["parent", "output", "recipe"])
def test_rechecks_bytes_even_with_unchanged_size_and_mtime(processed, damage):
    store, query, output, parents = processed
    store.verify_snapshot_sources(query, ("AAPL",))
    path = {"parent": store.data_dir / parents[0].relative_path,
            "output": store.data_dir / output.relative_path,
            "recipe": store.catalog_path.parent / "pipelines" / f"{query.pipeline_id}.json"}[damage]
    original = path.stat()
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(payload)
    os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    with pytest.raises(DataIntegrityError, match="(?i)checksum"):
        store.verify_snapshot_sources(query, ("AAPL",))


@pytest.mark.parametrize("damage", ["dataset_id", "symbol", "missing_parent"])
def test_broken_catalog_cannot_redirect_selection_or_lineage(processed, damage):
    store, query, output, parents = processed
    with duckdb.connect(str(store.catalog_path)) as db:
        if damage == "missing_parent":
            db.execute("DELETE FROM datasets WHERE dataset_id=?", [parents[0].dataset_id])
        else:
            item = output if damage == "symbol" else parents[0]
            row, = db.execute("SELECT metadata_json FROM datasets WHERE dataset_id=?", [item.dataset_id]).fetchone()
            fields = json.loads(row)
            if damage == "symbol":
                fields["request"]["symbol"] = "MSFT"
            else:
                fields["dataset_id"] = parents[1].dataset_id
            db.execute("UPDATE datasets SET metadata_json=? WHERE dataset_id=?", [json.dumps(fields), item.dataset_id])
    with pytest.raises(DatasetNotFoundError if damage == "missing_parent" else DataIntegrityError):
        store.verify_snapshot_sources(query, ("AAPL", "MSFT"))


def test_file_verification_holds_lock_only_for_a_bounded_batch(processed, monkeypatch):
    store, query, output, _ = processed
    original_lock, verify = storage.store_lock, store._verified_path
    held, acquisitions = False, 0

    @contextmanager
    def lock(*args):
        nonlocal held, acquisitions
        with original_lock(*args):
            held = True
            acquisitions += 1
            try:
                yield
            finally:
                held = False

    def verify_locked(item):
        assert held
        return verify(item)

    monkeypatch.setattr(storage, "store_lock", lock)
    monkeypatch.setattr(store, "_verified_path", verify_locked)
    symbols = ("AAPL",) + tuple(f"S{i}" for i in range(1024))
    result = store.verify_snapshot_sources(query, symbols)
    assert tuple(result) == symbols
    assert result["AAPL"][0] == (output,)
    assert not held and 1 < acquisitions <= 3
