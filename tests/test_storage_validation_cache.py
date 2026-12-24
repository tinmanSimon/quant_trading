"""Cached receipts preserve content verification and deletion/read locking."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
import json
import sqlite3

import duckdb
import polars as pl
import pytest

from data_pipeline import DataPipeline, DataRequest, LocalDataStore
from data_pipeline.exceptions import DataIntegrityError, DatasetNotFoundError, StorageBusyError, StorageError
from data_pipeline.storage import store as module
from data_pipeline.storage.validation_cache import ValidationCache


@pytest.fixture
def stored(tmp_path, sample_ohlcv_frame):
    store = LocalDataStore(tmp_path / 'data')
    request = DataRequest('AAPL', sample_ohlcv_frame['timestamp'][0],
                          sample_ohlcv_frame['timestamp'][-1] + timedelta(hours=1))
    item = store.write_raw(request, sample_ohlcv_frame)
    return store, item, sample_ohlcv_frame


def spy_validation(monkeypatch):
    calls = []
    original = module._validate_batch

    def spy(*args):
        calls.append(args[0].symbol)
        return original(*args)

    monkeypatch.setattr(module, '_validate_batch', spy)
    return calls


def test_validation_receipt_survives_new_store_but_checksum_always_runs(stored, monkeypatch):
    store, item, frame = stored
    calls = spy_validation(monkeypatch)
    hashes = []
    original = module._checksum

    def checksum(path):
        hashes.append(path)
        return original(path)

    monkeypatch.setattr(module, '_checksum', checksum)
    assert store.read_dataset(item.dataset_id).equals(frame)
    assert store.read_dataset(item.dataset_id).equals(frame)
    assert LocalDataStore(store.data_dir).read_dataset(item.dataset_id).equals(frame)
    assert calls == ['AAPL']
    assert len(hashes) == 3


@pytest.mark.parametrize('damage', ['file', 'metadata', 'schema', 'values', 'missing'])
def test_warm_cache_cannot_hide_corruption(stored, damage):
    store, item, frame = stored
    store.read_dataset(item.dataset_id)
    path = store.data_dir / item.relative_path
    updates = {}
    if damage == 'missing':
        path.unlink()
    elif damage == 'file':
        path.write_bytes(b'broken parquet')
    elif damage == 'metadata':
        updates['row_count'] = item.row_count + 1
    elif damage == 'schema':
        frame.drop('volume').write_parquet(path)
        updates['checksum_sha256'] = sha256(path.read_bytes()).hexdigest()
    else:
        frame.with_columns(pl.lit(-1.).alias('open')).write_parquet(path)
        updates['checksum_sha256'] = sha256(path.read_bytes()).hexdigest()
    if updates:
        with duckdb.connect(str(store.catalog_path)) as connection:
            value = json.loads(connection.execute('SELECT metadata_json FROM datasets WHERE dataset_id=?',
                                                  [item.dataset_id]).fetchone()[0])
            value.update(updates)
            connection.execute('UPDATE datasets SET metadata_json=? WHERE dataset_id=?',
                               [json.dumps(value), item.dataset_id])
    with pytest.raises(DataIntegrityError):
        store.read_dataset(item.dataset_id)


def test_changed_validator_version_invalidates_receipt(stored, monkeypatch):
    store, item, _ = stored
    calls = spy_validation(monkeypatch)
    store.read_dataset(item.dataset_id)
    store._validation_version += '-new'
    store.read_dataset(item.dataset_id)
    assert calls == ['AAPL', 'AAPL']


@pytest.mark.parametrize('damage', ['bytes', 'payload', 'directory'])
def test_cache_damage_falls_back_to_full_validation(stored, monkeypatch, damage):
    store, item, frame = stored
    calls = spy_validation(monkeypatch)
    store.read_dataset(item.dataset_id)
    path = store.validation_cache.path
    if damage == 'payload':
        with sqlite3.connect(path) as connection:
            connection.execute("UPDATE receipts SET payload='not json'")
    else:
        path.unlink()
        if damage == 'bytes':
            path.write_bytes(b'damaged cache')
        else:
            path.mkdir()
    assert store.read_dataset(item.dataset_id).equals(frame)
    assert calls == ['AAPL', 'AAPL']


def test_read_batch_uses_one_catalog_connection_and_cleans_up_after_error(stored, monkeypatch):
    store, item, frame = stored
    opens = []
    original = module.catalog.connect

    @contextmanager
    def connect(path):
        opens.append(path)
        with original(path) as connection:
            yield connection

    monkeypatch.setattr(module.catalog, 'connect', connect)
    with pytest.raises(RuntimeError, match='end batch'):
        with store.read_session():
            assert store.list_datasets() == [item]
            with store.read_session():
                assert store.read_dataset(item.dataset_id).equals(frame)
                assert store.get_metadata(item.dataset_id) == item
            assert store.read_dataset(item.dataset_id).equals(frame)
            raise RuntimeError('end batch')
    assert len(opens) == 1
    assert store.read_dataset(item.dataset_id).equals(frame)
    assert len(opens) == 2


def test_read_session_rejects_writes_and_does_not_share_thread_connections(stored):
    store, item, frame = stored
    store.lock_timeout = .02
    with store.read_session():
        with pytest.raises(StorageError, match='Writes'):
            store.write_raw(item.request, frame)
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(store.read_dataset, item.dataset_id)
            with pytest.raises(StorageBusyError):
                future.result(timeout=2)
    assert store.read_dataset(item.dataset_id).equals(frame)


def test_empty_batched_reader_does_not_create_catalog(tmp_path):
    pipeline = DataPipeline(tmp_path / 'data')
    with pipeline.read_session():
        assert pipeline.list_datasets() == []
        with pytest.raises(DatasetNotFoundError):
            pipeline.read_dataset('absent')
    assert not pipeline.store.catalog_path.exists()


def test_cache_keys_namespaces_and_sessions_are_isolated(tmp_path):
    cache = ValidationCache(tmp_path)
    with cache:
        with cache.session():
            cache.put('data', {'revision': 'a'}, {'valid': True})
            cache.put('coverage', {'revision': 'a'}, {'prefix': 3})
        assert cache.get('data', {'revision': 'a'}) == {'valid': True}
        assert cache.get('data', {'revision': 'b'}) is None
    restarted = ValidationCache(tmp_path)
    assert restarted.get('coverage', {'revision': 'a'}) == {'prefix': 3}
    assert ValidationCache(tmp_path / 'other').get('data', {'revision': 'a'}) is None
