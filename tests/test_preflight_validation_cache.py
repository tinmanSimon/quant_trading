"""Reusable preflight passes must stay tied to data and exact requirements."""

from datetime import UTC, datetime
import os

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataRequest
from research import datasets
from research.datasets import prepare_snapshot
from research.errors import PreflightError


def stamp(day):
    return datetime(2024, 1, day, tzinfo=UTC)


def seed(root, days=(2, 3, 4, 5, 8, 9, 10)):
    pipeline = DataPipeline(root)
    frame = pl.DataFrame({
        'timestamp': [stamp(day) for day in days], 'symbol': ['AAA'] * len(days),
        'open': [100.] * len(days), 'high': [102.] * len(days),
        'low': [99.] * len(days), 'close': [101.] * len(days),
        'volume': [1000.] * len(days),
    })
    item = pipeline.ingest_frame(DataRequest('AAA', stamp(2), stamp(11), timeframe='1d'), frame).raw
    return pipeline, frame, item


def snapshot(pipeline, **changes):
    config = dict(tickers=['AAA'], start=stamp(5), end=stamp(10), timeframe='1d',
                  lookback=2, as_of=datetime(2025, 1, 1, tzinfo=UTC))
    config.update(changes)
    return prepare_snapshot(pipeline, **config)


def validation_counter(monkeypatch):
    original = datasets.validate_ohlcv
    calls = []

    def counting(frame):
        calls.append(frame.height)
        return original(frame)

    monkeypatch.setattr(datasets, 'validate_ohlcv', counting)
    return calls


def assert_same_snapshot(first, second):
    assert first.report == second.report
    assert first.manifest == second.manifest
    assert first.bars == second.bars
    assert first.effective_starts == second.effective_starts
    assert first.frames.keys() == second.frames.keys()
    for symbol in first.frames:
        assert first.frames[symbol].equals(second.frames[symbol])


def test_repeated_preflight_reuses_validation_and_preserves_snapshot(tmp_path, monkeypatch):
    pipeline, _, _ = seed(tmp_path / 'data')
    calls = validation_counter(monkeypatch)
    first = snapshot(pipeline)
    assert len(calls) == 1
    second = snapshot(pipeline)
    assert len(calls) == 1
    assert_same_snapshot(first, second)


def test_cached_pass_survives_recreated_pipeline(tmp_path, monkeypatch):
    pipeline, _, _ = seed(tmp_path / 'data')
    calls = validation_counter(monkeypatch)
    first = snapshot(pipeline)
    restarted = DataPipeline(tmp_path / 'data')
    second = snapshot(restarted)
    assert len(calls) == 1
    assert_same_snapshot(first, second)


@pytest.mark.parametrize('changes', [
    {'end': stamp(12)},
    {'start': stamp(3)},
    {'lookback': 4},
])
def test_changed_coverage_cannot_reuse_an_inapplicable_pass(tmp_path, changes):
    pipeline, _, _ = seed(tmp_path / 'data')
    assert snapshot(pipeline).report.ok
    with pytest.raises(PreflightError) as caught:
        snapshot(pipeline, **changes)
    assert any(issue.code == 'missing_bars' for issue in caught.value.report.issues)


def test_replacement_revision_is_revalidated_and_new_prices_are_loaded(tmp_path, monkeypatch):
    pipeline, frame, old = seed(tmp_path / 'data')
    calls = validation_counter(monkeypatch)
    before = snapshot(pipeline)
    changed = frame.with_columns((pl.col('close') + .5).alias('close'))
    fresh = pipeline.store.replace_raw(old.dataset_id, changed, confirm=old.dataset_id)
    after = snapshot(pipeline)
    assert len(calls) == 2
    assert fresh.dataset_id != old.dataset_id
    assert after.frames['AAA']['close'].to_list() == [101.5] * 5
    assert not before.frames['AAA'].equals(after.frames['AAA'])
    assert after.manifest['sources']['AAA'][0]['dataset_id'] == fresh.dataset_id


def test_new_revision_with_interior_gap_does_not_inherit_valid_status(tmp_path):
    pipeline, frame, old = seed(tmp_path / 'data')
    assert snapshot(pipeline).report.ok
    changed = frame.filter(pl.col('timestamp') != stamp(8))
    pipeline.store.replace_raw(old.dataset_id, changed, confirm=old.dataset_id)
    with pytest.raises(PreflightError) as caught:
        snapshot(pipeline)
    assert any(stamp(8) in issue.timestamps for issue in caught.value.report.issues)


def test_warm_cache_still_detects_same_size_same_mtime_file_corruption(tmp_path):
    pipeline, _, item = seed(tmp_path / 'data')
    assert snapshot(pipeline).report.ok
    path = pipeline.store.data_dir / item.relative_path
    original = path.stat()
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(payload)
    os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert path.stat().st_size == original.st_size
    assert path.stat().st_mtime_ns == original.st_mtime_ns
    with pytest.raises(PreflightError, match='Checksum mismatch'):
        snapshot(pipeline)


def test_cached_pass_still_checks_bar_completion_against_as_of(tmp_path):
    pipeline, _, _ = seed(tmp_path / 'data')
    assert snapshot(pipeline).report.ok
    with pytest.raises(PreflightError) as caught:
        snapshot(pipeline, as_of=stamp(9))
    assert any(issue.code == 'unfinished_bars' for issue in caught.value.report.issues)


def test_calendar_version_change_revalidates_range(tmp_path, monkeypatch):
    pipeline, _, _ = seed(tmp_path / 'data')
    calls = validation_counter(monkeypatch)
    snapshot(pipeline)
    monkeypatch.setattr(datasets.xcals, '__version__', datasets.xcals.__version__ + '-test')
    snapshot(pipeline)
    assert len(calls) == 2


def test_leading_history_permission_is_not_reused_for_strict_request(tmp_path):
    pipeline, _, _ = seed(tmp_path / 'data', days=(4, 5, 8, 9, 10))
    relaxed = snapshot(pipeline, skip_initial_missing_bars=True)
    assert relaxed.report.ok
    assert relaxed.effective_starts['AAA'] == stamp(8)
    with pytest.raises(PreflightError) as caught:
        snapshot(pipeline, skip_initial_missing_bars=False)
    assert any(issue.code == 'missing_bars' for issue in caught.value.report.issues)


@pytest.mark.parametrize('damage', ['malformed', 'unavailable'])
def test_bad_cache_falls_back_to_full_validation(tmp_path, monkeypatch, damage):
    pipeline, _, _ = seed(tmp_path / 'data')
    calls = validation_counter(monkeypatch)
    first = snapshot(pipeline)
    path = pipeline.store.data_dir / 'metadata' / 'validation_cache.sqlite'
    assert path.is_file()
    if damage == 'malformed':
        path.write_bytes(b'not a SQLite database')
    else:
        path.unlink()
        path.mkdir()
    restarted = DataPipeline(pipeline.store.data_dir)
    second = snapshot(restarted)
    assert len(calls) == 2
    assert_same_snapshot(first, second)


def test_batch_open_failure_remains_a_preflight_error(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from data_pipeline.exceptions import StorageBusyError
    pipeline, _, _ = seed(tmp_path / 'data')

    @contextmanager
    def busy():
        raise StorageBusyError('another process holds the catalog')
        yield

    monkeypatch.setattr(pipeline, 'read_session', busy)
    with pytest.raises(PreflightError) as caught:
        snapshot(pipeline)
    assert caught.value.report.issues[0].ticker == 'AAA'
    assert caught.value.report.issues[0].code == 'StorageBusyError'


def test_cached_coverage_is_reported_in_progress(tmp_path):
    pipeline, _, _ = seed(tmp_path / 'data')
    snapshot(pipeline)
    events = []
    snapshot(pipeline, progress=events.append)
    assert events[-1].reused == 1
