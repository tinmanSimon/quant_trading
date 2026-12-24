"""Physical deletion by processed pipeline across tickers and bar sizes."""

from datetime import timedelta
import os

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.exceptions import (
    ConfirmationRequiredError, DataIntegrityError, RequestDataMismatchError, StorageWriteError,
)
from data_pipeline.processing import ScalePrices
from data_pipeline.storage import DeletionCleanupError, DeletionPlanStaleError, deletion


@pytest.fixture
def app(isolated_data_dir):
    return DataPipeline(isolated_data_dir)


def _ingest(app, frame, symbol="AAPL", *, provider="massive", timeframe="1h"):
    request = DataRequest(symbol, frame["timestamp"][0], frame["timestamp"][-1] + timedelta(hours=1),
                          timeframe=timeframe, provider=provider)
    return app.ingest_frame(request, frame.with_columns(pl.lit(symbol).alias("symbol")),
                            processors=[ScalePrices(2)], adjust_corporate_actions=False)


def _plan(app, *items):
    return app.plan_delete_processed(provider="massive", pipeline_ids=[item.pipeline_id for item in items])


def test_processed_selection_removes_all_matching_revisions_and_nothing_else(app, sample_ohlcv_frame):
    root = app.store.data_dir
    old = _ingest(app, sample_ohlcv_frame)
    revised = app.store.replace_raw(old.raw.dataset_id, sample_ohlcv_frame, confirm=old.raw.dataset_id)
    current = app.process(revised.dataset_id, processors=[ScalePrices(2)], adjust_corporate_actions=False)
    extra = _ingest(app, sample_ohlcv_frame, "MSFT", timeframe="15m")
    second = app.process(extra.raw.dataset_id, processors=[ScalePrices(3)], adjust_corporate_actions=False)
    keep = app.process(revised.dataset_id, processors=[ScalePrices(4)], adjust_corporate_actions=False)
    other = _ingest(app, sample_ohlcv_frame, provider="yahoo")
    assert current.pipeline_id == other.processed.pipeline_id == extra.processed.pipeline_id

    selected = (old.processed, current, extra.processed, second)
    target_ids = {item.dataset_id for item in selected}
    retained = app.list_datasets(DataQuery(include_history=True)) + [keep, other.processed]
    saved = {item.relative_path: (root / item.relative_path).read_bytes() for item in retained}
    staged = root / "staging" / f"{second.dataset_id}.parquet"
    os.link(root / second.relative_path, staged)
    plan = _plan(app, second, current)
    assert plan.query.provider == "massive"
    assert plan.query.pipeline_ids == tuple(sorted((current.pipeline_id, second.pipeline_id)))
    assert {i.dataset_id for i in plan.items} == target_ids
    assert {i.dataset_id for i in plan.items if not i.active} == {old.processed.dataset_id}
    assert plan.removed_rows == 4 * sample_ohlcv_frame.height and not plan.retained_rows
    assert plan.source_bytes == sum((root / i.relative_path).stat().st_size for i in selected)
    assert plan.to_frame().height == 4
    with pytest.raises(ConfirmationRequiredError):
        app.delete(plan, confirm=current.pipeline_id)
    assert staged.exists() and all((root / i.relative_path).exists() for i in selected)
    assert not app.list_deletions()

    report = app.delete(plan, confirm=plan.operation_id)
    assert report.status == "completed" and set(report.deleted_ids) == target_ids
    assert report.removed_rows == plan.removed_rows and report.removed_bytes == plan.source_bytes
    assert not report.replacement_ids and not staged.exists()
    assert {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*.parquet")} == saved
    assert set(app.store.audit()) == {item.dataset_id for item in retained}

    # The original inputs and recipe still work. Retrying the old confirmation
    # cannot remove a new revision from the same pipeline.
    rebuilt = app.process(revised.dataset_id, processors=[ScalePrices(2)], adjust_corporate_actions=False)
    assert rebuilt.pipeline_id == current.pipeline_id and rebuilt.dataset_id not in target_ids
    assert app.delete(plan, confirm=plan.operation_id) == report
    assert app.get_metadata(rebuilt.dataset_id) == rebuilt


def test_processed_selection_requires_provider_and_exact_known_ids(app, sample_ohlcv_frame):
    result = _ingest(app, sample_ohlcv_frame)
    key = result.processed.pipeline_id
    for provider, ids in [(None, [key]), ("", [key]), ("massive", None), ("massive", []),
                          ("massive", ["*"]), ("massive", [key[:12]]), ("massive", [key, "0" * 64]),
                          ("yahoo", [key])]:
        with pytest.raises((RequestDataMismatchError, ValueError)):
            app.plan_delete_processed(provider=provider, pipeline_ids=ids)
    assert app.get_metadata(result.processed.dataset_id) == result.processed
    assert not app.list_deletions()


def test_new_ticker_in_selected_pipeline_invalidates_entire_preview(app, sample_ohlcv_frame):
    first = _ingest(app, sample_ohlcv_frame)
    second = app.process(first.raw.dataset_id, processors=[ScalePrices(3)], adjust_corporate_actions=False)
    plan = _plan(app, second, first.processed)
    latest = _ingest(app, sample_ohlcv_frame, "MSFT")
    with pytest.raises(DeletionPlanStaleError):
        app.delete(plan, confirm=plan.operation_id)
    assert not app.list_deletions()
    expected = (first.raw, first.processed, latest.raw, latest.processed, second)
    assert set(app.store.audit()) == {item.dataset_id for item in expected}
    assert len(_plan(app, second, first.processed).items) == 3


def test_processed_deletion_rechecks_files_before_any_commit(app, sample_ohlcv_frame):
    first = _ingest(app, sample_ohlcv_frame)
    last = _ingest(app, sample_ohlcv_frame, "MSFT")
    plan = _plan(app, first.processed)
    (app.store.data_dir / last.processed.relative_path).write_bytes(b"corrupt")
    with pytest.raises((DataIntegrityError, DeletionPlanStaleError)):
        app.delete(plan, confirm=plan.operation_id)
    assert not app.list_deletions()
    assert app.read_dataset(first.processed.dataset_id).height == sample_ohlcv_frame.height
    assert app.get_metadata(last.processed.dataset_id) == last.processed


def test_failed_bulk_transaction_rolls_back_every_pipeline(app, sample_ohlcv_frame, monkeypatch):
    first = _ingest(app, sample_ohlcv_frame)
    second = app.process(first.raw.dataset_id, processors=[ScalePrices(3)], adjust_corporate_actions=False)
    plan = _plan(app, first.processed, second)
    retire = deletion._retire_pipelines

    def fail_before_commit(*args):
        retire(*args)
        raise RuntimeError("interrupted publication")

    with monkeypatch.context() as patch:
        patch.setattr(deletion, "_retire_pipelines", fail_before_commit)
        with pytest.raises(StorageWriteError, match="interrupted publication"):
            app.delete(plan, confirm=plan.operation_id)
    assert not app.list_deletions()
    assert set(app.store.audit()) == {first.raw.dataset_id, first.processed.dataset_id, second.dataset_id}
    # A fresh execution would collide with any tombstone left behind.
    assert app.delete(plan, confirm=plan.operation_id).status == "completed"


def test_interrupted_cleanup_resumes_without_affecting_raw(app, sample_ohlcv_frame, monkeypatch):
    first = _ingest(app, sample_ohlcv_frame)
    last = _ingest(app, sample_ohlcv_frame, "MSFT")
    plan = _plan(app, first.processed)
    remove = deletion._remove_file
    attempts = []

    def interrupted(path):
        attempts.append(path)
        if len(attempts) == 2:
            raise PermissionError("test cleanup failure")
        remove(path)

    with monkeypatch.context() as patch:
        patch.setattr(deletion, "_remove_file", interrupted)
        with pytest.raises(DeletionCleanupError):
            app.delete(plan, confirm=plan.operation_id)
    assert not attempts[0].exists() and attempts[1].exists()
    assert app.deletion_status(plan.operation_id).status == "pending"
    assert not app.list_datasets(DataQuery(layer="processed", include_history=True))
    reopened = DataPipeline(app.store.data_dir)
    reopened.recover()
    assert reopened.deletion_status(plan.operation_id).status == "completed"
    assert not attempts[1].exists()
    assert set(reopened.store.audit()) == {first.raw.dataset_id, last.raw.dataset_id}
