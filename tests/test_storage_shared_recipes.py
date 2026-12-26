"""Large action recipes are stored once and reverified on every new session."""

from datetime import timedelta
from hashlib import sha256
import json

import duckdb
import polars as pl
import pytest

from data_pipeline import DataQuery, DataRequest, LocalDataStore
from data_pipeline.exceptions import DataIntegrityError, RequestDataMismatchError
from data_pipeline.storage import recipes


@pytest.fixture
def shared(tmp_path, sample_ohlcv_frame):
    store = LocalDataStore(tmp_path / "data")
    text = json.dumps([{"name": "example", "version": "1", "config": {"values": "X" * 50_000}}],
                      sort_keys=True, separators=(",", ":"))
    digest = sha256(text.encode()).hexdigest()

    def save(symbol):
        frame = sample_ohlcv_frame.with_columns(pl.lit(symbol).alias("symbol"))
        raw = store.write_raw(DataRequest(symbol, frame["timestamp"][0],
                                          frame["timestamp"][-1] + timedelta(hours=1)), frame)
        return store.write_processed(raw.dataset_id, frame, pipeline_id=digest, processors_json=text)

    return store, save, store.catalog_path.parent / "pipelines" / f"{digest}.json"


def test_one_file_and_object_per_recipe_across_tickers_and_multiple_connections(shared, monkeypatch):
    store, save, path = shared
    counts = {"_canonical": 0, "_load": 0}
    for name in counts:
        original = getattr(recipes, name)

        def count(*args, original=original, name=name):
            counts[name] += 1
            return original(*args)

        monkeypatch.setattr(recipes, name, count)
    with recipes.recipe_session():
        expected = [save(s) for s in ("AAA", "BBB", "CCC")]
        first = store.get_metadata(expected[0].dataset_id)
        assert first == expected[0]
        assert counts == {"_canonical": 1, "_load": 1}
    assert list(path.parent.iterdir()) == [path]
    assert path.read_text() == expected[0].processors_json
    with duckdb.connect(str(store.catalog_path), read_only=True) as db:
        rows = db.execute("SELECT metadata_json FROM datasets WHERE layer='processed'").fetchall()
    assert all(len(text) < 4096 and json.loads(text)["processors_json"] == f"sha256:{path.stem}"
               for text, in rows)
    fresh = LocalDataStore(store.data_dir)
    items = fresh.list_datasets(DataQuery(layer="processed"))
    assert items == expected
    assert len({id(item.processors_json) for item in items}) == 1
    assert counts == {"_canonical": 1, "_load": 2}
    # The second session read and verified the recipe again. Subsequent
    # per-ticker lookups should hit the same string by identity.
    assert items[0].processors_json is first.processors_json
    assert len(fresh.audit()) == 6
    assert counts["_load"] == 3
    assert all(json.loads(item.to_json())["processors_json"] == path.read_text() for item in items)


@pytest.mark.parametrize("damage", ["missing", "same_size", "redirect"])
def test_warm_receipts_never_hide_a_broken_recipe(shared, damage, tmp_path):
    store, save, path = shared
    output = save("AAA")
    with store.read_session():
        store.read_dataset(output.dataset_id)
        if damage == "missing":
            path.unlink()
        elif damage == "same_size":
            path.write_text(path.read_text().replace("X", "Y"))
        else:
            copy = tmp_path / "external"
            path.rename(copy)
            path.symlink_to(copy)
        with pytest.raises(DataIntegrityError, match="recipe"):
            store.read_dataset(output.dataset_id)
    if damage != "missing":
        with pytest.raises(DataIntegrityError, match="recipe"):
            save("BBB")
        assert path.is_symlink() if damage == "redirect" else "Y" in path.read_text()


def test_catalog_rejects_mismatched_fingerprint_even_when_recipe_is_cached(shared):
    store, save, path = shared
    with recipes.recipe_session():
        item = save("AAA")
        with pytest.raises(RequestDataMismatchError, match="fingerprint"):
            recipes.validate_recipe(item.pipeline_id, item.processors_json.replace("X", "Y"))
    with duckdb.connect(str(store.catalog_path)) as db:
        db.execute("UPDATE datasets SET pipeline_id=? WHERE dataset_id=?", ["a" * 64, item.dataset_id])
    with pytest.raises(DataIntegrityError, match="reference"):
        store.get_metadata(item.dataset_id)
    assert path.exists()


def test_legacy_inline_recipe_and_deletion_survivors_keep_lineage(shared):
    store, save, path = shared
    item = save("AAA")
    with duckdb.connect(str(store.catalog_path)) as db:
        db.execute("UPDATE datasets SET metadata_json=? WHERE dataset_id=?", [item.to_json(), item.dataset_id])
    path.unlink()
    assert store.get_metadata(item.dataset_id) == item
    req = item.request
    plan = store.plan_delete(DataQuery(layer="processed", provider=req.provider, symbol=req.symbol,
                                      timeframe=req.timeframe, pipeline_id=item.pipeline_id,
                                      start=req.start + timedelta(hours=1), end=req.start + timedelta(hours=2)))
    result = store.delete(plan, confirm=plan.operation_id)
    assert result.status == "completed" and result.removed_rows == 1
    assert path.read_text() == item.processors_json
    survivors = store.list_datasets(DataQuery(layer="processed"))
    assert len(survivors) == 2 and all(s.processors_json == item.processors_json for s in survivors)
    with duckdb.connect(str(store.catalog_path), read_only=True) as db:
        assert db.execute("SELECT max(length(metadata_json)) FROM deleted_datasets").fetchone()[0] < 4096
