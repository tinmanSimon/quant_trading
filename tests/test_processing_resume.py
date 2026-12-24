"""Verify cancellation boundaries, durable partial reports and safe restart."""

from contextlib import contextmanager
from datetime import timedelta
import json
from pathlib import Path

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.cli import main
from data_pipeline.processing import Pipeline, ScalePrices
from data_pipeline.storage import catalog


@pytest.fixture
def batch(tmp_path, sample_ohlcv_frame):
    app = DataPipeline(tmp_path / "data")
    groups = {}
    for symbol in ("AAA", "BBB", "CCC"):
        frame = sample_ohlcv_frame.with_columns(pl.lit(symbol).alias("symbol"))
        raw = app.ingest_frame(DataRequest(symbol, frame["timestamp"][0],
                               frame["timestamp"][-1] + timedelta(hours=1), timeframe="1h"), frame).raw
        groups[symbol] = raw.dataset_id
    return app, groups, Pipeline([ScalePrices(2)])


def test_stop_returns_partial_report_then_skips_transform_on_resume(batch, monkeypatch):
    app, groups, recipe = batch
    events = []
    partial = app.process_many(groups, processors=recipe, progress=events.append,
                               should_stop=lambda: events[-1]["completed"] == 1)
    assert partial["stopped"] and [r["symbol"] for r in partial["results"]] == ["AAA"]
    disk = json.loads(Path(partial["report_path"]).read_text())
    assert disk["stopped"] and disk["requested_tickers"] == list(groups)
    assert disk["processors"] == recipe.identities
    assert events[0]["completed"] == 0 and events[0]["eta_seconds"] is None
    assert events[-1]["report_path"] == partial["report_path"] and events[-1]["saved"] == 1
    assert events[-1]["eta_seconds"] > 0 and events[-1]["tickers_per_minute"] > 0
    calls = []
    original = recipe.run

    def track(frame, contract):
        calls.append(frame["symbol"][0])
        return original(frame, contract)

    monkeypatch.setattr(recipe, "run", track)
    resumed = DataPipeline(app.store.data_dir).process_many(groups, processors=recipe, progress=events.append)
    assert [r["status"] for r in resumed["results"]] == ["Already processed", "Saved", "Saved"]
    assert resumed["results"][0]["dataset_id"] == partial["results"][0]["dataset_id"]
    assert calls == ["BBB", "CCC"] and not resumed["stopped"]
    assert events[-1]["eta_seconds"] == 0 and events[-1]["skipped"] == 1 and events[-1]["saved"] == 2
    # Preview must still produce before/after samples, including for saved outputs.
    preview = app.process_many(groups, processors=recipe, preview=True, progress=events.append)
    assert calls[-3:] == list(groups) and events[-1]["previewed"] == 3
    assert "report_path" not in preview and all("after" in row for row in preview["results"])
    changed = app.process_many(groups, processors=[ScalePrices(3)])
    assert all(r["status"] == "Saved" for r in changed["results"])


def test_interrupt_propagates_after_report_and_releases_lock(batch):
    app, groups, recipe = batch
    events = []

    def interrupt(event):
        events.append(event)
        if event["completed"] == 1:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        app.process_many(groups, processors=recipe, progress=interrupt)
    assert json.loads(Path(events[-1]["report_path"]).read_text())["stopped"]
    assert len(DataPipeline(app.store.data_dir).list_datasets(DataQuery(layer="processed"))) == 1
    stopped = app.process_many(groups, processors=recipe, should_stop=lambda: True)
    assert stopped["stopped"] and not stopped["results"]


@pytest.mark.parametrize("damage", ["input", "output"])
def test_resume_verifies_raw_and_processed_checksums(batch, damage):
    app, groups, recipe = batch
    first = app.process_many(groups, processors=recipe)
    key = groups["BBB"] if damage == "input" else first["results"][1]["dataset_id"]
    (app.store.data_dir / app.get_metadata(key).relative_path).write_bytes(b"damaged")
    second = app.process_many(groups, processors=recipe)
    assert [r["status"] for r in second["results"]] == ["Already processed", "Failed", "Already processed"]
    assert "checksum" in second["results"][1]["error"].lower()


def test_batch_uses_bounded_connections_and_cli_progress_stays_off_stdout(batch, monkeypatch, capsys):
    app, groups, recipe = batch
    opened = []
    connect = catalog.connect

    @contextmanager
    def track(path):
        opened.append(path)
        with connect(path) as db:
            yield db

    monkeypatch.setattr(catalog, "connect", track)
    # One initial lookup and two bounded sessions, including missing selections.
    selection = {f"T{i}": [] for i in range(40)}
    events = []
    app.process_many(selection, processors=recipe, progress=events.append, adjust_corporate_actions=False)
    assert len(opened) == 3 and events[-1]["failed"] == 40
    steps = app.store.data_dir / "recipe.json"
    steps.write_text(recipe.canonical_json)
    args = ["--data-dir", str(app.store.data_dir), "process-many", *groups.values(),
            "--processors", str(steps), "--progress"]
    assert main(args) == 0
    output = capsys.readouterr()
    assert not json.loads(output.out)["stopped"]
    assert "Processing 3/3 tickers" in output.err and "3 saved" in output.err and "ETA" in output.err
