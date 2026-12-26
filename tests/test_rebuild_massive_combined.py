"""Rebuild shared-snapshot feeds offline and verify an interrupted selection."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import runpy

import polars as pl

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, SnapshotStore


rebuild = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "rebuild_massive_combined.py"))["main"]


def test_rebuild_and_resume_shared_snapshot_with_partial_verification(tmp_path):
    app = DataPipeline(tmp_path / "data")
    day = datetime(2026, 12, 24, tzinfo=UTC)
    opening = day.replace(hour=14, minute=30)
    bars = [opening + timedelta(minutes=15 * n) for n in range(14)]
    raw_ids = {}
    for tf, stamps in (("15m", bars), ("1d", [day])):
        request = DataRequest("ABCW", day, day + timedelta(days=1), tf, "massive")
        frame = pl.DataFrame({"timestamp": stamps, "symbol": "ABCW", "open": 10., "high": 11.,
                              "low": 9., "close": 10., "volume": 100.})
        raw_ids[tf] = app.ingest_frame(request, frame).raw.dataset_id
    coverage = ActionCoverage("ABCW", day.date(), day.date(), source_basis="unadjusted", security_id="massive:ABCW")
    snapshot = ActionSnapshot("massive", day.date(), day + timedelta(days=1), (coverage,), ())
    pinned = SnapshotStore(tmp_path / "pinned").save(snapshot)
    out = tmp_path / "reports"
    symbols = tmp_path / "tickers.txt"
    symbols.write_text("ABCW,\n ABCW,")
    args = ["--data-dir", str(app.store.data_dir), "--snapshot", str(pinned), "--output-dir", str(out),
            "--tickers-15m", str(symbols), "--tickers-1d", str(symbols)]
    assert rebuild(args + ["--feeds", "15m"]) == 0
    assert rebuild(args + ["--verify-only"]) == 1
    partial = json.loads((out / "verification" / "summary.json").read_text())["feeds"]
    assert partial["15m"]["verified"] == partial["4h"]["failed"] == 1
    assert len(app.list_datasets(DataQuery(layer="processed"))) == 1
    assert rebuild(args) == 0
    report = json.loads((out / "summary.json").read_text())["feeds"]
    assert report["15m"]["reused"] == 1
    assert report["15m"]["pipeline_id"] == report["1d"]["pipeline_id"]
    assert {tf: entry["rows"] for tf, entry in report.items()} == {"15m": 14, "1d": 1, "1h": 4, "4h": 1}
    outputs = app.list_datasets(DataQuery(layer="processed"))
    assert len(outputs) == 4
    for item in outputs:
        tf = item.request.timeframe
        assert item.parent_ids == (raw_ids["1d" if tf == "1d" else "15m"],)
        assert json.loads(item.adjustment_json)["snapshot_checksum"] == snapshot.checksum
        if tf in ("1h", "4h"):
            first, second = json.loads(item.processors_json)
            assert first["name"] == "adjust_corporate_actions"
            assert second["config"]["incomplete"] == "aggregate_available"
            assert second["config"]["sessions"][-1]["label"] == "2026-12-24"

    symbols.write_text("ABCW, ABCw")
    assert rebuild(args + ["--feeds", "15m"]) == 1
    assert set(json.loads((out / "15m-failures.json").read_text())) == {"ABCw"}
    # A missing requested ticker must not hide a damaged file.
    target = next(item for item in outputs if item.request.timeframe == "15m")
    (app.store.data_dir / target.relative_path).write_bytes(b"damaged")
    assert rebuild(args + ["--feeds", "15m", "--verify-only"]) == 3
    assert "Checksum mismatch" in (out / "verification" / "status.json").read_text()
