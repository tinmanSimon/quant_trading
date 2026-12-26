"""Exercise the independent native and aggregate price checks without network access."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import runpy
from zoneinfo import ZoneInfo

import polars as pl

from data_pipeline import DataPipeline, DataRequest
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.storage import LocalDataStore

scripts = Path(__file__).parents[1] / "scripts"
rebuild = runpy.run_path(str(scripts / "rebuild_massive_combined.py"))["main"]
verify = runpy.run_path(str(scripts / "verify_massive_combined_prices.py"))["main"]


def test_price_audit_catches_wrong_prices_even_with_valid_file_checksums(tmp_path, monkeypatch):
    root = tmp_path / "data"
    app = DataPipeline(root)
    first = datetime(2026, 12, 23, tzinfo=UTC)
    last = first + timedelta(days=1)
    # Dec 24 closes at 18:00 UTC. Missing quarters are intentional.
    stamps = [first.replace(hour=20, minute=45), last.replace(hour=14, minute=15),
              last.replace(hour=14, minute=30), last.replace(hour=17, minute=45), last.replace(hour=18)]
    for tf, times in (("15m", stamps), ("1d", [first, last])):
        request = DataRequest("AAA", first, last + timedelta(days=1), tf, "massive")
        frame = pl.DataFrame({"timestamp": times, "symbol": "AAA", "open": 10., "high": 12.,
                              "low": 9., "close": 11., "volume": 100.})
        app.ingest_frame(request, frame)
    identity = "massive:AAA"
    coverage = ActionCoverage("AAA", first.date(), last.date(), source_basis="unadjusted", security_id=identity)
    date = last.replace(tzinfo=ZoneInfo("America/New_York"))
    split = CorporateAction("s", "AAA", "forward_split", date, identity, share_ratio=2., price_factor=.5)
    cash = CorporateAction("c", "AAA", "cash_dividend", date, identity, cash_amount=.2, price_factor=.98)
    snap = ActionSnapshot("massive", last.date(), last + timedelta(days=1), (coverage,), (split, cash))
    path = SnapshotStore(tmp_path / "source").save(snap)
    symbols = tmp_path / "symbols"
    symbols.write_text("AAA")
    out = tmp_path / "rebuild"
    args = ["--data-dir", str(root), "--output-dir", str(out)]
    write = LocalDataStore.write_processed

    def incorrect_daily(self, parent_id, frame, **kwargs):
        if kwargs["output_contract"].timeframe == "1d":
            frame = frame.with_columns((pl.col("close") + .01).alias("close"))
        return write(self, parent_id, frame, **kwargs)

    monkeypatch.setattr(LocalDataStore, "write_processed", incorrect_daily)
    assert rebuild(args + ["--snapshot", str(path), "--tickers-15m", str(symbols), "--tickers-1d", str(symbols)]) == 0
    assert verify(args + ["--feeds", "1h", "4h"]) == 0
    assert verify(args) == 1
    result = json.loads((out / "price-validation.json").read_text())
    assert list(result["failures"]) == ["1d AAA"]
    assert "close" in result["failures"]["1d AAA"]
    assert {tf: entry["rows"] for tf, entry in result["feeds"].items()} == {"1d": 0, "15m": 5, "1h": 3, "4h": 2}
