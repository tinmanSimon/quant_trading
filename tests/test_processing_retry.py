"""Outstanding-only processing, including reports saved before input IDs were recorded."""

from datetime import UTC, date, datetime, timedelta
import json
from pathlib import Path

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.cli import main
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot
from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.processing_retry import select_failed_inputs
from data_pipeline.providers import MassiveProvider
from data_pipeline.schemas import OHLCV_SCHEMA


def _raw(app, symbol, *, day=7, timeframe="15m"):
    stamp = datetime(2024, 6, day, 0 if timeframe == "1d" else 15, tzinfo=UTC)
    frame = pl.DataFrame([(stamp, symbol, 100., 110., 90., 100., 15.)], schema=OHLCV_SCHEMA, orient="row")
    request = DataRequest(symbol, stamp, stamp + timedelta(days=1), timeframe=timeframe, provider="massive")
    return app.ingest_frame(request, frame).raw


@pytest.fixture
def batch(tmp_path):
    app = DataPipeline(tmp_path / "data")
    ids = {s: _raw(app, s).dataset_id for s in ("OK", "FIX")}
    _raw(app, "FIX", timeframe="1d")
    start, ref = date(2024, 6, 7), date(2024, 6, 12)
    coverage = tuple(ActionCoverage(s, start, ref, status="error" if s == "FIX" else "complete",
                                    source_basis="unadjusted", security_id=f"massive:{s}") for s in ids)
    snapshot = ActionSnapshot("massive", ref, datetime.now(UTC), coverage, ())
    report = app.process_many(ids, processors=[AdjustCorporateActions(snapshot)])
    assert [r["status"] for r in report["results"]] == ["Saved", "Failed"]
    return app, ids, report


def test_cli_retries_only_failures_keeps_original_dates_and_skips_recovered(batch, monkeypatch, capsys):
    app, ids, report = batch
    original = Path(report["report_path"])
    saved = [original, *(app.store.data_dir / item.relative_path for item in app.list_datasets())]
    before = [p.read_bytes() for p in saved]
    calls = []

    def page(self, session, url, params, headers):
        calls.append(params["ticker"])
        rows = []
        if url.endswith("/splits"):
            assert params["execution_date.gte"] == "2024-06-07"
            assert params["execution_date.lte"] == "2024-06-12"
        else:
            assert params["ex_dividend_date.gte"] == "2024-06-07"
            for kind, amount, factor in [("recurring", 2, .98), ("special", 1, .9702)]:
                rows.append(dict(ticker="FIX", id=kind, currency="USD", distribution_type=kind,
                                 ex_dividend_date="2024-06-10", record_date="2024-06-10", pay_date="2024-06-17",
                                 cash_amount=amount, historical_adjustment_factor=factor))
        return {"status": "OK", "results": rows}

    monkeypatch.setenv("MASSIVE_API_KEY", "dummy")
    monkeypatch.setattr(MassiveProvider, "_get_page", page)
    args = ["--data-dir", str(app.store.data_dir), "retry-failed", str(original),
            "--timeframe", "15m", "--action-workers", "2"]
    assert main(args) == 0
    retry = json.loads(capsys.readouterr().out)
    assert retry["requested_tickers"] == ["FIX"] and retry["results"][0]["status"] == "Saved"
    item = app.get_metadata(retry["results"][0]["dataset_id"])
    assert item.parent_ids == (ids["FIX"],)
    assert json.loads(item.adjustment_json)["reference_date"] == "2024-06-12"
    assert app.read_dataset(item.dataset_id)["close"][0] == pytest.approx(97.)
    assert before == [p.read_bytes() for p in saved]
    assert main(args) == 0 and not json.loads(capsys.readouterr().out)["results"]
    assert calls == ["FIX", "FIX"] and len(app.list_datasets(DataQuery(layer="processed"))) == 2


def test_no_implicit_expansion_or_replacement_of_failed_inputs(batch):
    app, ids, report = batch
    failure = report["results"][1]
    legacy = {**report, "results": [report["results"][0], dict(failure)]}
    assert legacy["results"][1].pop("input_ids") == [ids["FIX"]]
    assert legacy["results"][1].pop("input_timeframe") == "15m"
    assert select_failed_inputs(app, legacy, timeframe="15m") == {"FIX": [ids["FIX"]]}
    with pytest.raises(ProcessingError, match="timeframe"):
        select_failed_inputs(app, legacy, timeframe="1d")
    _raw(app, "FIX", day=10)
    with pytest.raises(ProcessingError, match="unique raw"):
        select_failed_inputs(app, legacy, timeframe="15m")
    assert select_failed_inputs(app, report, timeframe="15m") == {"FIX": [ids["FIX"]]}
    failure["input_ids"] = [ids["OK"]]
    with pytest.raises(ProcessingError, match="original raw"):
        select_failed_inputs(app, report, timeframe="15m")


def test_rejects_mixed_recipes_and_invalid_reports_before_fetch(batch):
    app, _, report = batch
    with pytest.raises(ProcessingError, match="adjustment-only"):
        select_failed_inputs(app, {**report, "processors": report["processors"] * 2}, timeframe="15m")
    with pytest.raises(ProcessingError, match="adjustment-only"):
        select_failed_inputs(app, {**report, "results": report["results"][::-1]}, timeframe="15m")
