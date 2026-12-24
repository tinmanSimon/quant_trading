"""Automatic adjustments across the public API, raw storage and CLI."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.cli import main
from data_pipeline.corporate_actions import SnapshotStore
from data_pipeline.exceptions import ProcessingError, ProviderError
from data_pipeline.processing import ScalePrices, load_pipeline
from data_pipeline.providers import MassiveProvider, ProviderRegistry
from data_pipeline.schemas import OHLCV_SCHEMA


def ingest(app, symbol="AAA", *, days=(7, 10, 11), timeframe="15m", **kwargs):
    # 00:00 UTC denotes the previous evening for intraday bars, the named
    # session for daily bars. Use an actual 19:45 EDT start for the last bar.
    stamps = [datetime(2024, 6, day, tzinfo=UTC) for day in days]
    if timeframe != "1d":
        stamps = [stamp + timedelta(hours=23, minutes=45) for stamp in stamps]
    frame = pl.DataFrame([(t, symbol, 100., 110., 90., 100., 15.) for t in stamps],
                         schema=OHLCV_SCHEMA, orient="row")
    request = DataRequest(symbol, stamps[0], stamps[-1] + timedelta(days=1),
                          timeframe=timeframe, provider="massive")
    return app.ingest_frame(request, frame, **kwargs)


@pytest.fixture
def actions(monkeypatch):
    calls = []

    def get_page(client, session, url, params, headers):
        calls.append((url, params, headers))
        ticker = params["ticker"]
        if ticker == "FAIL":
            raise ProviderError("Massive HTTP 403")
        rows = []
        if ticker == "AAA":
            if url.endswith("/splits"):
                rows.append(dict(id="s", ticker=ticker, execution_date="2024-06-10",
                                 split_from=1, split_to=2, adjustment_type="forward_split"))
            else:
                rows.append(dict(id="d", ticker=ticker, ex_dividend_date="2024-06-11",
                                 cash_amount=1, currency="USD", distribution_type="recurring",
                                 historical_adjustment_factor=.98))
        return {"status": "OK", "results": rows}

    monkeypatch.setenv("MASSIVE_API_KEY", "fake-secret")
    monkeypatch.setattr(MassiveProvider, "_get_page", get_page)
    return calls


def test_process_uses_configured_client_and_only_writes_adjusted_output(tmp_path, actions):
    app = DataPipeline(tmp_path, providers=ProviderRegistry({"massive": MassiveProvider(api_key="custom")}))
    result = ingest(app)
    assert result.processed is None and not actions
    raw = result.raw
    path = tmp_path / raw.relative_path
    original = path.read_bytes()
    output = app.process(raw.dataset_id)
    assert len(actions) == 2 and actions[0][2]["Authorization"] == "Bearer custom"
    assert output.layer == "processed" and output.parent_ids == (raw.dataset_id,)
    assert output.request.timeframe == "15m"
    frame = app.read_dataset(output.dataset_id)
    assert frame["close"].to_list() == pytest.approx([49, 98, 100])
    assert frame["volume"].to_list() == [30, 15, 15]
    assert app.get_metadata(raw.dataset_id) == raw and path.read_bytes() == original
    metadata = json.loads(output.adjustment_json)
    assert metadata["source"] == "massive"
    assert metadata["reference_date"] == "2024-06-11"
    snapshot = SnapshotStore.load(tmp_path / "corporate_actions" / (metadata["snapshot_checksum"] + ".json"))
    assert [event.event_type for event in snapshot.events] == ["forward_split", "cash_dividend"]
    assert "custom" not in output.processors_json


def test_default_batch_shares_snapshot_and_isolates_failed_ticker(tmp_path, actions):
    app = DataPipeline(tmp_path)
    a = ingest(app, days=(7, 10), timeframe="1d").raw
    b = ingest(app, "BBB", days=(10, 11), timeframe="1d").raw
    bad = ingest(app, "FAIL", timeframe="1d").raw
    groups = {"AAA": a.dataset_id, "BBB": [b.dataset_id], "FAIL": bad.dataset_id, "MISSING": []}
    preview = app.process_many(groups, preview=True)
    assert not app.list_datasets(DataQuery(layer="processed"))
    assert len(actions) == 5
    split_queries = {params["ticker"]: params for url, params, _ in actions if url.endswith("/splits")}
    assert split_queries["AAA"]["execution_date.lte"] == "2024-06-11"
    assert split_queries["BBB"]["execution_date.gte"] == "2024-06-10"
    assert preview["results"][0]["after"]["close"].to_list() == pytest.approx([49, 98])
    recipe = load_pipeline(preview["processors"])
    saved = app.process_many(groups, processors=recipe)
    assert saved["pipeline_id"] == preview["pipeline_id"]
    assert [r["status"] for r in saved["results"]] == ["Saved", "Saved", "Failed", "Failed"]
    assert "403" in saved["results"][2]["error"]
    assert "fake-secret" not in json.dumps(saved)
    assert {item.request.symbol for item in app.list_datasets(DataQuery(
        layer="processed", pipeline_id=recipe.fingerprint))} == {"AAA", "BBB"}
    assert app.process_many({"AAA": a.dataset_id}, processors=recipe)["results"][0]["status"] == "Already processed"
    assert len(actions) == 5


def test_split_continuity_warning_reaches_preview_save_and_report_only_for_affected_symbol(tmp_path, actions):
    app = DataPipeline(tmp_path)
    raw = [ingest(app, symbol, days=(7, 10), timeframe="1d").raw for symbol in ("AAA", "BBB")]
    originals = {tmp_path / item.relative_path: (tmp_path / item.relative_path).read_bytes() for item in raw}
    groups = {item.request.symbol: item.dataset_id for item in raw}
    preview = app.process_many(groups, preview=True)
    saved = app.process_many(groups, processors=load_pipeline(preview["processors"]))
    report = json.loads(Path(saved["report_path"]).read_text())

    # Both raw series are flat. Only AAA has a reported 2-for-1 split.
    for batch in (preview, saved, report):
        affected, unaffected = batch["results"]
        alerts = [w for w in affected["warnings"] if "split continuity" in w.lower()]
        assert len(alerts) == 1 and "2024-06-10" in alerts[0]
        assert not any("split continuity" in w.lower() for w in unaffected["warnings"])
    assert [row["status"] for row in saved["results"]] == ["Saved", "Saved"]
    assert app.read_dataset(saved["results"][0]["dataset_id"])["close"].to_list() == [50., 100.]
    assert all(path.read_bytes() == original for path, original in originals.items())


def test_ingestion_with_processors_and_offline_opt_out(tmp_path, actions, monkeypatch):
    app = DataPipeline(tmp_path)
    result = ingest(app, processors=[ScalePrices(2)])
    assert [spec["name"] for spec in json.loads(result.processed.processors_json)] == [
        "adjust_corporate_actions", "scale_prices"]
    assert app.read_dataset(result.processed.dataset_id)["close"][0] == pytest.approx(98.)
    monkeypatch.delenv("MASSIVE_API_KEY")
    offline = app.process(result.raw.dataset_id, processors=[ScalePrices(2)], adjust_corporate_actions=False)
    assert not offline.adjustment_json and app.read_dataset(offline.dataset_id)["close"][0] == 200.
    with pytest.raises(ProcessingError, match="Raw data was saved.*MASSIVE_API_KEY"):
        ingest(app, "RETRY", processors=[ScalePrices(2)])
    assert app.list_datasets(DataQuery(symbol="RETRY"))
    assert not app.list_datasets(DataQuery(layer="processed", symbol="RETRY"))
    assert len(actions) == 2


def test_automatic_actions_shared_across_bar_sizes_and_resumed_without_key(tmp_path, actions, monkeypatch):
    app = DataPipeline(tmp_path)
    daily = ingest(app, timeframe="1d").raw
    intraday = ingest(app, timeframe="15m").raw
    original = (tmp_path / intraday.relative_path).read_bytes()
    events = []
    recipe = app.prepare_processing({"AAA": daily.dataset_id}, action_workers=1, action_progress=events.append)
    assert len(actions) == 2 and events[-1]["cached"] == 0
    monkeypatch.delenv("MASSIVE_API_KEY")
    report = DataPipeline(tmp_path).process_many({"AAA": intraday.dataset_id}, action_progress=events.append)
    assert report["pipeline_id"] == recipe.fingerprint
    assert len(actions) == 2 and events[-1]["cached"] == 1
    assert report["results"][0]["status"] == "Saved"
    assert (tmp_path / intraday.relative_path).read_bytes() == original


def test_cli_action_workers_resume_progress_and_refresh(tmp_path, actions, capsys):
    app = DataPipeline(tmp_path)
    ids = [ingest(app, s).raw.dataset_id for s in ("AAA", "BBB")]
    args = ["--data-dir", str(tmp_path), "process-many", *ids, "--action-workers", "1", "--action-progress"]
    for flags, n_calls, hits in (([], 4, 0), ([], 4, 2), (["--refresh-actions"], 8, 0)):
        assert main([*args, *flags]) == 0
        streams = capsys.readouterr()
        assert len(json.loads(streams.out)["results"]) == 2
        assert f"2/2 tickers ({hits} cached, 0 failed)" in streams.err
        assert "tickers/min" in streams.err and "ETA" in streams.err
        assert len(actions) == n_calls


@pytest.mark.parametrize("command", ["process", "process-many"])
def test_cli_default_and_explicit_opt_out(tmp_path, actions, capsys, command):
    raw = ingest(DataPipeline(tmp_path)).raw
    args = ["--data-dir", str(tmp_path), command, raw.dataset_id]
    assert main(args) == 0
    data = json.loads(capsys.readouterr().out)
    assert (data["results"][0] if command == "process-many" else data)["adjustment_json"]
    recipe = tmp_path / "steps.json"
    recipe.write_text('[{"name":"scale_prices","version":"1","config":{"factor":2}}]')
    assert main([*args, "--processors", str(recipe), "--no-auto-adjust"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert not (data["results"][0] if command == "process-many" else data)["adjustment_json"]
    assert len(actions) == 2
