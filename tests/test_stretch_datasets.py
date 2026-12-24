"""Calendar and source guarantees for snapshots with intermittent trading."""

from datetime import timedelta

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataRequest, FetchQuality, OmittedBar
from data_pipeline.processing import Pipeline, ScalePrices
from research.datasets import prepare_snapshot
from research.errors import PreflightError, ResearchError
from test_research_source_coverage import END, SECOND, START, prices


@pytest.mark.parametrize("processed", [False, True])
@pytest.mark.parametrize("fill", [False, True])
def test_stretch_masks_distinguish_valuation_history_and_real_bars(tmp_path, processed, fill):
    pipeline = DataPipeline(tmp_path)
    full = prices("15m").with_columns(pl.col("close") + pl.int_range(pl.len()) / 100)
    stamps = full["timestamp"].to_list()
    absent = [6, 8, 9, 25, 26, 50, 51]
    source = full.filter(~pl.int_range(pl.len()).is_in([0, 1, *absent]))
    raw = pipeline.ingest_frame(DataRequest("AAPL", START, END, timeframe="15m"), source).raw
    options = dict(tickers=["AAPL"], timeframe="15m", start=START, end=END,
                   lookback=0, fill_isolated_intraday_bars=fill)
    if processed:
        output = pipeline.process(raw.dataset_id, processors=[ScalePrices(1)])
        options.update(layer="processed", pipeline_id=output.pipeline_id)

    unavailable = absent[1:] if fill else absent
    for _ in range(2):
        snapshot = prepare_snapshot(pipeline, **options, trade_valid_stretches=True)
        frame = snapshot.frames["AAPL"]
        assert frame["timestamp"].to_list() == stamps[2:]
        assert [b.timestamp for b in snapshot.bars["AAPL"]] == stamps[2:]
        assert snapshot.manifest["skip_initial_missing_bars"]
        assert snapshot.manifest["unavailable_bars"] == {"AAPL": [stamps[i].isoformat() for i in unavailable]}
        if fill:
            assert snapshot.manifest["synthetic_bars"] == {"AAPL": [stamps[6].isoformat()]}
        assert snapshot.observed["AAPL"].tolist() == [i not in absent for i in range(2, 52)]
        assert snapshot.availability["AAPL"].tolist() == [i not in unavailable for i in range(2, 52)]
        for i in absent:
            previous = max(j for j in range(i) if j not in absent)
            assert frame.row(i - 2) == (stamps[i], "AAPL", *([full["close"][previous]] * 4), 0.0)
    assert pipeline.read_dataset(raw.dataset_id).equals(source)
    with pytest.raises(PreflightError):
        prepare_snapshot(pipeline, **options, skip_initial_missing_bars=True)


@pytest.mark.parametrize("processed", [False, True])
def test_daily_holes_are_always_unavailable_and_use_last_close(tmp_path, processed):
    pipeline = DataPipeline(tmp_path)
    end = END + timedelta(days=2)
    source = prices("1d").with_columns(pl.Series("timestamp", [START, END]))
    raw = pipeline.ingest_frame(DataRequest("AAPL", START, end, timeframe="1d"), source).raw
    options = dict(tickers=["AAPL"], timeframe="1d", start=START, end=end, lookback=0,
                   trade_valid_stretches=True, fill_isolated_intraday_bars=True)
    if processed:
        output = pipeline.process(raw.dataset_id, processors=[ScalePrices(1)])
        options.update(layer="processed", pipeline_id=output.pipeline_id)
    snapshot = prepare_snapshot(pipeline, **options)
    assert snapshot.availability["AAPL"].tolist() == snapshot.observed["AAPL"].tolist() == [True, False] * 2
    assert snapshot.manifest["unavailable_bars"] == {"AAPL": [SECOND.isoformat(), (end - timedelta(days=1)).isoformat()]}
    assert "synthetic_bars" not in snapshot.manifest
    assert snapshot.frames["AAPL"]["volume"].to_list() == [10., 0.] * 2


def test_trailing_raw_bar_cannot_be_hidden_by_shorter_processed_output(tmp_path):
    pipeline = DataPipeline(tmp_path)
    source = prices("15m")
    raw = pipeline.ingest_frame(DataRequest("AAPL", START, END, timeframe="15m"), source).raw
    configured = Pipeline([ScalePrices(1)])
    output = pipeline.store.write_processed(raw.dataset_id, source.head(-1), pipeline_id=configured.fingerprint,
                                            processors_json=configured.canonical_json)
    with pytest.raises(PreflightError, match="observed native raw bar"):
        prepare_snapshot(pipeline, tickers=["AAPL"], timeframe="15m", start=START, end=END, lookback=0,
                         trade_valid_stretches=True, layer="processed", pipeline_id=output.pipeline_id)


def test_stretches_keep_reported_omissions_strict_and_reject_non_boolean(tmp_path):
    pipeline = DataPipeline(tmp_path)
    source = prices("15m")
    quality = FetchQuality(status="reported", omitted_bars=(OmittedBar(source["timestamp"][-1], "invalid"),))
    pipeline.store.write_raw(DataRequest("AAPL", START, END, timeframe="15m"), source.head(-1), quality=quality)
    options = dict(tickers=["AAPL"], timeframe="15m", start=START, end=END, lookback=0)
    with pytest.raises(PreflightError, match="Explicitly omitted"):
        prepare_snapshot(pipeline, **options, trade_valid_stretches=True)
    with pytest.raises(ResearchError, match="trade_valid_stretches must be a boolean"):
        prepare_snapshot(pipeline, **options, trade_valid_stretches=1)
