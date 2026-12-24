"""Massive 15-minute bars aggregated on the XNYS regular-session clock."""

from dataclasses import replace
from datetime import date, timedelta

import polars as pl
import pytest

from backtest_helpers import rising
from data_pipeline import DataRequest, OHLCV_SCHEMA
from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing import (
    DataContract, Pipeline, ResampleRegularHours1h, ResampleRegularHours4h,
    discover_processors, load_pipeline,
)
from data_pipeline.processing.processors.intraday import ResamplingWarning
from data_pipeline.providers import MassiveProvider
from research import Research


STEP = timedelta(minutes=15)
DAY = date(2024, 3, 8)
EARLY = date(2024, 11, 29)
SOURCE = DataContract("15m")
PROCESSORS = [(ResampleRegularHours1h, "1h"), (ResampleRegularHours4h, "4h")]


def bars(sessions, *, padding=0):
    rows = []
    for session in sessions:
        count = (session.close - session.open) // STEP
        for i in range(-padding, count + padding):
            high, low = (150, 50) if i == 1 else (102 + i, 99 + i)
            rows.append((session.open + i * STEP, "AAPL", 100 + i, high, low, 101 + i, 10))
    return pl.DataFrame(rows, schema=OHLCV_SCHEMA, orient="row")


@pytest.mark.parametrize("cls,day,sizes", [
    (ResampleRegularHours1h, DAY, [4, 4, 4, 4, 4, 4, 2]),
    (ResampleRegularHours4h, DAY, [16, 10]),
    (ResampleRegularHours1h, EARLY, [4, 4, 4, 2]),
    (ResampleRegularHours4h, EARLY, [14]),
])
def test_regular_session_ohlcv_includes_short_final_interval(cls, day, sizes):
    processor = cls.for_dates(day, day)
    session, = processor.sessions
    with pytest.warns(ResamplingWarning, match="Excluded 2"):
        output = processor.transform(bars(processor.sessions, padding=1), SOURCE).frame
    assert output.height == len(sizes)
    first = 0
    for row, size in zip(output.iter_rows(), sizes, strict=True):
        end = first + size
        high, low = (150, 50) if first == 0 else (101 + end, 99 + first)
        assert row == (session.open + first * STEP, "AAPL", 100 + first, high, low, 100 + end, 10 * size)
        first = end
    assert session.open + first * STEP == session.close


@pytest.mark.parametrize("cls,minutes", [(ResampleRegularHours1h, 60), (ResampleRegularHours4h, 240)])
def test_gap_policies_count_quarter_hours_and_reject_off_grid_input(cls, minutes):
    processor = cls.for_dates(DAY, DAY)
    source = bars(processor.sessions)
    with pytest.raises(ProcessingError, match="grid"):
        processor.transform(source.with_columns(pl.col("timestamp") + timedelta(minutes=1)), SOURCE)
    missing = source.slice(1)
    with pytest.raises(ProcessingError, match="incomplete"):
        processor.transform(missing, SOURCE)
    assert processor.quality_report(missing).select(
        "expected_minutes", "observed_minutes", "missing_minutes"
    ).rows() == [(minutes, minutes - 15, 15)]
    with pytest.warns(ResamplingWarning, match="Dropped 1 .*1 missing 15m bar"):
        dropped = replace(processor, incomplete="drop").transform(missing, SOURCE).frame
    assert dropped["timestamp"][0] == processor.sessions[0].open + timedelta(minutes=minutes)
    # Leave only part of the first interval. Empty intervals must stay absent.
    partial = missing.head(minutes // 15 - 1)
    with pytest.warns(ResamplingWarning, match="empty"):
        kept = replace(processor, incomplete="aggregate_available").transform(partial, SOURCE).frame
    assert kept.select("timestamp", "open", "volume").rows() == [
        (processor.sessions[0].open, 101, 10 * partial.height),
    ]


@pytest.mark.parametrize("cls,timeframe", PROCESSORS)
def test_massive_recipe_roundtrip_and_processed_preflight_across_dst(tmp_path, monkeypatch, cls, timeframe):
    processor = cls.for_dates(DAY, date(2024, 3, 11))
    friday, monday = processor.sessions
    assert (friday.open.hour, monday.open.hour) == (14, 13)
    definition = discover_processors().definition(f"resample_regular_hours_{timeframe}", "1")
    assert definition.schema["properties"]["sessions"]["regular_only"]
    with pytest.raises(ProcessingError, match="15m"):
        processor.output_contract(DataContract("1m"))
    recipe = Pipeline([processor])
    restored = load_pipeline(recipe.canonical_json)
    assert recipe.fingerprint == restored.fingerprint
    # Keep Massive's default adjustment step enabled, with no external requests.
    monkeypatch.setenv("MASSIVE_API_KEY", "fixture")
    monkeypatch.setattr(MassiveProvider, "_get_page", lambda *args, **kwargs: {"status": "OK", "results": []})
    research = Research(tmp_path / "data", tmp_path / "runs")
    request = DataRequest("AAPL", friday.open, monday.close, timeframe="15m", provider="massive")
    raw = research.pipeline.ingest_frame(request, bars(processor.sessions)).raw
    saved = research.pipeline.process(raw.dataset_id, processors=restored)
    assert saved.parent_ids == (raw.dataset_id,)
    assert saved.request.timeframe == timeframe and saved.adjustment_json
    report = research.preflight(
        ["AAPL"], provider="massive", strategies=[rising(timeframe)], timeframe=timeframe,
        start=monday.open, end=monday.close, layer="processed", pipeline_id=saved.pipeline_id,
        research_mode="adjusted_price",
    )
    assert report.ok, report.issues
