"""Optional intraday repairs are local to the snapshot and cannot provide fills."""

from datetime import timedelta

import polars as pl
import pytest

from data_pipeline import DataRequest, FetchQuality, OmittedBar
from research import PreflightError, Research, ResearchError, UnifiedStrategy
from research.datasets import prepare_snapshot
from research.runs import comparison_identity
from test_mtf_research import _at, _feed, _query
from test_research_source_coverage import END, SECOND, START, adjustment, prices


@pytest.mark.parametrize("adjusted", [False, True])
def test_isolated_warmup_and_execution_holes_use_real_previous_close(tmp_path, adjusted):
    app = Research(tmp_path / "data", tmp_path / "runs")
    frame = prices("15m").with_columns(
        pl.col("close") + pl.int_range(pl.len()) / 100,
    )
    stamps = frame["timestamp"].to_list()
    indices = [24, 27, 29]
    gaps = [stamps[i] for i in indices]
    source = frame.filter(~pl.int_range(pl.len()).is_in(indices))
    provider = "databento-xnas.itch" if adjusted else "yahoo"
    raw = app.pipeline.ingest_frame(DataRequest("AAPL", START, END, timeframe="15m", provider=provider), source).raw
    options = dict(tickers=["AAPL"], provider=provider, timeframe="15m", start=SECOND, end=END)
    if adjusted:
        output = app.pipeline.process(raw.dataset_id, processors=[adjustment()])
        options.update(layer="processed", pipeline_id=output.pipeline_id, research_mode="adjusted_price")

    # Three warm-up bars bring in the first gap from the preceding session.
    for _ in range(2):
        snapshot = prepare_snapshot(app.pipeline, **options, lookback=3, fill_isolated_intraday_bars=True)
        filled = snapshot.frames["AAPL"]
        assert filled["timestamp"].to_list() == stamps[23:]
        for i in indices:
            previous_close = frame["close"][i - 1]
            assert filled.row(i - 23) == (stamps[i], "AAPL", *([previous_close] * 4), 0.0)
        assert filled.filter(pl.col("volume") > 0).equals(source.filter(pl.col("timestamp") >= stamps[23]))
        assert snapshot.manifest["synthetic_bars"] == {"AAPL": [t.isoformat() for t in gaps]}
    assert app.pipeline.read_dataset(raw.dataset_id).equals(source)
    if adjusted:
        assert app.pipeline.read_dataset(output.dataset_id).equals(source)
    with pytest.raises(PreflightError):
        prepare_snapshot(app.pipeline, **options, lookback=3)

    strategy = UnifiedStrategy(
        execution_timeframe="15m", factors=[dict(id="mean", name="sma", lookback=3)],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="mean", value=0)),
               dict(name="sell", role="exit", condition=dict(op="always"))],
    )
    options.update(strategies=[strategy], fill_isolated_intraday_bars=True)
    report = app.preflight(**options)
    assert report.ok and any(w["code"] == "synthetic_bars" and w["count"] == 3 for w in report.warnings)
    run = app.backtest(**options)
    restored = app.load_run(run.run_id)
    assert restored.manifest["synthetic_bars"] == snapshot.manifest["synthetic_bars"]
    assert comparison_identity(run.manifest) != comparison_identity(dict(run.manifest, fill_isolated_intraday_bars=False))
    result, = restored.results
    assert result.orders.filter(pl.col("bar_timestamp").is_in(gaps))["reason"].to_list() == [
        "no_reported_volume", "no_reported_volume",
    ]
    assert result.trades.height > 0
    assert set(result.trades["bar_timestamp"]).isdisjoint(gaps)


@pytest.mark.parametrize("indices", [(0,), (51,), (25,), (26,), (4, 5), (3, 5, 6)])
def test_fill_cannot_bridge_boundaries_or_consecutive_gaps(tmp_path, indices):
    app = Research(tmp_path / "data", tmp_path / "runs")
    frame = prices("15m")
    app.pipeline.ingest_frame(DataRequest("AAPL", START, END, timeframe="15m"),
                              frame.filter(~pl.int_range(pl.len()).is_in(indices)))
    with pytest.raises(PreflightError, match="required trading/warm-up bars"):
        prepare_snapshot(app.pipeline, tickers=["AAPL"], timeframe="15m", start=START,
                         end=END, lookback=0, fill_isolated_intraday_bars=True)


def test_omitted_bad_bar_and_daily_gap_remain_strict(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    frame = prices("15m")
    missing = frame["timestamp"][4]
    reason = OmittedBar(missing, "invalid_bar: negative volume")
    quality = FetchQuality(status="reported", skip_invalid_bars=True, omitted_bars=(reason,))
    app.pipeline.store.write_raw(DataRequest("AAPL", START, END, timeframe="15m"),
                                 frame.filter(pl.col("timestamp") != missing), quality=quality)
    end = END + timedelta(days=1)
    daily = prices("1d").with_columns(pl.Series("timestamp", [START, END]))
    app.pipeline.ingest_frame(DataRequest("AAPL", START, end, timeframe="1d"), daily)
    for tf, last in [("15m", END), ("1d", end)]:
        with pytest.raises(PreflightError, match="Missing 1 required"):
            prepare_snapshot(app.pipeline, tickers=["AAPL"], timeframe=tf, start=START, end=last,
                             lookback=0, fill_isolated_intraday_bars=True)
    with pytest.raises(ResearchError, match="must be a boolean"):
        prepare_snapshot(app.pipeline, tickers=["AAPL"], timeframe="15m", start=START,
                         end=END, lookback=0, fill_isolated_intraday_bars="no")


def test_supplemental_gaps_only_recorded_for_included_tickers(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    missing = _at(11, 15)
    for symbol in ("A", "B"):
        _feed(app, symbol, "5m")
        _feed(app, symbol, "15m", omit=[missing])
        _feed(app, symbol, "1d", omit=[_at(11)] if symbol == "B" else [])
    run = app.backtest(**_query("A", "B", execution="5m"), skip_problematic_tickers=True,
                       fill_isolated_intraday_bars=True)
    assert run.manifest["tickers"] == ["A"]
    assert run.manifest["synthetic_bars"] == {}
    assert run.manifest["additional_feeds"]["15m"]["synthetic_bars"] == {"A": [missing.isoformat()]}
    warnings = [w for w in run.manifest["warnings"] if w["code"] == "synthetic_bars"]
    assert [(w["ticker"], w["timeframe"], w["count"]) for w in warnings] == [("A", "15m", 1)]
