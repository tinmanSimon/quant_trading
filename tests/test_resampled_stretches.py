"""A gap in a resampled signal feed must not erase a ticker's valid history."""

from base64 import b64decode
from datetime import timedelta

import numpy as np
import polars as pl
import pytest

from data_pipeline import DataRequest, FetchQuality, OmittedBar
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.processing import Pipeline, ResampleRegularHours1h, ResampleRegularHours4h
from data_pipeline.processing.processors.intraday import ResamplingWarning
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research, UnifiedStrategy
from research.availability import resampled_record
from research.datasets import prepare_snapshot
from research.errors import PreflightError
from research.instruments import Instrument, expected_bars
from test_mtf_research import _at, _feed
from test_research_source_coverage import START, SECOND, END, prices


def _market(tmp_path, missing):
    app = Research(tmp_path / "data", tmp_path / "runs")
    raw = _feed(app, "A", "15m", omit=missing)
    adjustment = AdjustCorporateActions(ActionSnapshot(
        "massive", _at(13).date(), _at(14),
        (ActionCoverage("A", _at(1).date(), _at(13).date(),
                        source_basis="unadjusted", security_id="security-A"),), (),
    ))
    hourly = ResampleRegularHours1h.for_dates(
        _at(7).date(), _at(12).date(), incomplete="aggregate_available",
    )
    execution = app.pipeline.process(raw.dataset_id, processors=[adjustment])
    with pytest.warns(ResamplingWarning):
        auxiliary = app.pipeline.process(raw.dataset_id, processors=[hourly, adjustment])
    strategy = UnifiedStrategy(
        execution_timeframe="15m",
        factors=[dict(id="mean", name="sma", timeframe="1h", lookback=2)],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="mean", value=0)),
               dict(name="sell", role="exit", condition=dict(op="always"))],
    )
    return app, dict(
        tickers=["A"], strategies=[strategy], provider="massive", start=_at(11), end=_at(12),
        layer="processed", research_mode="adjusted_price", fill_isolated_intraday_bars=True,
        pipeline_ids={"15m": execution.pipeline_id, "1h": auxiliary.pipeline_id},
    )


def test_missing_hour_keeps_prior_trades_and_restarts_hourly_warmup(tmp_path):
    gap = _at(11, 15, 30)
    app, options = _market(tmp_path, [gap + timedelta(minutes=15 * n) for n in range(4)])
    assert not app.preflight(**options).ok
    options["trade_valid_stretches"] = True
    prior = app.backtest(**dict(options, end=gap)).results[0]
    run = app.backtest(**options)
    saved = app.load_run(run.run_id)
    assert saved.manifest["additional_feeds"]["1h"]["unavailable_bars"] == {"A": [gap.isoformat()]}
    trades = saved.results[0].trades
    assert prior.trades.height > 0
    assert trades.filter(pl.col("timestamp") < gap).equals(prior.trades)
    # The first two fresh hours close at 17:30 and 18:30 UTC.
    assert trades.filter(pl.col("timestamp") >= gap).select("side", "timestamp").row(0) == (
        "buy", _at(11, 18, 30),
    )


def test_batch_only_waits_for_the_history_each_strategy_needs(tmp_path):
    gap = _at(11, 15, 30)
    app, options = _market(tmp_path, [gap + timedelta(minutes=15 * n) for n in range(4)])
    options["strategies"].append(UnifiedStrategy(
        execution_timeframe="15m", factors=[],
        rules=[dict(name="buy", role="entry", condition=dict(op="always")),
               dict(name="sell", role="exit", condition=dict(op="always"))],
    ))
    hourly, native = app.backtest(**options, trade_valid_stretches=True).results
    after_gap = (pl.col("timestamp") >= gap) & (pl.col("side") == "buy")
    assert native.trades.filter(after_gap)["timestamp"][0] == _at(11, 16, 45)
    assert hourly.trades.filter(after_gap)["timestamp"][0] == _at(11, 18, 30)


@pytest.mark.parametrize(("missing", "first_buy"), [
    (_at(11, 13, 45), _at(11, 14, 30)),
    (_at(11, 14, 15), _at(11, 15, 30)),
])
def test_partial_hour_counts_for_history_but_decision_requires_final_quarter(tmp_path, missing, first_buy):
    app, options = _market(tmp_path, [missing])
    assert not app.preflight(**options).ok
    # Repeat to check that validation receipts cannot turn a stale close into a signal.
    for _ in range(2):
        run = app.backtest(**options, trade_valid_stretches=True)
        feed = run.manifest["additional_feeds"]["1h"]
        label = _at(11, 13, 30).isoformat()
        assert feed["unavailable_bars"] == feed["synthetic_bars"] == {}
        assert feed["partial_bars"] == {"A": [label]}
        assert feed["stale_closes"] == ({"A": [label]} if missing.minute == 15 else {})
        assert run.results[0].trades["timestamp"][0] == first_buy


def test_execution_feed_cannot_trade_a_partial_bar_even_in_mixed_batch(tmp_path):
    app, options = _market(tmp_path, [_at(11, 13, 30)])
    options["strategies"].append(UnifiedStrategy(
        execution_timeframe="1h", factors=[],
        rules=[dict(name="buy", role="entry", condition=dict(op="always"))],
    ))
    report = app.preflight(**options, trade_valid_stretches=True)
    assert any("Execution bar has incomplete raw source coverage" in i.message for i in report.issues)


@pytest.mark.parametrize("gap", ["source_only", "output_only", "reported", "trailing"])
def test_stretches_do_not_hide_invalid_4h_output_or_reported_omissions(tmp_path, gap):
    app = Research(tmp_path / "data", tmp_path / "runs")
    frame = prices("15m")
    missing = frame["timestamp"][16]
    quality = None
    if gap == "source_only":
        frame = frame.filter((pl.col("timestamp") < missing) | (pl.col("timestamp") >= SECOND))
    if gap == "reported":
        quality = FetchQuality(status="reported", omitted_bars=(OmittedBar(missing, "invalid"),))
        frame = frame.filter(pl.col("timestamp") != missing)
    raw = app.pipeline.store.write_raw(DataRequest("AAPL", START, END, timeframe="15m"),
                                       frame, quality=quality)
    step = ResampleRegularHours4h.for_dates(START.date(), SECOND.date(), incomplete="aggregate_available")
    recipe = Pipeline([step])
    output = prices("4h")
    if gap == "output_only":
        output = output.filter(pl.col("timestamp") != missing)
    if gap == "trailing":
        output = output.head(-1)
    item = app.pipeline.store.write_processed(
        raw.dataset_id, output, pipeline_id=recipe.fingerprint, processors_json=recipe.canonical_json,
        output_contract=step.output_contract(raw.contract),
    )
    expected = {"source_only": "lacks required 15m inputs", "reported": "Explicitly omitted"}.get(
        gap, "Missing resampled output")
    with pytest.raises(PreflightError, match=expected):
        prepare_snapshot(app.pipeline, tickers=["AAPL"], timeframe="4h", start=START, end=END,
                         lookback=0, layer="processed", pipeline_id=item.pipeline_id,
                         signal_feed=True, trade_valid_stretches=True)


def test_dropped_partial_is_a_break_even_with_isolated_fills_enabled(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    raw = _feed(app, "A", "15m", omit=[_at(11, 16, 0)])
    step = ResampleRegularHours1h.for_dates(_at(7).date(), _at(12).date(), incomplete="drop")
    with pytest.warns(ResamplingWarning):
        item = app.pipeline.process(raw.dataset_id, processors=[step], adjust_corporate_actions=False)
    options = dict(tickers=["A"], provider="massive", timeframe="1h",
                   start=_at(11), end=_at(12), lookback=0, layer="processed",
                   pipeline_id=item.pipeline_id, trade_valid_stretches=True,
                   fill_isolated_intraday_bars=True)
    with pytest.raises(PreflightError, match="Execution bar has incomplete"):
        prepare_snapshot(app.pipeline, **options)
    feed = prepare_snapshot(app.pipeline, signal_feed=True, **options)
    assert feed.manifest["unavailable_bars"] == {"A": [_at(11, 15, 30).isoformat()]}
    assert feed.manifest["synthetic_bars"] == {}
    assert feed.frames["A"]["volume"][2] == 0
    assert not feed.availability["A"][2] and not feed.observed["A"][2]


def test_long_partial_records_keep_exact_labels_separate_from_stale_closes():
    bars = expected_bars(Instrument("A"), start=START, end=END + timedelta(days=80), timeframe="4h")
    for selected in (bars[1:90], bars[2:70]):
        labels = {bar.timestamp for bar in selected}
        record = resampled_record(bars, labels)
        packed = np.frombuffer(b64decode(record["packed_bits_big_endian_base64"]), dtype=np.uint8)
        mask = np.unpackbits(packed, count=record["slots"])
        assert record["count"] == len(labels) > 64
        assert {bar.timestamp for bar, bit in zip(bars, mask, strict=True) if bit} == labels
