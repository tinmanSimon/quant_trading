"""Use one Massive source and a different processed recipe for each clock."""

from dataclasses import replace
from datetime import date
import json

import pytest

from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.processing import ResampleRegularHours1h, ResampleRegularHours4h, ScalePrices, load_pipeline
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import PreflightError, Research, ResearchError, UnifiedStrategy
from test_mtf_research import _at, _feed
from test_strategy_snapshots import _single


def _three_clocks():
    return UnifiedStrategy(
        execution_timeframe="15m",
        factors=[dict(id=tf, name="close", timeframe=tf) for tf in ("15m", "1h", "4h")],
        rules=[
            dict(name="slow", role="filter", timeframe="4h",
                 condition=dict(op="lt", factor="4h", value=95)),
            dict(name="confirm", role="filter", timeframe="1h", depends_on=["slow"],
                 condition=dict(op="lt", factor="1h", value=95)),
            dict(name="buy", role="entry", depends_on=["confirm"],
                 condition=dict(op="lt", factor="15m", value=95)),
        ],
    )


@pytest.fixture
def market(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    raw = _feed(app, "A", "15m")
    snapshot = ActionSnapshot(
        "massive", _at(13).date(), _at(14),
        (ActionCoverage("A", date(2024, 3, 1), _at(13).date(),
                        source_basis="unadjusted", security_id="security-A"),), (),
    )
    adjustment = AdjustCorporateActions(snapshot)
    hourly = ResampleRegularHours1h.for_dates(_at(7).date(), _at(12).date())
    four = ResampleRegularHours4h(hourly.sessions)
    pipelines = {}
    for steps in ([adjustment], [adjustment, hourly], [adjustment, four]):
        item = app.pipeline.process(raw.dataset_id, processors=steps)
        pipelines[item.request.timeframe] = item.pipeline_id
    query = dict(tickers=["A"], start=_at(11), end=_at(13), provider="massive",
                 layer="processed", research_mode="adjusted_price", pipeline_ids=pipelines)
    return app, query, raw.dataset_id, adjustment, four


def test_three_processed_feeds_use_completed_closes_and_preserve_lineage(market):
    app, query, raw_id, *_ = market
    pipelines = query["pipeline_ids"]
    assert len(set(pipelines.values())) == 3
    strategies = [_three_clocks()]
    report = app.preflight(**query, strategies=strategies)
    assert report.ok, report.issues
    run = app.backtest(**query, strategies=strategies)
    saved = app.load_run(run.run_id)
    assert (run.path / "manifest.json").read_text().count('"snapshot":') == 1
    assert saved.manifest["additional_feeds"] == run.manifest["additional_feeds"]
    assert saved.manifest["pipeline_ids"] == pipelines
    feeds = {"15m": saved.manifest, **saved.manifest["additional_feeds"]}
    for tf, pipeline_id in pipelines.items():
        assert feeds[tf]["pipeline_id"] == pipeline_id
        assert load_pipeline(feeds[tf]["processors"]).fingerprint == pipeline_id
        assert feeds[tf]["sources"]["A"][0]["pipeline_id"] == pipeline_id
        assert feeds[tf]["parent_sources"]["A"][0]["dataset_id"] == raw_id
    # Tuesday drops to 90 at the open. Wait until the first 4h bar closes.
    trades = saved.results[0].trades
    assert trades.select("side", "timestamp", "price").rows() == [("buy", _at(12, 17, 30), 90.)]
    evidence = json.loads(trades["signal_evidence"].item())
    for name in ("slow", "confirm", "buy"):
        assert evidence[name]["closed_at"] == _at(12, 17, 30).isoformat()


@pytest.mark.parametrize(("options", "error"), [
    (dict(layer="raw", pipeline_ids={}), "requires layer='processed'"),
    (dict(pipeline_id="shared", pipeline_ids={}), "either one pipeline_id"),
    (dict(pipeline_ids="shared"), "must map"),
    (dict(pipeline_ids={"15m": "fast", "1h": "mid"}), "missing 4h"),
    (dict(pipeline_ids={"15m": "fast", "1h": "mid", "4h": "slow", "1d": "other"}), "unused 1d"),
    (dict(pipeline_ids={"60m": "hour", "1h": "hour"}), "Duplicate.*1h"),
    (dict(pipeline_ids={"bad": "id"}), "Invalid pipeline_ids"),
    (dict(pipeline_ids={"4h": "  "}), "nonempty"),
    (dict(pipeline_ids={"4h": None}), "nonempty"),
])
def test_invalid_selections_fail_before_reading_data(tmp_path, options, error):
    app = Research(tmp_path / "data", tmp_path / "runs")
    with pytest.raises(ResearchError, match=error):
        app.preflight(["A"], start=_at(11), end=_at(13), strategies=[_three_clocks()],
                      **{"layer": "processed", **options})


def test_aliases_are_normalized_and_wrong_pipeline_never_falls_back(market):
    app, query, *_ = market
    fast, mid, slow = query["pipeline_ids"].values()
    aliases = {"15m": fast, "60m": mid, "240m": slow}
    run = app.backtest(**dict(query, pipeline_ids=aliases), strategies=[_three_clocks()])
    assert run.manifest["pipeline_ids"] == query["pipeline_ids"]
    query["pipeline_ids"]["4h"] = fast
    report = app.preflight(**query, strategies=[_three_clocks()])
    assert not report.ok and all("4h" in issue.message for issue in report.issues)
    with pytest.raises(PreflightError):
        app.backtest(**query, strategies=[_three_clocks()])


def test_mismatched_scale_is_rejected_even_with_matching_basis_and_adjustment(market):
    app, query, raw_id, adjustment, four = market
    for steps in ([ScalePrices(2)], [ScalePrices(2), ResampleRegularHours1h(four.sessions)],
                  [ScalePrices(3), four]):
        item = app.pipeline.process(raw_id, processors=[adjustment, *steps])
        query["pipeline_ids"][item.request.timeframe] = item.pipeline_id
    with pytest.raises(ResearchError, match="4h.*price_transformations"):
        app.preflight(**query, strategies=[_three_clocks()])


@pytest.mark.parametrize("mismatch", ["price_basis", "corporate_action_adjustment"])
def test_incompatible_four_hour_prices_are_rejected(market, mismatch):
    app, query, raw_id, adjustment, four = market
    if mismatch == "price_basis":
        steps = [adjustment, ScalePrices(2), four]
    else:
        steps = [AdjustCorporateActions(replace(adjustment.snapshot, reference_date=_at(12).date())), four]
    incompatible = app.pipeline.process(raw_id, processors=steps)
    query["pipeline_ids"]["4h"] = incompatible.pipeline_id
    with pytest.raises(ResearchError, match=f"4h.*{mismatch}"):
        app.backtest(**query, strategies=[_three_clocks()])
    assert not app.list_runs()


def test_mixed_execution_batch_preserves_per_strategy_pipeline_and_trades(market):
    app, query, *_ = market
    strategies = [_single("4h", 1), _three_clocks(), _single("1h", 1)]
    run = app.backtest(**query, strategies=strategies)
    saved = app.load_run(run.run_id)
    assert saved.manifest["pipeline_id"] == query["pipeline_ids"]["15m"]
    assert saved.manifest["pipeline_ids"] == query["pipeline_ids"]
    for result, strategy, details in zip(saved.results, strategies, saved.manifest["strategy_runs"], strict=True):
        tf = strategy.execution_timeframe
        required = {key: query["pipeline_ids"][key] for key in strategy.lookbacks}
        assert result.metadata["pipeline_id"] == details["pipeline_id"] == required[tf]
        assert result.metadata["pipeline_ids"] == details["pipeline_ids"] == required
        solo = app.backtest(**dict(query, pipeline_ids=required), strategies=[strategy])
        assert result.trades.height and result.trades.equals(solo.results[0].trades)
