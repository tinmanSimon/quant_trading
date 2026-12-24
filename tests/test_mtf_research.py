"""Calendar, data quality, persistence and CLI integration for multi-timeframe runs."""

from datetime import UTC, date, datetime
from hashlib import sha256
import json
from pathlib import Path

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.schemas import OHLCV_SCHEMA
from research import PreflightError, Research, ResearchError
from research.cli import main
from research.instruments import Instrument, expected_bars
from research.runs import comparison_identity
from research.strategies import UnifiedStrategy, load_strategy, strategy_spec


def _at(day, hour=0, minute=0):
    return datetime(2024, 3, day, hour, minute, tzinfo=UTC)


def _feed(app, symbol, tf, *, omit=(), extra=(), first=7):
    """Friday closes at 21:00 UTC, Monday opens at 13:30 after the DST switch."""
    bars = expected_bars(Instrument(symbol), start=_at(first), end=_at(13), timeframe=tf)
    stamps = sorted([b.timestamp for b in bars if b.timestamp not in omit] + list(extra))
    rows = []
    for stamp in stamps:
        # A leads on Friday, B on Monday. A's first lower intraday close
        # is on Tuesday, when it no longer passes the prior-session screen.
        if tf == "1d":
            price = {7: 100., 8: 110., 11: 90., 12: 80.}[stamp.day] if symbol == "A" else float(100 + stamp.day)
        else:
            price = 90. if symbol == "A" and stamp.day == 12 else 100.
        rows.append((stamp, symbol, price, price, price, price, 1000.))
    request = DataRequest(symbol, _at(first), _at(13), provider="massive", timeframe=tf)
    return app.pipeline.ingest_frame(request, pl.DataFrame(rows, schema=OHLCV_SCHEMA, orient="row")).raw


def _strategy(execution="15m", **options):
    factors = [dict(id="m", name="momentum", lookback=1, timeframe="1d"),
               dict(id="difference", name="sma_distance", lookback=2, timeframe=execution)]
    stages = [
        dict(name="leaders", role="filter", timeframe="1d",
             condition=dict(op="top_n", weights=[dict(factor="m")], value=1)),
        dict(name="buy", role="entry", timeframe=execution, condition=dict(op="always"),
             depends_on=["leaders"]),
        dict(name="sell", role="exit", timeframe=execution, condition=dict(op="lt", factor="difference", value=0)),
    ]
    if execution == "5m":
        stages[1]["depends_on"] = ["confirm"]
        stages.append(dict(name="confirm", role="filter", timeframe="15m", condition=dict(op="always"), depends_on=["leaders"]))
    return UnifiedStrategy(execution_timeframe=execution, factors=factors, rules=stages, **options)


def _query(*symbols, **options):
    return dict(tickers=list(symbols), strategies=[_strategy(**options)],
                start=_at(11), end=_at(13), provider="massive")


@pytest.fixture
def app(tmp_path):
    return Research(tmp_path / "data", tmp_path / "runs")


def test_json_example_matches_dashboard_strategy_defaults():
    example = Path(__file__).parents[1] / "examples" / "signals.json"
    spec, = json.loads(example.read_text())
    assert load_strategy(spec).config == UnifiedStrategy().config


def test_signal_and_rebalance_share_daily_factors_but_trade_at_distinct_opens(app):
    for symbol in ("B", "A"):
        for timeframe in ("1d", "15m"):
            _feed(app, symbol, timeframe)
    signals = _strategy()
    targets = UnifiedStrategy(
        mode="portfolio", execution_timeframe="15m", factors=signals.factors,
        rules=signals.rules[:1], selection="leaders", weights=[dict(factor="m")],
        portfolio=dict(schedule=dict(name="daily", version="1", config={}),
                       portfolio=dict(name="equal_weight", version="1", config={"top_n": 1}),
                       max_turnover=2, max_position_weight=1, cash_reserve=0),
    )
    run = app.backtest(**dict(_query("A", "B"), strategies=[targets]))
    result, = app.load_run(run.run_id).results
    trading = app.backtest(**_query("A", "B")).results[0]
    # Friday's close can fund Monday's open. Monday's first intraday
    # signal, however, requires the full first 15 minutes.
    assert result.trades.select("symbol", "side", "timestamp").rows() == [
        ("A", "buy", _at(11, 13, 30)), ("A", "sell", _at(12, 13, 30)),
        ("B", "buy", _at(12, 13, 30))]
    assert trading.trades["timestamp"][0] == _at(11, 13, 45)
    assert result.factor_values.height == 4
    for evidence, decision, leader in zip(
        trading.trades.filter(pl.col("side") == "buy")["signal_evidence"],
        (_at(8, 21), _at(11, 20)), ("A", "B"), strict=True,
    ):
        screen = json.loads(evidence)["leaders"]
        rows = result.factor_values.filter(pl.col("decision_timestamp") == decision)
        selected, = rows.filter(pl.col("__selected")).to_dicts()
        assert selected["symbol"] == leader
        assert selected["m"] == screen["factors"]["m"]["value"]
        assert json.loads(selected["__closed_at"])["m"] == screen["closed_at"] == decision.isoformat()
        assert rows.filter(~pl.col("__selected"))["score"].to_list() == [None]


def _files(path):
    return {f: (f.stat().st_mtime_ns, sha256(f.read_bytes()).digest()) for f in path.rglob("*.parquet")}


def test_daily_screen_over_entire_universe_and_independent_overnight_exit(app, tmp_path):
    for symbol in ("B", "A"):
        _feed(app, symbol, "1d")
        _feed(app, symbol, "15m", extra=[_at(11, 12), _at(11, 21)])
    before = _files(tmp_path / "data")
    progress = []
    run = app.backtest(**_query("B", "A"), progress=progress.append)
    assert _files(tmp_path / "data") == before and len(before) == 4
    assert max(event.completed for event in progress if event.stage == "validation") == 4
    assert run.manifest["flow"] == "unified"
    assert run.manifest["lookbacks"] == {"15m": 2, "1d": 2}
    assert run.manifest["additional_feeds"]["1d"]["end"] == _at(11, 20).isoformat()
    assert sum(w.get("count", 0) for w in run.manifest["warnings"] if w["code"] == "extended_hours") == 4
    result, = app.load_run(run.run_id).results
    assert result.trades.select("symbol", "position_action", "timestamp").rows() == [
        ("A", "entry", _at(11, 13, 45)), ("A", "exit", _at(12, 13, 45)), ("B", "entry", _at(12, 13, 45))]
    assert result.completed_trades["exit_reason"].to_list() == ["signal"]
    entry, exit_order, _ = map(json.loads, result.trades["signal_evidence"])
    assert entry["leaders"]["closed_at"] == _at(8, 21).isoformat()
    assert exit_order["sell"]["passed"] and not exit_order["leaders"]["passed"]
    assert entry["buy"]["closed_at"] == _at(11, 13, 45).isoformat()
    assert result.open_positions["symbol"].to_list() == ["B"]
    spec, = run.manifest["strategies"]
    assert strategy_spec(load_strategy(spec)) == spec
    again = app.backtest(**dict(_query("B", "A"), strategies=[spec]))
    assert result.trades.equals(again.results[0].trades)
    assert app.compare_runs([run.run_id, again.run_id]).height == 2
    original = comparison_identity(app.load_run(run.run_id).manifest)
    run.manifest["additional_feeds"]["1d"]["sources"]["A"][0]["dataset_id"] = "changed"
    assert original != comparison_identity(run.manifest)


def test_cli_infers_execution_interval_and_waits_for_intraday_confirmation(app, tmp_path):
    for tf in ("1d", "15m", "5m"):
        _feed(app, "A", tf)
    path = tmp_path / "stages.json"
    path.write_text(json.dumps([strategy_spec(_strategy("5m"))]))
    assert main(["--data-dir", str(tmp_path / "data"), "--runs-dir", str(tmp_path / "runs"),
                 "backtest", "--provider", "massive", "--tickers", "A", "--start", "2024-03-11",
                 "--end", "2024-03-12", "--strategies", str(path)]) == 0
    run = app.load_run(app.list_runs()[0]["run_id"])
    assert run.manifest["timeframe"] == "5m"
    assert set(run.manifest["additional_feeds"]) == {"1d", "15m"}
    trade = run.results[0].trades.row(0, named=True)
    assert trade["timestamp"] == _at(11, 13, 45)
    evidence = json.loads(trade["signal_evidence"])
    assert evidence["confirm"]["closed_at"] == evidence["buy"]["closed_at"] == trade["timestamp"].isoformat()


def test_non_nested_intervals_keep_the_bar_available_at_the_intermediate_close(app):
    # At 18:05 the 18:00 90m result was unavailable to the 17:30 hourly
    # calculation. Only the earlier 16:30 90m bar can confirm that signal.
    for tf in ("90m", "1h", "5m"):
        _feed(app, "A", tf)
    stages = [
        dict(name="slow", role="filter", timeframe="90m", condition=dict(op="always")),
        dict(name="middle", role="filter", timeframe="1h", condition=dict(op="always"),
             depends_on=["slow"]),
        dict(name="buy", role="entry", timeframe="5m", condition=dict(op="always"),
             depends_on=["middle"]),
    ]
    strategy = UnifiedStrategy(execution_timeframe="5m", factors=[], rules=stages)
    run = app.backtest(["A"], strategies=[strategy], start=_at(11, 18, 5), end=_at(11, 18, 20),
                       provider="massive")
    assert run.results[0].trades["timestamp"].to_list() == [_at(11, 18, 5)]
    assert run.manifest["additional_feeds"]["90m"]["start"] == _at(11, 15).isoformat()
    evidence = json.loads(run.results[0].trades["signal_evidence"][0])
    assert evidence["slow"]["closed_at"] == _at(11, 16, 30).isoformat()
    assert evidence["middle"]["closed_at"] == _at(11, 17, 30).isoformat()


def test_preflight_names_each_feed_and_skips_bad_ticker_across_all_stages(app):
    for tf in ("1d", "15m"):
        _feed(app, "B", tf)
    _feed(app, "A", "1d", omit=[_at(8)])
    _feed(app, "A", "15m", omit=[_at(11, 14)], extra=[_at(11, 14, 1)])
    query = _query("A", "B")
    report = app.preflight(**query)
    assert {(i.ticker, i.message.split()[0], i.code) for i in report.issues} == {
        ("A", "1d", "missing_bars"), ("A", "15m", "missing_bars"), ("A", "15m", "unexpected_bars")}
    with pytest.raises(PreflightError):
        app.backtest(**query, skip_initial_missing_bars=True)
    assert app.list_runs() == []
    run = app.backtest(**query, skip_problematic_tickers=True)
    assert run.manifest["tickers"] == ["B"]
    assert set(run.manifest["additional_feeds"]["1d"]["sources"]) == {"B"}
    assert "1d" in run.manifest["skipped_tickers"]["A"] and "15m" in run.manifest["skipped_tickers"]["A"]
    assert any(note["code"] == "retrospective_ticker_exclusion" for note in run.manifest["warnings"])
    assert run.results[0].trades["symbol"].unique().to_list() == ["B"]


def test_shorter_daily_prefix_joins_on_first_eligible_session(app):
    _feed(app, "A", "1d", first=8)
    _feed(app, "A", "15m")
    query = _query("A")
    assert not app.preflight(**query).ok
    run = app.backtest(**query, skip_initial_missing_bars=True)
    assert run.manifest["effective_starts"]["A"] == _at(12, 13, 30).isoformat()
    assert run.results[0].trades["timestamp"][0] == _at(12, 13, 45)


def test_intraday_late_start_does_not_displace_eligible_morning_leader(app):
    for symbol in ("A", "B"):
        _feed(app, symbol, "1d")
        _feed(app, symbol, "15m", first=11 if symbol == "A" else 7)
    run = app.backtest(**_query("A", "B"), skip_initial_missing_bars=True)
    assert run.manifest["effective_starts"]["A"] == _at(11, 14).isoformat()
    assert run.results[0].trades.select("symbol", "timestamp").rows() == [("B", _at(11, 13, 45))]


def test_mid_session_start_uses_last_completed_intraday_ranking(app):
    for tf in ("15m", "5m"):
        _feed(app, "A", tf)
    strategy = UnifiedStrategy(execution_timeframe="5m", factors=[
        dict(id="m", name="momentum", timeframe="15m", lookback=1)], rules=[
        dict(name="rank", role="filter", timeframe="15m", condition=dict(op="top_n", weights=[dict(factor="m")], value=20)),
        dict(name="buy", role="entry", timeframe="5m", condition=dict(op="always"), depends_on=["rank"]),
    ])
    run = app.backtest(["A"], strategies=[strategy], start=_at(11, 14, 5), end=_at(11, 14, 15),
                       provider="massive")
    assert run.results[0].trades["timestamp"].to_list() == [_at(11, 14, 5)]


def test_pinned_adjustment_lineage_for_both_feeds_and_no_unfinished_daily_dependency(app, tmp_path):
    snapshot = ActionSnapshot(
        "massive", date(2024, 3, 13), _at(14),
        (ActionCoverage("A", date(2024, 3, 1), date(2024, 3, 13),
                        source_basis="unadjusted", security_id="security-A"),), ())
    raw = [_feed(app, "A", tf) for tf in ("1d", "15m")]
    daily, intraday = [app.pipeline.process(r.dataset_id, processors=[AdjustCorporateActions(snapshot)]) for r in raw]
    assert daily.pipeline_id == intraday.pipeline_id
    before = _files(tmp_path / "data")
    query = dict(_query("A"), layer="processed", pipeline_id=daily.pipeline_id,
                 end=_at(11, 15), as_of=_at(11, 15))
    assert not app.preflight(**query).ok
    run = app.backtest(**query, research_mode="adjusted_price")
    assert run.manifest["additional_feeds"]["1d"]["end"] == _at(8, 21).isoformat()
    shared = query.pop("pipeline_id")
    explicit = app.backtest(**query, pipeline_ids={"15m": shared, "1d": shared}, research_mode="adjusted_price")
    assert "processors" not in explicit.manifest["additional_feeds"]["1d"]
    assert app.compare_runs([run.run_id, explicit.run_id]).height == 2
    for source, parent in zip([run.manifest["additional_feeds"]["1d"], run.manifest], raw):
        assert source["parent_sources"]["A"][0]["dataset_id"] == parent.dataset_id
        assert source["sources"]["A"][0]["pipeline_id"] == daily.pipeline_id
    assert _files(tmp_path / "data") == before


def test_configuration_errors_before_reading_any_market_data(app):
    query = _query("A")
    for kwargs, match in [({"timeframe": "5m"}, "execution timeframe"),
                          ({"allocation_mode": "initial_split"}, "shared allocation"),
                          ({"calendar": "XLON"}, "XNYS"),
                          ({"strategies": []}, "at least one strategy")]:
        with pytest.raises(ResearchError, match=match):
            app.backtest(**dict(query, **kwargs))
    assert not app.list_runs()
