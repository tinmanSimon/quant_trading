"""One selected Python strategy determines its execution interval and input feeds."""

from datetime import UTC, date, datetime, timedelta
import json
from types import SimpleNamespace

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.processing import ResampleRegularHours1h, ResampleRegularHours4h, ScalePrices
from data_pipeline.processing.processors.time_window import TimeWindowFilter
from dashboard_files import library, signal_script
from research import Research, ResearchError
from test_dashboard_processed_backtest import _open, _source


DAILY_INTRADAY_ALPHAS = """
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("momentum", "momentum", "1d", 2)
alphas.add("distance", "sma_distance", "15m", 4)
alphas.add("fast", "rsi", "5m", 7)
"""
DAILY_INTRADAY_RULES = """
from research import StrategyLibrary
strategies = StrategyLibrary()
strategy = strategies.create("signals", "Screen, then enter", "15m", allow_overnight=False)

@strategy.filter(timeframe="1d", alphas=["momentum"])
def screen(ctx):
    return ctx.top_n("momentum", 10)

@strategy.buy(alphas=["distance"], requires=[screen])
def enter(ctx):
    return ctx.alpha("distance") > 0

@strategy.sell(alphas=["distance"])
def leave(ctx):
    return ctx.alpha("distance") < 0
"""


def _intraday(research, symbol="AAPL", minutes=15, *, omit=None):
    rows = [
        {"timestamp": datetime(2024, 1, day, 14, 30, tzinfo=UTC) + timedelta(minutes=minute),
         "symbol": symbol, "open": 100. + minute, "high": 102. + minute,
         "low": 99. + minute, "close": 101. + minute, "volume": 1000.}
        for day in (3, 4, 5) for minute in range(0, 390, minutes)
    ]
    request = DataRequest(symbol, datetime(2024, 1, 3, tzinfo=UTC),
                          datetime(2024, 1, 6, tzinfo=UTC), provider="yahoo", timeframe=f"{minutes}m")
    if omit is not None:
        rows = [row for row in rows if row["timestamp"] != omit]
    return research.pipeline.ingest_frame(request, pl.DataFrame(rows)).raw


def _run(app):
    return app.button(key="backtest-submit")


def test_snapshot_mismatch_blocks_data_checks_until_pipelines_match(tmp_path, monkeypatch):
    from dataclasses import replace
    from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
    from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
    from test_mtf_research import _at, _feed

    research = Research(tmp_path / "data", tmp_path / "runs")
    intraday, daily = [_feed(research, "A", tf) for tf in ("15m", "1d")]
    coverage = ActionCoverage("A", _at(7).date(), _at(13).date(), source_basis="unadjusted", security_id="A")
    snapshot = ActionSnapshot("massive", _at(13).date(), _at(14), (coverage,), ())
    other = replace(snapshot, fetched_at=_at(15))
    process = research.pipeline.process
    fast = process(intraday.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    process(daily.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    mismatch = process(daily.dataset_id, processors=[AdjustCorporateActions(other)])
    monkeypatch.setattr(research.pipeline, "read_dataset", lambda *args: pytest.fail("Unexpected data read"))
    app = _open(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.radio(key="backtest-research-mode").set_value("adjusted_price")
    app.checkbox(key="backtest-separate-pipelines").check().run()
    app.selectbox(key="backtest-strategy").set_value("signals").run()
    app.selectbox(key="backtest-pipeline-massive-1d").set_value(mismatch.pipeline_id).run()
    assert not app.exception and _run(app).disabled
    assert any("different corporate-action snapshots" in error.value
               and snapshot.checksum[:12] in error.value and other.checksum[:12] in error.value
               for error in app.error)
    app.selectbox(key="backtest-pipeline-massive-1d").set_value(fast.pipeline_id).run()
    assert not app.exception and not app.error and not _run(app).disabled


def test_separate_processed_pipelines_follow_strategy_and_limit_tickers(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    dates = date(2024, 1, 3), date(2024, 1, 5)
    aapl = _intraday(research)
    msft = _intraday(research, "MSFT")
    process = research.pipeline.process
    fast = process(aapl.dataset_id, processors=[TimeWindowFilter()])
    hourly = process(aapl.dataset_id, processors=[ResampleRegularHours1h.for_dates(*dates)])
    slow = process(aapl.dataset_id, processors=[ResampleRegularHours4h.for_dates(*dates)])
    process(msft.dataset_id, processors=[TimeWindowFilter()])
    process(msft.dataset_id, processors=[ResampleRegularHours1h.for_dates(*dates)])
    alternative = process(msft.dataset_id, processors=[ResampleRegularHours4h.for_dates(*dates, incomplete="drop")])
    app = _open(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.selectbox(key="backtest-pipeline").set_value(fast.pipeline_id).run()
    library(app, alphas="""
from research import AlphaLibrary
alphas = AlphaLibrary()
for tf in ("15m", "1h", "4h", "1d"):
    alphas.add(tf, "close", tf)
""", strategies="""
from research import StrategyLibrary
strategies = StrategyLibrary()
strategy = strategies.create("test", "Three intervals", "15m")
@strategy.buy(alphas=["15m", "1h", "4h"])
def enter(ctx):
    return all(ctx.alpha(tf) > 0 for tf in ("15m", "1h", "4h"))
""")
    assert _run(app).disabled
    app.checkbox(key="backtest-separate-pipelines").check().run()
    assert not app.exception and not app.error
    menus = {field.key: field for field in app.selectbox if field.key.startswith("backtest-pipeline-")}
    assert set(menus) == {"backtest-pipeline-yahoo-15m", "backtest-pipeline-yahoo-1h", "backtest-pipeline-yahoo-4h"}
    assert menus["backtest-pipeline-yahoo-15m"].value == fast.pipeline_id
    assert menus["backtest-pipeline-yahoo-1h"].value == hourly.pipeline_id
    slow_key = "backtest-pipeline-yahoo-4h"
    assert len(menus[slow_key].options) == 2
    menus[slow_key].set_value(slow.pipeline_id).run()
    assert app.multiselect(key="backtest-tickers").options == ["AAPL"]
    app.checkbox(key="backtest-all").check()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 6)).run()
    _run(app).click().run()
    assert not app.exception and not app.error, [item.value for item in app.error]
    run = app.session_state["backtest-run"]
    assert run.manifest["tickers"] == ["AAPL"]
    assert run.manifest["pipeline_ids"] == {"15m": fast.pipeline_id, "1h": hourly.pipeline_id, "4h": slow.pipeline_id}
    for tf, identifier in run.manifest["pipeline_ids"].items():
        assert f"{tf} · {identifier}" in [item.value for item in app.caption]
    assert run.manifest["sources"]["AAPL"][0]["dataset_id"] == fast.dataset_id
    assert run.manifest["additional_feeds"]["1h"]["sources"]["AAPL"][0]["dataset_id"] == hourly.dataset_id
    assert run.manifest["additional_feeds"]["4h"]["sources"]["AAPL"][0]["dataset_id"] == slow.dataset_id
    assert run.results[0].trades["timestamp"][0] == datetime(2024, 1, 5, 18, 30, tzinfo=UTC)
    restored = _open(monkeypatch, research)
    assert restored.checkbox(key="backtest-separate-pipelines").value
    assert restored.selectbox(key=slow_key).value == slow.pipeline_id
    assert restored.session_state["backtest-run"].run_id == run.run_id
    restored.selectbox(key=slow_key).set_value(alternative.pipeline_id).run()
    assert "backtest-run" not in restored.session_state
    restored.checkbox(key="backtest-all").uncheck().run()
    assert restored.multiselect(key="backtest-tickers").options == ["MSFT"]
    restored.checkbox(key="backtest-separate-pipelines").uncheck().run()
    assert restored.selectbox(key="backtest-pipeline").value == fast.pipeline_id
    assert _run(restored).disabled


def test_missing_or_replaced_timeframe_pipeline_requires_selection(tmp_path, monkeypatch):
    from dashboard.pages import backtest

    research = Research(tmp_path / "data", tmp_path / "runs")
    daily = _source(research)
    other = _source(research, provider="other")
    first = research.pipeline.process(daily.dataset_id, processors=[ScalePrices(2)])
    replacement = research.pipeline.process(daily.dataset_id, processors=[ScalePrices(3)])
    research.pipeline.process(other.dataset_id, processors=[ScalePrices(4)])
    app = _open(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.selectbox(key="backtest-provider").set_value("yahoo").run()
    app.checkbox(key="backtest-separate-pipelines").check().run()
    app.selectbox(key="backtest-strategy").set_value("signals").run()
    assert _run(app).disabled
    assert app.selectbox(key="backtest-pipeline-yahoo-15m").disabled
    key = "backtest-pipeline-yahoo-1d"
    assert len(app.selectbox(key=key).options) == 2
    app.selectbox(key=key).set_value(first.pipeline_id).run()
    app.selectbox(key="backtest-strategy").set_value("daily").run()
    assert not _run(app).disabled
    monkeypatch.setattr(backtest, "local_datasets", lambda *args: [replacement])
    app.run()
    assert not app.exception and not app.error
    assert _run(app).disabled and app.selectbox(key=key).value is None
    app.selectbox(key=key).set_value(replacement.pipeline_id).run()
    assert not _run(app).disabled


def test_daily_execution_uses_one_workflow_and_one_local_feed(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    assert app.selectbox(key="backtest-strategy").value == "daily"
    assert not any(w.key == "backtest-fill-isolated-intraday-bars" for w in app.checkbox)
    assert not any(w.label == "Execution bar size" for w in app.selectbox)
    assert "Factor backtest" not in app.sidebar.radio[0].options
    assert len(app.session_state["backtest-source-identity"][-1]) == 1
    assert not app.exception and not _run(app).disabled
    library(app, overnight=False)
    assert any("Exit at the session close" in item.value for item in app.caption)
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10))
    _run(app).click().run()
    assert not app.exception and not app.error
    result = app.session_state["backtest-run"].results[0]
    assert result.open_positions.is_empty()
    assert result.completed_trades["exit_reason"].to_list() == ["session_close"] * 3


def test_isolated_gap_option_restores_processed_run_and_clears_it_when_disabled(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    missing = datetime(2024, 1, 5, 15, 30, tzinfo=UTC)
    for source in (_source(research), _intraday(research, omit=missing)):
        research.pipeline.process(source.dataset_id, processors=[ScalePrices(2)])
    app = _open(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 6))
    library(app, alphas=DAILY_INTRADAY_ALPHAS, strategies=DAILY_INTRADAY_RULES)
    key = "backtest-fill-isolated-intraday-bars"
    assert not app.checkbox(key=key).value
    _run(app).click().run()
    assert any("did not pass preflight" in error.value for error in app.error)
    app.checkbox(key=key).check().run()
    _run(app).click().run()
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    assert run.manifest["fill_isolated_intraday_bars"]
    assert run.manifest["synthetic_bars"] == {"AAPL": [missing.isoformat()]}
    result, = run.results
    assert result.orders.filter(pl.col("timestamp") == missing)["status"].to_list() == ["rejected"]
    assert result.trades.height and missing not in result.trades["timestamp"]
    assert any("Synthetic intraday bars including warm-up · 1 across 1 eligible ticker." in item.value
               for item in app.caption)
    assert any("Eligible tickers · 1 of 1 requested." in item.value for item in app.caption)
    restored = _open(monkeypatch, research)
    assert restored.checkbox(key=key).value
    assert restored.session_state["backtest-run"].run_id == run.run_id
    restored.checkbox(key=key).uncheck().run()
    assert "backtest-run" not in restored.session_state


def test_valid_stretches_keeps_daily_ticker_with_a_gap_and_reports_exclusions(tmp_path, monkeypatch):
    from test_research_leading_history import day, ingest

    research = Research(tmp_path / "data", tmp_path / "runs")
    ingest(research.pipeline, "GAP", days=(3, 4, 5, 9, 10, 11))
    ingest(research.pipeline, "LATE", days=(8, 9, 10, 11))
    ingest(research.pipeline, "SHORT", days=(11,))
    app = _open(monkeypatch, research)
    library(app, "1d")
    key = "backtest-trade-valid-stretches"
    initial = "backtest-skip-initial-missing"
    assert not app.checkbox(key=key).value
    app.date_input(key="backtest-start").set_value(day(5).date())
    app.date_input(key="backtest-end").set_value(day(12).date())
    app.checkbox(key="backtest-all").check()
    app.checkbox(key=initial).check().run()
    _run(app).click().run()
    assert any("did not pass preflight" in error.value for error in app.error)
    app.checkbox(key=key).check().run()
    assert not any(w.key == initial for w in app.checkbox)
    assert any("suspend new entries" in c.value and "stale" in c.value for c in app.caption)
    _run(app).click().run()
    assert not app.exception and not app.error, [item.value for item in app.error]
    run = app.session_state["backtest-run"]
    assert run.manifest["trade_valid_stretches"]
    assert run.manifest["tickers"] == ["GAP", "LATE"]
    assert run.manifest["unavailable_bars"] == {"GAP": [day(8).isoformat()]}
    delayed = next(t.value for t in app.dataframe if "earliest_possible_start" in t.value.columns)
    assert delayed["ticker"].tolist() == ["LATE"]
    assert any("2 of 3 requested" in w.value and "Insufficient history · 1" in w.value for w in app.warning)
    assert any("2 of 2 validated" in c.value and "before applying filters and signals" in c.value for c in app.caption)
    assert any("Unavailable bars including warm-up · 1 on 1d" in c.value for c in app.caption)
    assert not any("Synthetic intraday bars" in c.value for c in app.caption)
    table = next(t.value for t in app.dataframe if "Potential opens" in t.value.columns)
    assert table["ticker"].tolist() == ["GAP", "LATE"]
    assert table["Potential opens"].tolist() == [2, 2]
    assert table["Missing · 1d"].tolist() == [1, 0]
    search = app.text_input(key=f"entry-window-filter-{run.run_id}")
    search.set_value("short").run()
    assert not app.exception
    assert next(t.value for t in app.dataframe if "Potential opens" in t.value.columns).empty
    restored = _open(monkeypatch, research)
    assert restored.checkbox(key=key).value
    assert restored.session_state["backtest-run"].run_id == run.run_id
    restored.checkbox(key=key).uncheck().run()
    assert restored.checkbox(key=initial).value
    assert "backtest-run" not in restored.session_state


def test_stale_open_position_is_visible_on_the_saved_run(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)  # Rising daily prices through January 9.
    app = _open(monkeypatch, research)
    library(app, "1d")
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 12))
    app.checkbox(key="backtest-trade-valid-stretches").check().run()
    _run(app).click().run()
    assert not app.exception and not app.error, [item.value for item in app.error]
    app.sidebar.radio[0].set_value("Saved runs").run()
    assert any("Open positions with stale prices" in w.value for w in app.warning)
    table = next(t.value for t in app.dataframe if "age_bars" in t.value.columns and "ticker" in t.value.columns)
    assert table["ticker"].tolist() == ["AAPL"]
    assert table["price"].tolist() == [106.] and table["age_bars"].tolist() == [2]
    assert table["last_close_time"][0].startswith("2024-01-09") and table["market_value"][0] > 0


def test_portfolio_can_choose_stretches_and_isolated_fills_independently(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    _intraday(research)
    calls = []

    def record(chosen, **kwargs):
        calls.append(kwargs)
        raise ResearchError("intentional test stop")

    monkeypatch.setattr(research, "backtest", record)
    app = _open(monkeypatch, research)
    app.selectbox(key="backtest-strategy").set_value("portfolio").run()
    stretches = "backtest-trade-valid-stretches"
    fill = "backtest-fill-isolated-intraday-bars"
    app.checkbox(key=stretches).check().run()
    _run(app).click().run()
    assert calls[-1]["trade_valid_stretches"] and calls[-1]["skip_initial_missing_bars"]
    assert "fill_isolated_intraday_bars" not in calls[-1]
    app.checkbox(key=fill).check().run()
    _run(app).click().run()
    assert calls[-1]["trade_valid_stretches"] and calls[-1]["fill_isolated_intraday_bars"]
    app.checkbox(key=stretches).uncheck().run()
    _run(app).click().run()
    assert not calls[-1]["skip_initial_missing_bars"]
    assert "trade_valid_stretches" not in calls[-1] and calls[-1]["fill_isolated_intraday_bars"]


def test_coverage_counts_unique_tickers_across_feeds_and_errors():
    from dashboard.pages.backtest import _show_bar_coverage

    captions, warnings = [], []
    issues = [("A", "15m · issue"), ("A", "15m · second issue"), ("B", "1d · issue"),
              ("C", "15m · issue"), ("C", "1d · issue"), ("D", "15m · issue"),
              ("D", "unrecognized"), ("E", None)]
    manifest = {
        "timeframe": "15m", "requested_tickers": list("ABCDEFGH"), "tickers": ["G", "H"],
        "trade_valid_stretches": True, "fill_isolated_intraday_bars": True,
        "mode": "portfolio", "entry_windows": {"G": 0, "H": 0, "A": 10},
        "skipped_tickers": dict.fromkeys("ABCDEF", "No local data"),
        "ticker_errors": [{"ticker": ticker, "message": message} for ticker, message in issues],
        "synthetic_bars": {"G": ["t1"], "A": ["t2"]},
        "unavailable_bars": {"G": ["t6"], "B": ["t7"]},
        "additional_feeds": {"1d": {"unavailable_bars": {"G": {"count": 31}, "H": {"count": 0}}},
                             "1h": {"synthetic_bars": {"G": {"count": 500}, "H": ["t5"]}},
                             "4h": {"partial_bars": {"G": {"count": 80}, "H": ["t9"], "A": ["t8"]},
                                    "stale_closes": {"G": ["t3", "t4"]}}},
    }
    _show_bar_coverage(manifest, SimpleNamespace(caption=captions.append, warning=warnings.append))
    assert any("0 of 2 validated" in c and "before applying filters and the rebalance schedule" in c for c in captions)
    assert any("1 validated ticker had gaps" in c and "1 on 15m, 31 on 1d" in c for c in captions)
    assert any("502 across 2 validated tickers" in c for c in captions)
    assert any("81 across 2 tickers" in c and "2 lacked the final 15m" in c for c in captions)
    summary, = warnings
    assert "Validated tickers · 2 of 8 requested." in summary
    assert "Failed validation · 5" in summary and "Insufficient history · 1." in summary
    for combination in ("1 on 15m only", "1 on 1d only", "1 on 15m and 1d", "2 with unclear intervals"):
        assert combination in summary


def test_bulk_selection_position_management_and_feed_identity(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    feeds = [_source(research, symbol) for symbol in ("AAPL", "MSFT")]
    feeds.extend(_intraday(research, symbol) for symbol in ("AAPL", "MSFT"))
    _source(research, "XYZ")
    _intraday(research, "ABC")
    calls = []

    def record(chosen, **kwargs):
        calls.append((chosen, kwargs))
        raise ResearchError("intentional test stop")

    monkeypatch.setattr(research, "backtest", record)
    app = _open(monkeypatch, research)
    assert not app.exception and not app.error
    assert app.selectbox(key="backtest-strategy").value == "signals"
    assert app.multiselect(key="backtest-tickers").options == ["AAPL", "MSFT"]
    assert any("2 missing an interval" in item.value for item in app.caption)
    assert any("1d × 21 bars" in item.value and "15m × 20 bars" in item.value for item in app.caption)
    assert len(app.radio(key="backtest-allocation-mode").options) == 3
    library(app, alphas=DAILY_INTRADAY_ALPHAS, strategies=DAILY_INTRADAY_RULES + """
strategy.position_management(allow_overnight=True, max_holding_days=3, stop_loss=0.025,
                             take_profit=.05, exit_on_screen_failure=screen)
""")
    app.checkbox(key="backtest-all").check().run()
    assert any("Stop loss 2.50%" in c.value and "Take profit 5.00%" in c.value for c in app.caption)
    _run(app).click().run()
    assert not app.exception
    chosen, kwargs = calls[0]
    assert chosen == ["AAPL", "MSFT"]
    assert kwargs["timeframe"] == "15m" and kwargs["allocation_mode"] == "holding_slots"
    assert kwargs["initial_available_holdings"] == 25
    assert app.session_state["backtest-source-identity"][-1] == tuple(sorted(item.dataset_id for item in feeds))
    spec, = kwargs["strategies"]
    assert spec.name == "file_strategy"
    assert spec.rules[1]["depends_on"] == ["screen"]
    assert spec.rules[2]["depends_on"] == []
    assert spec.worker.exit_on_screen_failure == "screen"
    assert spec.worker.allow_overnight and spec.worker.max_holding_days == 3
    assert spec.worker.stop_loss == .025 and spec.worker.take_profit == .05
    restored = _open(monkeypatch, research)
    assert restored.checkbox(key="backtest-all").value
    assert restored.selectbox(key="backtest-strategy").value == "signals"


def test_file_dependencies_can_add_and_remove_timeframes_and_reject_cycles(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    _intraday(research)
    _intraday(research, minutes=5)
    app = _open(monkeypatch, research)
    rules = DAILY_INTRADAY_RULES.replace('"15m", allow_overnight', '"5m", allow_overnight')
    rules = rules.replace('alphas=["distance"], requires=[screen]', 'alphas=["distance", "fast"], requires=[screen]')
    root = library(app, alphas=DAILY_INTRADAY_ALPHAS, strategies=rules)
    assert not app.exception and not app.error and not _run(app).disabled
    assert len(app.session_state["backtest-source-identity"][-1]) == 3
    path = root / "strategies/test.py"
    path.write_text(rules.replace('timeframe="1d"', 'timeframe="1d", requires=["screen"]'))
    app.button(key="backtest-reload-files").click().run()
    assert _run(app).disabled and any("cycle" in item.value for item in app.error)
    path.write_text(DAILY_INTRADAY_RULES)
    app.button(key="backtest-reload-files").click().run()
    assert not app.exception and not app.error
    assert len(app.session_state["backtest-source-identity"][-1]) == 2


def test_large_library_filters_preview_and_validates_references_without_running(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    root = library(app, alphas=DAILY_INTRADAY_ALPHAS + """
for period in range(1, 301):
    alphas.add(f"average_{period}", "sma", "5m", period)
""", strategies=signal_script("1d").replace('"momentum", "distance"', '"momentum"').replace('"distance"', '"momentum"'))
    app.button(key="backtest-validate-strategy").click().run()
    assert not app.error and not app.exception and app.success
    assert len(app.session_state["backtest-source-identity"][-1]) == 1
    assert any("1 required of 303" in c.value for c in app.caption)
    assert any(len(table.value) == 250 for table in app.dataframe)
    app.text_input(key="backtest-search-alphas").set_value("average_299").run()
    table = next(t.value for t in app.dataframe if "Alpha ID" in t.value.columns)
    assert table["Alpha ID"].to_list() == ["average_299"]
    assert table["Used"].to_list() == [False]
    app.text_input(key="backtest-search-rules").set_value("exit_position").run()
    rules = next(t.value for t in app.dataframe if "Rule" in t.value.columns)
    assert rules["Rule"].to_list() == ["exit_position"]
    path = root / "alphas/test.py"
    path.write_text(path.read_text().replace('alphas.add("momentum"', 'alphas.add("changed"'))
    app.button(key="backtest-validate-strategy").click().run()
    assert not app.exception and _run(app).disabled
    assert any("momentum" in err.value for err in app.error)
    assert research.list_runs() == []


def test_processed_data_run_and_order_evidence(tmp_path, monkeypatch):
    from dashboard.pages import processing

    research = Research(tmp_path / "data", tmp_path / "runs")
    daily, intraday = [research.pipeline.process(source.dataset_id, processors=[ScalePrices(2)])
                       for source in (_source(research), _intraday(research))]
    parsed = []

    def track_recipes(text):
        parsed.append(text)
        return json.loads(text)

    monkeypatch.setattr(processing, "json", SimpleNamespace(loads=track_recipes))
    app = _open(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 6))
    root = library(app, alphas=DAILY_INTRADAY_ALPHAS.replace('"1d", 2', '"1d", 20'),
                   strategies=DAILY_INTRADAY_RULES)
    _run(app).click().run()
    assert any("did not pass preflight" in error.value for error in app.error)
    assert any("1d · " in table.value.to_string() for table in app.dataframe)
    path = root / "alphas/test.py"
    path.write_text(DAILY_INTRADAY_ALPHAS)
    app.button(key="backtest-reload-files").click().run()
    _run(app).click().run()
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    assert run.manifest["sources"]["AAPL"][0]["dataset_id"] == intraday.dataset_id
    assert run.manifest["additional_feeds"]["1d"]["sources"]["AAPL"][0]["dataset_id"] == daily.dataset_id
    assert run.results[0].orders["exit_reason"][-1] == "session_close"
    assert any(m.label == "Breakeven" and int(m.value) == 0 for m in app.metric)
    assert any("rule" in table.value.columns and "closed_at" in table.value.columns for table in app.dataframe)
    assert any("factor" in table.value.columns and "value" in table.value.columns for table in app.dataframe)
    assert any("order_number" in table.value.columns for table in app.dataframe)
    app.number_input(key=f"order-evidence-{run.run_id}-0").set_value(run.results[0].orders.height).run()
    assert any("original entry signal" in item.value for item in app.caption)
    path.write_text(DAILY_INTRADAY_ALPHAS + "\n# New source revision")
    app.button(key="backtest-reload-files").click().run()
    assert "backtest-run" not in app.session_state
    assert parsed.count(daily.processors_json) == 1


def test_suggested_example_follows_feed_availability_until_user_chooses(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    aapl = _source(research)
    _intraday(research)
    research.pipeline.process(aapl.dataset_id, processors=[ScalePrices(2)])
    app = _open(monkeypatch, research)
    assert app.selectbox(key="backtest-strategy").value == "signals"
    app.radio(key="backtest-layer").set_value("processed").run()
    assert app.selectbox(key="backtest-strategy").value == "daily"
    app.selectbox(key="backtest-strategy").set_value("portfolio_daily").run()
    app.radio(key="backtest-layer").set_value("raw").run()
    assert app.selectbox(key="backtest-strategy").value == "portfolio_daily"


def test_file_changes_before_submit_require_review_and_preserve_saved_runs(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    root = library(app)
    path = root / "strategies/test.py"
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10)).run()
    path.write_text(signal_script("1d", overnight=False))
    _run(app).click().run()
    assert not app.exception and not app.error
    assert any("changed" in w.value for w in app.warning)
    assert research.list_runs() == []
    _run(app).click().run()
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    path.write_text(signal_script("1d").replace('"test"', '"renamed"'))
    app.button(key="backtest-reload-files").click().run()
    assert not app.exception and app.error and _run(app).disabled
    assert "backtest-run" not in app.session_state
    app.sidebar.radio[0].set_value("Saved runs").run()
    assert not app.exception and not app.error
    assert any(run.run_id in item.value for item in app.subheader)
