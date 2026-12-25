"""Public controls and saved diagnostics for backtesting speed experiments."""

import csv
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock, call

import polars as pl
import pytest

from dashboard_files import library
from dashboard.pages.backtest import _show_profile, _show_strategy_ranking
from research import Research, cli
from research.run_archive import summary_csv
from test_dashboard_processed_backtest import _open, _source
from test_research_cli import backtest_args


def test_dashboard_comparison_detail_and_profile(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    for ticker in ("A", "B"):
        _source(research, ticker)
    ui = _open(monkeypatch, research)
    ui.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    ui.date_input(key="backtest-end").set_value(date(2024, 1, 10))
    library(ui, strategies="""
from research import StrategyLibrary, Alpha
strategies = StrategyLibrary()
for key in ("first", "second"):
    s = strategies.create(key, timeframe="1d")
    s.buy_when(Alpha("momentum") > 0)
""")
    ui.checkbox(key="backtest-compare-strategies").check().run()
    ui.checkbox(key="backtest-all").check().run()
    assert ui.selectbox(key="backtest-report-mode").value == "full"
    assert ui.checkbox(key="backtest-share-signals").value
    ui.number_input(key="backtest-holding-slots").set_value(1)
    ui.checkbox(key="backtest-profile").check()
    ui.selectbox(key="backtest-report-mode").set_value("research")
    ui.button(key="backtest-submit").click().run(timeout=20)
    assert not ui.exception and not ui.error
    result = ui.session_state["backtest-run"]
    assert result.manifest["batch_execution"]["shared_signals"] == 1
    assert result.manifest["report_mode"] == "research"
    assert result.results[0].metrics["rejected_order_count"] > 0
    assert any("Research mode saved totals" in t.value for t in ui.caption)
    assert any("Shared market rules" in t.value for t in ui.caption)
    assert any("Main process peak" in t.value for t in ui.caption)
    assert not any(t.label == "Inspect order number" for t in ui.number_input)
    assert not any(t.label == "Rejected orders" for t in ui.expander)
    assert all(r["report_mode"] == "research" for r in csv.DictReader(summary_csv(result).decode().splitlines()))
    ui.selectbox(key="backtest-report-mode").set_value("standard").run()
    assert "backtest-run" not in ui.session_state
    ui.checkbox(key="backtest-share-signals").uncheck()
    ui.button(key="backtest-submit").click().run(timeout=20)
    assert not ui.exception and not ui.error
    result = ui.session_state["backtest-run"]
    assert "shared_signals" not in result.manifest["batch_execution"]
    assert any("executed orders only" in t.value for t in ui.caption)
    assert any(t.label == "Rejected orders" for t in ui.expander)
    assert any(t.label == "Inspect order number" for t in ui.number_input)


def test_snapshot_status_for_saved_runs_without_profiling():
    ui = Mock()
    _show_profile(ui, {})
    ui.caption.assert_not_called()
    _show_profile(ui, {"snapshot_cache": {"enabled": False, "feeds": {}}})
    feeds = {"15m": {"status": "hit", "bytes": 200}, "1d": {"status": "built", "bytes": 10}}
    _show_profile(ui, {"snapshot_cache": {"enabled": True, "feeds": feeds}})
    assert ui.caption.call_args_list == [call("Market snapshot cache off"),
                                         call("Market snapshots · 15m reused · 1d saved")]


def test_dashboard_shows_engine_and_fallback_without_profiling():
    ui = Mock()
    _show_profile(ui, {"execution_engine": "auto", "execution_engine_used": "native"})
    _show_profile(ui, {"execution_engine": "auto", "execution_engine_used": "python",
                       "engine_fallback": "Strategy uses callbacks."})
    assert ui.caption.call_args_list == [
        call("Execution engine · Native (C++) · Requested Auto"),
        call("Execution engine · Python · Requested Auto · Strategy uses callbacks."),
    ]


def test_mixed_engine_ranking_uses_original_account_indices():
    ui = Mock()
    ranking = pl.DataFrame({"rank": [1, 2], "result_index": [1, 0],
                            "strategy": ["second", "first"], "total_pnl": [10, 0]})
    accounts = [{"timeframe": "1d", "execution_engine_used": engine} for engine in ("python", "native")]
    run = SimpleNamespace(run_id="batch", comparison=ranking, manifest={"strategy_runs": accounts})
    _show_strategy_ranking(run, ui)
    shown = ui.dataframe.call_args.args[0]
    assert shown["execution_engine_used"].to_list() == ["Native (C++)", "Python"]


@pytest.mark.parametrize("engine", [None, "auto", "python", "native"])
def test_cli_execution_engine(tmp_path, monkeypatch, engine):
    service = Mock()
    monkeypatch.setattr(cli, "Research", lambda *a: service)
    service.backtest.return_value = SimpleNamespace(run_id="test", path=tmp_path, comparison="ok")
    args = backtest_args(tmp_path)
    if engine:
        args.extend(["--execution-engine", engine])
    assert cli.main(args) == 0
    options = service.backtest.call_args.kwargs
    if engine in (None, "auto"):
        assert "execution_engine" not in options
    else:
        assert options["execution_engine"] == engine


def test_cli_rejects_unknown_engine_before_opening_storage(tmp_path, monkeypatch):
    service = Mock()
    monkeypatch.setattr(cli, "Research", service)
    with pytest.raises(SystemExit) as error:
        cli.main([*backtest_args(tmp_path), "--execution-engine", "unknown"])
    assert error.value.code == 2
    service.assert_not_called()


@pytest.mark.parametrize("mode", ["standard", "research"])
def test_cli_settings(tmp_path, monkeypatch, mode, capsys):
    service = Mock()
    monkeypatch.setattr(cli, "Research", lambda *a: service)
    service.backtest.return_value = SimpleNamespace(
        run_id="batch", path=tmp_path, comparison=pl.DataFrame({"rank": [1]}),
        manifest={"profile": {"execution_s": 1.5}, "snapshot_cache": {"enabled": False, "feeds": {}}})
    args = [*backtest_args(tmp_path), "--report-mode", mode, "--profile", "--no-share-signals", "--no-snapshot-cache"]
    assert cli.main(args) == 0
    options = service.backtest.call_args.kwargs
    assert options["report_mode"] == mode and options["profile"]
    assert not options["share_signals"]
    assert not options["reuse_snapshot"]
    output = capsys.readouterr().out
    assert '"execution_s": 1.5' in output and '"snapshot_cache"' in output and '"enabled": false' in output
