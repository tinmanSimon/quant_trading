"""Worker preferences apply to scheduling, independently of the trading rules."""

from datetime import date
import json
from types import SimpleNamespace
from unittest.mock import Mock

import polars as pl
import pytest

from dashboard.backtest_progress import progress_text
from dashboard_files import library
from research import Research, ResearchError, cli
from research.progress import BacktestProgress
from test_dashboard_processed_backtest import _open, _source
from test_research_cli import backtest_args


def test_dashboard_runs_processes_and_reports_sharing(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10))
    library(app, strategies="""
from research import StrategyLibrary
strategies = StrategyLibrary()
for identifier in ("first", "second"):
    variant = strategies.create(identifier, identifier, "1d")
    @variant.buy(alphas=["momentum"])
    def buy(ctx):
        return ctx.alpha("momentum") > 0
""")
    app.checkbox(key="backtest-compare-strategies").check().run()
    app.selectbox(key="backtest-workers").set_value(2).run()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    stats = app.session_state["backtest-run"].manifest["batch_execution"]
    assert stats["backend"] == "processes" and stats["alpha_hits"] == 1
    assert any("2 processes" in c.value and "Cache hits 1" in c.value for c in app.caption)


def test_dashboard_limits_workers_to_comparison_and_remembers_choice(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    calls = []

    def capture(tickers, **options):
        calls.append(options)
        raise ResearchError("Stopped after reading settings")

    monkeypatch.setattr(research, "backtest", capture)
    app = _open(monkeypatch, research)
    library(app, strategies="""
from research import StrategyLibrary
strategies = StrategyLibrary()
for identifier in ("first", "second", "third"):
    variant = strategies.create(identifier, identifier, "1d")
    variant.buy()(lambda ctx: True)
""")
    key = "backtest-workers"
    engine = "backtest-execution-engine"
    sharing = "backtest-share-alphas"
    resume = "backtest-resume"
    snapshots = "backtest-reuse-snapshot"
    assert not any(w.key == key for w in app.selectbox)
    assert app.selectbox(key=engine).value == "auto"
    assert not any(w.key == sharing for w in app.checkbox)
    assert app.checkbox(key=snapshots).value
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert app.selectbox(key=key).options == ["Auto", "1", "2", "3"]
    assert app.selectbox(key=key).value == "Auto"
    assert app.checkbox(key=sharing).value
    assert app.checkbox(key=resume).value
    app.button(key="backtest-submit").click().run()
    assert "workers" not in calls[-1] and "share_alphas" not in calls[-1]
    assert "execution_engine" not in calls[-1]
    assert "reuse_snapshot" not in calls[-1]
    app.selectbox(key=engine).set_value("native")
    app.checkbox(key=sharing).uncheck().run()
    app.checkbox(key=resume).uncheck().run()
    app.checkbox(key=snapshots).uncheck().run()
    app.button(key="backtest-submit").click().run()
    assert "workers" not in calls[-1] and calls[-1]["share_alphas"] is False
    assert calls[-1]["execution_engine"] == "native"
    app.selectbox(key=engine).set_value("python")
    app.selectbox(key=key).set_value(3).run()
    app = _open(monkeypatch, research)
    assert app.selectbox(key=key).value == 3
    assert app.selectbox(key=engine).value == "python"
    assert not app.checkbox(key=sharing).value
    assert not app.checkbox(key=resume).value
    assert not app.checkbox(key=snapshots).value
    app.button(key="backtest-submit").click().run()
    assert calls[-1]["workers"] == 3 and calls[-1]["share_alphas"] is False
    assert calls[-1]["resume"] is False
    assert calls[-1]["reuse_snapshot"] is False
    app.checkbox(key="backtest-compare-strategies").uncheck().run()
    app.button(key="backtest-submit").click().run()
    assert len(calls[-1]["strategies"]) == 1
    assert calls[-1]["execution_engine"] == "python"
    assert "resume" not in calls[-1]
    assert calls[-1]["reuse_snapshot"] is False
    assert "workers" not in calls[-1] and "share_alphas" not in calls[-1]
    assert not app.exception


@pytest.mark.parametrize("workers", [None, 1, 4])
@pytest.mark.parametrize("share_alphas", [True, False])
def test_cli_worker_limit_and_sharing(tmp_path, monkeypatch, workers, share_alphas):
    args = backtest_args(tmp_path)
    path = tmp_path / "strategies.json"
    path.write_text(json.dumps(json.loads(path.read_text()) * 4))
    service = Mock()
    monkeypatch.setattr(cli, "Research", lambda *a: service)
    service.backtest.return_value = SimpleNamespace(
        run_id="batch", path=tmp_path, comparison=pl.DataFrame({"rank": [1, 2, 3, 4]}))
    if workers is not None:
        args.extend(["--workers", str(workers)])
    if not share_alphas:
        args.append("--no-share-alphas")
    if workers == 1:
        args.append("--no-resume")
    assert cli.main(args) == 0
    options = service.backtest.call_args.kwargs
    assert "reuse_snapshot" not in options
    assert options.get("resume", True) is (workers != 1)
    assert options.get("workers") == workers
    assert ("workers" in options) == (workers is not None)
    assert options.get("share_alphas", True) is share_alphas
    assert ("share_alphas" in options) == (not share_alphas)


@pytest.mark.parametrize("value", ["-1", "0", "1.5"])
def test_cli_rejects_bad_worker_limits_before_opening_storage(tmp_path, monkeypatch, value):
    open_research = Mock()
    monkeypatch.setattr(cli, "Research", open_research)
    with pytest.raises(SystemExit) as error:
        cli.main([*backtest_args(tmp_path), "--workers", value])
    assert error.value.code == 2
    open_research.assert_not_called()


def test_progress_compacts_long_lists_and_keeps_percentages_visible():
    labels = [f"Strategy {i} " + "x" * 150 + f" · simulation · 2026-01-02 · {i}%" for i in range(8)]
    event = BacktestProgress("parallel", 23, 48, strategy="  |  ".join(labels), unit="strategies")
    text = progress_text(event, 125)
    assert "23/48 strategies" in text and "Elapsed 2m 05s" in text
    assert "Strategy 0" in text and "Strategy 1" in text and "2026-01-02 · 1%" in text
    assert "+6 more running" in text and len(text) < 280
