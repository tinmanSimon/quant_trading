"""Choosing a screen on Backtest preserves its definition and historical universe."""

from datetime import date

from dashboard_files import library, signal_script
from research import Research, load_screens
from research.strategies import loader
from test_dashboard_processed_backtest import _open, _source


_SCREEN = """
from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
s = screens.create("leaders", timeframe="1d")
s.filter(Alpha("momentum").top_n(1))
"""


def test_screen_handoff_uses_reviewed_sources_and_backtest_universe(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research, "A")
    _source(research, "B", offset=100)
    app = _open(monkeypatch, research)
    root = library(app)
    (root / "screens").mkdir(exist_ok=True)
    source = root / "screens" / "example.py"
    source.write_text(_SCREEN)
    plan = load_screens("private_strategies/alphas/test.py", "private_strategies/screens/example.py").resolve("leaders")
    app.session_state["screen-backtest-request"] = dict(alpha_file=plan.alpha_file, screen_file=plan.screen_file,
                                                       screen_id=plan.id, fingerprints=plan.fingerprints)
    app.run()
    assert not app.exception and not app.error
    assert app.checkbox(key="backtest-use-screen").value
    assert app.selectbox(key="backtest-screen-id").value == "leaders"
    assert not app.checkbox(key="backtest-screen-exit").value
    app.checkbox(key="backtest-all").check()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10))
    app.button(key="backtest-submit").click().run(timeout=20)
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    assert set(run.manifest["tickers"]) == {"A", "B"}
    assert run.manifest["strategy_files"]["screen_file"] == plan.screen_file
    assert run.results[0].trades["symbol"].to_list() == ["A"]
    marker = source.with_suffix(".ran")
    source.write_text(f"open({str(marker)!r}, 'w').close()\n" + source.read_text())
    app.button(key="backtest-submit").click().run()
    assert any("changed" in e.value for e in app.error)
    assert not marker.exists() and "backtest-run" not in app.session_state
    app.button(key="backtest-reload-files").click().run()
    assert marker.exists() and not app.error


def test_declared_screen_change_also_requires_review(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research, "A")
    app = _open(monkeypatch, research)
    root = loader.project_root()
    assert root.name == "test-project"
    source = "private_strategies/screens/example.py"
    (root / source).parent.mkdir(parents=True, exist_ok=True)
    (root / source).write_text(_SCREEN)
    script = signal_script("1d") + f'strategy.use_screen("leaders", screen_file="{source}")\n'
    library(app, strategies=script)
    assert not app.error and not app.checkbox(key="backtest-use-screen").value
    assert any("leaders" in c.value for c in app.caption)
    marker = root / "screen.ran"
    (root / source).write_text(f"open({str(marker)!r}, 'w').close()\n" + _SCREEN)
    app.run()
    assert not marker.exists() and any("changed" in e.value for e in app.error)
    app.button(key="backtest-reload-files").click().run()
    assert marker.exists() and not app.error
