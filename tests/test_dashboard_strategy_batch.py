"""Source selection for independent strategy comparisons, before market data is read."""

import pytest
from streamlit.testing.v1 import AppTest

from backtest_helpers import EveryBar
from research import Research, load_files
from research.strategies import builtin_registry, loader, strategy_spec


_PATH = "private_strategies/"
_ALPHA = _PATH + "alphas/standard.py"
_OTHER_ALPHA = _PATH + "alphas/alternative.py"
_ONE = _PATH + "strategies/one.py"
_TWO = _PATH + "strategies/two.py"
_ALPHAS = """
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("mean", "sma", "1d", 3)
alphas.add("hour", "close", "1h")
"""
_FIRST = """
from research import StrategyLibrary
strategies = StrategyLibrary()
daily = strategies.create("base", "Basic", "1d")
seen = []
@daily.buy(alphas=["mean"])
def buy(ctx):
    seen.append(ctx)
    return len(seen) == 1
slow = strategies.create("variant", "Slower", "1d")
@slow.buy(alphas=["mean"], history=2)
def enter(ctx):
    return False
"""
_SECOND = """
from research import StrategyLibrary
strategies = StrategyLibrary()
another = strategies.create("base", "Basic", "1d")
@another.buy(alphas=["mean"])
def buy(ctx):
    return False
hourly = strategies.create("intraday", "Intraday", "1h")
@hourly.buy(alphas=["hour", "mean"])
def enter(ctx):
    return False
"""


@pytest.fixture
def project():
    root = loader.project_root()
    assert root.name == "test-project"
    for path, code in ((_ALPHA, _ALPHAS), (_OTHER_ALPHA, _ALPHAS.replace('"1d", 3', '"1d", 20')),
                       (_ONE, _FIRST), (_TWO, _SECOND),
                       (_PATH + "strategies/broken.py", "raise RuntimeError('unselected script imported')")):
        (root / path).parent.mkdir(exist_ok=True, parents=True)
        (root / path).write_text(code)
    return root


def _open(project, registry=None):
    app = AppTest.from_string("""
import streamlit as st
from dashboard.components.strategy_controls import strategy_controls
from dashboard.state.workspace import market_memory
memory = market_memory("test-strategy-comparison")
st.session_state["selection"] = strategy_controls(st.session_state["research"], memory, {"1d"})
memory.save()
""")
    app.session_state["research"] = Research(project / "data", project / "runs", strategies=registry)
    app.run()
    assert not app.exception and not app.error
    return app


def _batch(project):
    app = _open(project)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert app.multiselect(key="backtest-strategy-files").value == [_ONE]
    assert app.selectbox(key="backtest-batch-alpha-file").value == _ALPHA
    assert not app.exception and not app.error
    return app


def test_preview_distinguishes_shared_requirements_from_alternatives(project):
    (project / _ONE).write_text("""
from research import StrategyLibrary
strategies = StrategyLibrary()

@strategies.creator
def screened(s):
    @s.filter(required_for="buy")
    def leaders(ctx):
        return list(ctx.universe)

daily = screened("base", "Basic", "1d")
daily.filter(id="first")(lambda ctx: [])
daily.filter(id="second")(lambda ctx: [])
daily.buy(id="enter", requires=["first", "second"], match="any")(lambda ctx: True)
""")
    app = _open(project)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    assert not app.exception and not app.error
    table = next(t.value for t in app.dataframe if "Requires" in t.value.columns)
    assert table.set_index("Rule").loc["enter", "Requires"] == "leaders AND (first OR second)"


def test_select_all_mixed_intervals_and_subset_across_files_with_duplicate_ids(project):
    app = _batch(project)
    app.multiselect(key="backtest-strategy-files").select(_TWO).run()
    assert not app.exception and not app.error
    strategies, clock, required, mode = app.session_state["selection"]
    assert clock is None and required == {"1d", "1h"} and mode == "signals"
    assert [s.strategy_id for s in strategies] == ["base", "variant", "base", "intraday"]
    assert any("intraday" in w.value and _TWO in w.value for w in app.warning)
    assert any("1d × 4 bars" in c.value and "1h × 1 bars" in c.value for c in app.caption)

    app.checkbox(key="backtest-all-strategies").uncheck().run()
    selected = [(_TWO, "base"), (_ONE, "base")]
    app.multiselect(key="backtest-strategies-all").set_value(selected).run()
    app.button(key="backtest-validate-strategies").click().run()
    assert app.success
    for session in (app, _open(project)):
        assert not session.exception and not session.error and not session.warning
        strategies, clock, required, mode = session.session_state["selection"]
        assert clock == "1d" and required == {"1d"} and mode == "signals"
        assert [(s.config["strategy_file"], s.strategy_id) for s in strategies] == selected
    app.checkbox(key="backtest-compare-strategies").uncheck().run()
    assert app.selectbox(key="backtest-strategy-file").value == _ONE
    assert app.session_state["selection"][0].strategy_id == "base"


def test_pair_alpha_files_per_source_and_revalidate_after_reload(project):
    app = _batch(project)
    app.multiselect(key="backtest-strategy-files").select(_TWO).run()
    app.checkbox(key="backtest-separate-alpha-files").check().run()
    app.selectbox(key="backtest-batch-alpha-" + _TWO).set_value(_OTHER_ALPHA).run()
    app.selectbox(key="backtest-batch-timeframe").set_value("1d").run()
    assert not app.exception and not app.error
    strategies, clock, required, _ = app.session_state["selection"]
    assert clock == "1d" and required == {"1d"}
    assert [s.lookback for s in strategies] == [3, 4, 20]
    assert [s.config["alpha_file"] for s in strategies] == [_ALPHA, _ALPHA, _OTHER_ALPHA]
    (project / _OTHER_ALPHA).write_text(_ALPHAS.replace('"1d", 3', '"1d", 5'))
    app.run()
    assert [s.lookback for s in app.session_state["selection"][0]] == [3, 4, 5]
    (project / _TWO).rename((project / _TWO).with_suffix(".disabled"))
    app.button(key="backtest-reload-files").click().run()
    assert not app.exception and app.error and app.session_state["selection"] is None
    app.multiselect(key="backtest-strategy-files").unselect(_TWO).run()
    assert not app.error and len(app.session_state["selection"][0]) == 2


def test_invalid_or_removed_strategy_cannot_silently_change_a_saved_subset(project):
    app = _batch(project)
    app.checkbox(key="backtest-all-strategies").uncheck().run()
    (project / _ONE).write_text(_FIRST.replace('"variant"', '"replacement"'))
    app.run()
    assert not app.exception and app.error and app.session_state["selection"] is None
    assert any("missing" in opt for opt in app.multiselect(key="backtest-strategies-all").options)
    app.multiselect(key="backtest-strategies-all").set_value([(_ONE, "base")]).run()
    assert app.info and app.session_state["selection"] is None
    app.multiselect(key="backtest-strategies-all").select((_ONE, "replacement")).run()
    assert not app.error and len(app.session_state["selection"][0]) == 2
    (project / _ONE).write_text(_FIRST.replace('"variant"', '"replacement"').replace('"mean"', '"typo"'))
    app.run()
    assert _ONE in app.error[0].value and "typo" in app.error[0].value
    assert app.session_state["selection"] is None


def test_file_workers_reload_from_their_original_project_and_isolate_module_state(project):
    original = load_files(_ALPHA, _ONE, project_dir=project).resolve("base")
    assert original.worker.functions["buy"](None)
    assert not original.worker.functions["buy"](None)
    fresh = original.fresh()
    assert strategy_spec(fresh) == strategy_spec(original)
    assert fresh.worker.functions["buy"](None)
    (project / _ALPHA).write_text(_ALPHAS + "\n# changed")
    with pytest.raises(ValueError, match="Reload the files"):
        original.fresh()


def test_registered_strategy_comparison_accepts_multiple_names_and_versions(project):
    class Other(EveryBar):
        name = "other"

    registry = builtin_registry()
    for worker in (EveryBar, Other):
        registry.register(worker.name, "1", lambda config, cls=worker: cls(), default_config={}, label=worker.name)
    app = _open(project, registry)
    app.radio(key="backtest-strategy-source").set_value("registered").run()
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert not app.exception and not app.error
    strategies, clock, required, mode = app.session_state["selection"]
    assert clock == "1d" and required == {"1d"} and mode == "signals"
    assert [s.name for s in strategies] == [EveryBar.name, Other.name]


def test_full_dashboard_runs_three_accounts_then_reopens_the_ranked_comparison(project, monkeypatch):
    from datetime import date
    from test_dashboard_processed_backtest import _open as dashboard, _source

    research = Research(project / "data", project / "runs")
    _source(research)
    app = dashboard(monkeypatch, research)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    app.checkbox(key="backtest-compare-strategies").check().run()
    app.multiselect(key="backtest-strategy-files").select(_TWO).run()
    assert app.button(key="backtest-submit").disabled  # no local hourly data
    app.selectbox(key="backtest-batch-timeframe").set_value("1d").run()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 8))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10))
    app.button(key="backtest-submit").click().run(timeout=20)
    assert not app.exception and not app.error, [e.value for e in app.error]
    run = app.session_state["backtest-run"]
    assert len(run.results) == 3 and run.manifest["mode"] == "batch"
    assert len(research.list_runs()) == 1
    assert [r.trades.height for r in run.results] == [1, 0, 0]
    for session in (app, dashboard(monkeypatch, research)):
        assert session.session_state["backtest-run"].run_id == run.run_id
        assert session.checkbox(key="backtest-compare-strategies").value
        assert session.multiselect(key="backtest-strategy-files").value == [_ONE, _TWO]
        table = next(t.value for t in session.dataframe if "rank" in t.value.columns)
        assert table["rank"].tolist() == [1, 2, 2]
        assert table["total_pnl"][0] > 0
        assert _ONE in table["strategy"][0] and _TWO in table["strategy"][2]
    app.selectbox(key=f"result-{run.run_id}").set_value(2).run()
    assert not app.exception and not app.error
    assert any(_TWO in c.value for c in app.caption)
    (project / _TWO).write_text(_SECOND + "\n# edit the second script")
    app.button(key="backtest-submit").click().run()
    assert "backtest-run" not in app.session_state
    assert any("Python files changed" in w.value for w in app.warning)
    assert len(research.list_runs()) == 1


def test_mixed_execution_intervals_load_only_selected_feeds_and_run_on_shared_dates(project, monkeypatch):
    from datetime import date
    from test_dashboard_processed_backtest import _open as dashboard, _source
    from test_mtf_dashboard import _intraday

    research = Research(project / "data", project / "runs")
    _source(research)
    _intraday(research, minutes=60)
    app = dashboard(monkeypatch, research)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    app.checkbox(key="backtest-compare-strategies").check().run()
    app.multiselect(key="backtest-strategy-files").select(_TWO).run()
    app.checkbox(key="backtest-all-strategies").uncheck().run()
    app.multiselect(key="backtest-strategies-all").set_value([(_ONE, "base"), (_TWO, "intraday")]).run()
    assert not app.exception and not app.error
    assert not app.button(key="backtest-submit").disabled
    app.checkbox(key="backtest-trade-valid-stretches").check()
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 6))
    app.button(key="backtest-submit").click().run(timeout=20)
    assert not app.exception and not app.error, [e.value for e in app.error]
    run = app.session_state["backtest-run"]
    assert [r["timeframe"] for r in run.manifest["strategy_runs"]] == ["1d", "1h"]
    assert [r["lookbacks"] for r in run.manifest["strategy_runs"]] == [{"1d": 3}, {"1d": 3, "1h": 1}]
    assert [r.equity.height for r in run.results] == [2, 8]
    app.selectbox(key=f"result-{run.run_id}").set_value(1).run()
    assert not app.exception and not app.error
    assert any(_TWO in c.value for c in app.caption)
