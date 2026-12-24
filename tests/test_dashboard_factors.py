"""File changes and selected IDs drive one signal / portfolio dashboard."""

from datetime import date

from dashboard_files import library
from data_pipeline.processing import ScalePrices
from research import Research, ResearchError
from test_dashboard_processed_backtest import _adjusted_source, _source, _open
from test_mtf_dashboard import DAILY_INTRADAY_ALPHAS, DAILY_INTRADAY_RULES, _intraday


PORTFOLIO_ALPHAS = """
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("momentum", "momentum", "1d", 2)
alphas.add("volatility", "volatility", "1d", 2)
"""
PORTFOLIO_RULES = """
from research import StrategyLibrary
strategies = StrategyLibrary()
for name in ["equal_weight", "inverse_volatility", "score_weight"]:
    sizing = {"volatility_factor": "volatility"} if name == "inverse_volatility" else {}
    strategies.create(name, name.replace("_", " ").title(), "1d", mode="portfolio",
                      weights=[dict(factor="momentum")],
                      portfolio=dict(portfolio=dict(name=name, config={"top_n": 2, **sizing}),
                                     max_position_weight=1., cash_reserve=.05, sale_proceeds="next_open",
                                     funding="score_priority"))
"""


def _portfolio(monkeypatch, research, strategy="equal_weight"):
    app = _open(monkeypatch, research)
    library(app, alphas=PORTFOLIO_ALPHAS, strategies=PORTFOLIO_RULES, identifier=strategy)
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 10)).run()
    assert not app.exception and not app.error
    return app


def test_empty_store_and_one_backtest_route(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    app = _open(monkeypatch, research)
    assert any("No local raw datasets" in info.value for info in app.info)
    assert not any(button.key == "backtest-submit" for button in app.button)
    assert "Factor backtest" not in app.sidebar.radio[0].options
    assert any(title.value == "Backtest" for title in app.title)


def test_policy_and_factor_settings_survive_navigation_and_restart(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _portfolio(monkeypatch, research, "score_weight")
    numbers = {"backtest-initial-capital": 4321.0, "backtest-commission-fixed": 1.0,
               "backtest-commission-bps": 2.0, "backtest-slippage-bps": 3.0}
    for key, value in numbers.items():
        app.number_input(key=key).set_value(value)
    app.checkbox(key="backtest-skip-problematic").check()
    app.checkbox(key="backtest-skip-initial-missing").check()
    app.checkbox(key="backtest-fractional-shares").uncheck().run()
    app.sidebar.radio[0].set_value("Saved runs").run()
    app.sidebar.radio[0].set_value("Backtest").run()
    for session in (app, _open(monkeypatch, research)):
        assert not session.exception and not session.error
        for key, value in numbers.items():
            assert session.number_input(key=key).value == value
        assert session.selectbox(key="backtest-strategy").value == "score_weight"
        assert any("score_weight" in item.value and "daily" in item.value for item in session.caption)
        assert session.checkbox(key="backtest-skip-problematic").value
        assert session.checkbox(key="backtest-skip-initial-missing").value
        assert not session.checkbox(key="backtest-fractional-shares").value
        assert not any(w.label in {"Factor ID", "Rule name", "Execution bar size"}
                       for widgets in (session.text_input, session.selectbox) for w in widgets)


def test_file_preferences_are_scoped_to_data_and_runs_store(tmp_path, monkeypatch):
    first = Research(tmp_path / "data", tmp_path / "runs-one")
    _source(first)
    _portfolio(monkeypatch, first, "inverse_volatility")
    second = Research(tmp_path / "data", tmp_path / "runs-two")
    other = _open(monkeypatch, second)
    assert other.selectbox(key="backtest-strategy").value == "daily"
    assert other.selectbox(key="backtest-strategy-file").value == "examples/strategies.py"
    restored = _open(monkeypatch, first)
    assert restored.selectbox(key="backtest-strategy").value == "inverse_volatility"


def test_can_review_public_examples_without_loading_market_frames(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    _intraday(research)
    app = _open(monkeypatch, research)
    def block(*args, **kwargs):
        raise AssertionError("Previews should only inspect definitions")
    monkeypatch.setattr(research.pipeline, "read_dataset", block)
    monkeypatch.setattr(research, "backtest", block)
    for name in app.session_state["backtest-file-catalog"][2].strategies:
        app.selectbox(key="backtest-strategy").set_value(name).run()
        app.button(key="backtest-validate-strategy").click().run()
        assert not app.exception and not app.error and app.success
    assert research.list_runs() == []


def test_dashboard_routes_processed_portfolio_to_unified_api(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    raw = _source(research)
    processed = research.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    calls = []

    def record(tickers, **kwargs):
        calls.append(dict(tickers=tickers, **kwargs))
        raise ResearchError("intentional test stop")

    monkeypatch.setattr(research, "backtest", record)
    app = _portfolio(monkeypatch, research, "inverse_volatility")
    app.radio(key="backtest-layer").set_value("processed").run()
    assert app.radio(key="backtest-research-mode").value == "strict"
    app.radio(key="backtest-research-mode").set_value("adjusted_price").run()
    app.checkbox(key="backtest-skip-initial-missing").check()
    app.checkbox(key="backtest-skip-problematic").check().run()
    app.button(key="backtest-submit").click().run()
    assert not app.exception
    request, = calls
    assert request["tickers"] == ["AAPL"]
    assert request["layer"] == "processed" and request["pipeline_id"] == processed.pipeline_id
    assert request["research_mode"] == "adjusted_price"
    assert request["calendar"] == "XNYS" and request["timeframe"] == "1d"
    assert request["skip_initial_missing_bars"] and request["skip_problematic_tickers"]
    assert request["settings"].fractional_shares
    assert request["settings"].minimum_trade_budget == 5
    spec, = request["strategies"]
    assert spec.name == "file_strategy" and spec.mode == "portfolio"
    config = spec.worker.portfolio
    assert config["cash_reserve"] == .05 and config["max_position_weight"] == 1.
    assert config["portfolio"]["name"] == "inverse_volatility"
    assert config["sale_proceeds"] == "next_open" and config["funding"] == "score_priority"
    assert research.list_runs() == []
    app.radio(key="backtest-layer").set_value("raw").run()
    assert not any(field.key == "backtest-research-mode" for field in app.radio)
    app.button(key="backtest-submit").click().run()
    assert not app.exception
    assert calls[-1]["research_mode"] == "strict"


def test_adjusted_research_run_and_mode_persist(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    processed = _adjusted_source(research)
    app = _portfolio(monkeypatch, research)
    app.radio(key="backtest-layer").set_value("processed").run()
    app.radio(key="backtest-research-mode").set_value("adjusted_price").run()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    assert run.manifest["research_mode"] == "adjusted_price"
    assert run.manifest["pipeline_id"] == processed.pipeline_id
    assert any("Research mode: Adjusted-price research" in item.value for item in app.caption)
    assert any("without additional cash credits" in item.value for item in app.info)
    restored = _open(monkeypatch, research)
    assert restored.radio(key="backtest-research-mode").value == "adjusted_price"
    assert restored.session_state["backtest-run"].run_id == run.run_id


def test_both_modes_reuse_one_multitimeframe_graph_and_saved_run_audit(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    for ticker in ("AAPL", "MSFT"):
        _source(research, ticker)
        _intraday(research, ticker)
    app = _open(monkeypatch, research)
    library(app, alphas=DAILY_INTRADAY_ALPHAS, strategies=DAILY_INTRADAY_RULES + """
portfolio = strategies.create("portfolio", "Same leaders", "15m", mode="portfolio",
                              weights=[dict(factor="distance")], selection="leaders")

@portfolio.filter(alphas=["momentum"], timeframe="1d")
def leaders(ctx):
    return ctx.top_n("momentum", 10)
""")
    app.date_input(key="backtest-start").set_value(date(2024, 1, 5))
    app.date_input(key="backtest-end").set_value(date(2024, 1, 6))
    app.checkbox(key="backtest-all").check().run()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    signal = app.session_state["backtest-run"]
    app.selectbox(key="backtest-strategy").set_value("portfolio").run()
    assert "backtest-run" not in app.session_state
    assert any("Rebalance · every" in c.value for c in app.caption)
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    run = app.session_state["backtest-run"]
    assert run.manifest["flow"] == "unified" and run.manifest["mode"] == "portfolio"
    assert run.manifest["lookbacks"] == signal.manifest["lookbacks"] == {"1d": 3, "15m": 4}
    config = run.results[0].strategy_spec["config"]
    assert config["factors"] == signal.results[0].strategy_spec["config"]["factors"]
    assert config["worker"]["config"]["selection"] == "leaders"
    assert run.results[0].rebalances.height > 0
    assert any(field.label == "Inspect rebalance" for field in app.selectbox)
    assert len(app.get("plotly_chart")) == 2
    app.sidebar.radio[0].set_value("Saved runs").run()
    assert not app.exception and not app.error
    assert any(field.label == "Inspect rebalance" for field in app.selectbox)
    restored = _open(monkeypatch, research)
    assert restored.session_state["backtest-run"].run_id == run.run_id
    assert restored.date_input(key="backtest-start").value == date(2024, 1, 5)
    assert any("Latest completed run" in item.value for item in restored.caption)
    restored.selectbox(key="backtest-strategy").set_value("signals").run()
    assert "backtest-run" not in restored.session_state


def test_factor_preflight_errors_and_skipped_ticker_report(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _portfolio(monkeypatch, research)
    app.text_input(key="backtest-extra").set_value("ABSENT")
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception
    assert any("required data did not pass preflight" in error.value for error in app.error)
    assert research.list_runs() == []
    app.checkbox(key="backtest-skip-problematic").check()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    assert any("Skipped 1 problematic ticker" in warning.value for warning in app.warning)
    assert app.session_state["backtest-run"].manifest["ticker_errors"][0]["ticker"] == "ABSENT"


def test_removed_file_cannot_silently_run_another_strategy(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    root = library(app)
    path = root / "strategies/test.py"
    path.rename(path.with_suffix(".disabled"))
    app.button(key="backtest-reload-files").click().run()
    assert not app.exception and app.error
    assert app.button(key="backtest-submit").disabled
    assert research.list_runs() == []
    app.selectbox(key="backtest-alpha-file").set_value("examples/alphas.py")
    app.selectbox(key="backtest-strategy-file").set_value("examples/strategies.py").run()
    assert not app.exception and not app.error and not app.button(key="backtest-submit").disabled


def test_inverse_volatility_changes_sizing_without_adding_a_scoring_factor(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    _source(research)
    _source(research, "MSFT", offset=50)
    app = _portfolio(monkeypatch, research)
    app.checkbox(key="backtest-all").check().run()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    before = app.session_state["backtest-run"]
    app.selectbox(key="backtest-strategy").set_value("inverse_volatility").run()
    app.button(key="backtest-submit").click().run(timeout=30)
    assert not app.exception and not app.error
    after = app.session_state["backtest-run"]
    config = after.results[0].strategy_spec["config"]["worker"]["config"]
    assert [w["factor"] for w in config["weights"]] == ["momentum"]
    assert config["portfolio"]["portfolio"]["config"]["volatility_factor"] == "volatility"
    columns = ["timestamp", "symbol", "score"]
    assert before.results[0].factor_values.select(columns).equals(after.results[0].factor_values.select(columns))
    assert not before.results[0].targets["target_weight"].equals(after.results[0].targets["target_weight"])
