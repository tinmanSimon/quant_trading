"""Generic portfolio extensions share preflight, configuration and saved results."""

from datetime import UTC, date, datetime

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from data_pipeline import DataRequest
from research import Research, ResearchError
from research.backtesting import BacktestResult, ExecutionSettings
from research.strategies import PortfolioStrategy, UnifiedStrategy, builtin_registry, strategy_spec


def stamp(day):
    return datetime(2024, 1, day, tzinfo=UTC)


class CashPortfolio(PortfolioStrategy):
    """A cash-only extension with no investment decisions."""

    name, version, lookback = "example_portfolio", "1", 1
    supported_timeframes = ("1d",)

    def __init__(self):
        self.calls = 0

    @property
    def config(self):
        return {}

    def run_backtest(self, frames, *, start, end, settings, bar_times, effective_starts):
        self.calls += 1
        assert self.calls == 1
        assert frames and set(bar_times) == set(frames)
        assert all(frame["timestamp"][0] < start for frame in frames.values())
        assert all(symbol in frames for symbol in effective_starts)
        equity = pl.DataFrame({
            "timestamp": [start, end], "valuation_time": [start, end],
            "equity": [float(settings.initial_cash)] * 2,
            "equity_exact": [str(settings.initial_cash)] * 2,
            "cash": [float(settings.initial_cash)] * 2, "holdings": [0, 0],
        })
        return BacktestResult(
            symbol="PORTFOLIO", strategy_spec=strategy_spec(self), settings=settings,
            equity=equity, trades=pl.DataFrame(), orders=pl.DataFrame(),
            metrics={"initial_cash": float(settings.initial_cash),
                     "final_equity": float(settings.initial_cash), "total_return": 0.0},
            metadata={"tickers": sorted(frames), "allocation_summary": "This example holds cash."},
        )


@pytest.fixture
def research(tmp_path):
    registry = builtin_registry()
    registry.register(CashPortfolio.name, "1", lambda config: CashPortfolio(),
                      label="Example portfolio", default_config={})
    app = Research(tmp_path / "data", tmp_path / "runs", strategies=registry)
    for symbol in ("AAA", "BBB"):
        days = (2, 3, 4, 5, 8, 9)
        frame = pl.DataFrame({
            "timestamp": [stamp(day) for day in days], "symbol": [symbol] * len(days),
            "open": [100.] * len(days), "high": [101.] * len(days),
            "low": [99.] * len(days), "close": [100.] * len(days),
            "volume": [1000.] * len(days),
        })
        app.pipeline.ingest_frame(DataRequest(symbol, stamp(2), stamp(10), timeframe="1d"), frame)
    return app


def run(research, strategy=None, **kwargs):
    return research.backtest(["AAA", "BBB"], strategies=[strategy or CashPortfolio()],
                             start=stamp(5), end=stamp(10), **kwargs)


def test_extension_runs_once_isolated_and_roundtrips(research):
    strategy = CashPortfolio()
    settings = ExecutionSettings(initial_cash=1234)
    for _ in range(2):
        result = run(research, strategy, settings=settings)
        assert strategy.calls == 0
        assert len(result.results) == 1
        saved = research.load_run(result.run_id).results[0]
        assert saved.symbol == "PORTFOLIO"
        assert saved.metadata["tickers"] == ["AAA", "BBB"]
        assert saved.metadata["strategy_owned_execution"] is True
        assert saved.metadata["layer"] == "raw"
        assert saved.settings == settings
        assert saved.strategy_spec == strategy_spec(strategy)
        assert saved.equity.equals(result.results[0].equity)
        assert result.manifest["account_mode"] == "shared_long_only_usd_portfolios"


def test_extension_has_its_own_account_in_strategy_comparison(research):
    signal = UnifiedStrategy(execution_timeframe="1d", factors=[],
                             rules=[dict(name="buy", role="entry", condition=dict(op="always"))])
    batch = research.backtest(["AAA", "BBB"], strategies=[CashPortfolio(), signal],
                              start=stamp(5), end=stamp(10), settings=ExecutionSettings(commission_fixed=1))
    cash, invested = batch.results
    assert cash.metrics["final_equity"] == 10_000 and cash.orders.is_empty()
    assert invested.metrics["final_equity"] == 9_998 and invested.trades.height == 2
    assert batch.comparison["total_pnl"].to_list() == [0, -2]
    assert research.load_run(batch.run_id).comparison.equals(batch.comparison)


@pytest.mark.parametrize("allocation_mode", ["holding_slots", "fixed_tenth"])
def test_extension_rejects_external_allocation_before_preflight(research, allocation_mode, monkeypatch):
    monkeypatch.setattr(research, "_snapshot", lambda *args, **kwargs: pytest.fail("preflight called"))
    with pytest.raises(ValueError, match="own capital allocation"):
        run(research, allocation_mode=allocation_mode)


def test_extension_rejects_unsupported_timeframe_before_preflight(research, monkeypatch):
    monkeypatch.setattr(research, "_snapshot", lambda *args, **kwargs: pytest.fail("preflight called"))
    with pytest.raises(ValueError, match="supports timeframes"):
        run(research, timeframe="1h")


def test_retired_independent_allocation_is_rejected_before_preflight(research, monkeypatch):
    monkeypatch.setattr(research, "_snapshot", lambda *args, **kwargs: pytest.fail("preflight called"))
    with pytest.raises(ResearchError, match="shared allocation"):
        run(research, allocation_mode="initial_split")


@pytest.mark.parametrize("defect", ["return_type", "symbol", "strategy_spec", "settings"])
def test_extension_contract_errors_are_not_saved(research, monkeypatch, defect):
    original = CashPortfolio.run_backtest

    def broken(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if defect == "return_type":
            return None
        if defect == "symbol":
            result.symbol = "AAA"
        elif defect == "strategy_spec":
            result.strategy_spec = {"name": "different", "version": "1", "config": {}}
        else:
            result.settings = ExecutionSettings(initial_cash=1)
        return result

    monkeypatch.setattr(CashPortfolio, "run_backtest", broken)
    with pytest.raises((ValueError, TypeError), match="Portfolio strategy"):
        run(research)
    assert research.list_runs() == []


def test_dashboard_uses_strategy_owned_sizing_and_runs(research, monkeypatch):
    import dashboard.pages.backtest as page

    monkeypatch.setattr(page, "_extension_test_research", research, raising=False)
    view = AppTest.from_string(
        "from dashboard.pages.backtest import _backtest_page, _extension_test_research\n"
        "_backtest_page(_extension_test_research)"
    ).run()
    view.radio(key="backtest-strategy-source").set_value("registered").run()
    view.selectbox(key="backtest-registered").set_value((CashPortfolio.name, "1")).run()
    assert not view.exception
    assert not any(item.label == "Capital allocation" for item in view.radio)
    assert not any(item.label == "Parallel workers" for item in view.number_input)
    assert any("controlled by the selected portfolio strategy" in item.value for item in view.caption)
    next(item for item in view.date_input if item.label.startswith("Start date")).set_value(date(2024, 1, 5))
    next(item for item in view.date_input if item.label.startswith("End date")).set_value(date(2024, 1, 10))
    next(item for item in view.button if item.label == "Validate all data and run").click().run()
    assert not view.exception and not view.error
    assert any("This example holds cash." == item.value for item in view.caption)
    assert not any("Entry budget = available cash" in item.value for item in view.caption)
    saved = research.load_run(research.list_runs()[0]["run_id"])
    assert saved.manifest["allocation_mode"] == "per_entry"
    assert len(saved.results) == 1


def test_progress_routes_through_extension_and_only_completes_after_save(research, monkeypatch):
    from research.progress import BacktestProgress
    import research.api as api
    original = CashPortfolio.run_backtest
    saved = api.save_run
    events = []

    def reporting(self, *args, **kwargs):
        self.report_progress(BacktestProgress('simulation', 0, 1, date(2024, 1, 5)))
        result = original(self, *args, **kwargs)
        self.report_progress(BacktestProgress('simulation', 1, 1, date(2024, 1, 5)))
        return result

    def saving(*args):
        assert events[-1].stage == 'saving'
        assert not any(e.stage == 'complete' for e in events)
        return saved(*args)

    monkeypatch.setattr(CashPortfolio, 'run_backtest', reporting)
    monkeypatch.setattr(api, 'save_run', saving)
    run(research, progress=events.append)
    assert events[0].stage == 'validation'
    assert events[-1].stage == 'complete'
    assert any(e.current_date == date(2024, 1, 5) for e in events)
    assert [e.completed for e in events if e.stage == 'validation' and e.total == 2] == [0, 1, 2]


def test_failed_save_never_reports_complete(research, monkeypatch):
    import research.api as api
    from research.errors import ResearchError
    events = []

    def fail(*args):
        raise ResearchError('save failed')

    monkeypatch.setattr(api, 'save_run', fail)
    with pytest.raises(ResearchError, match='save failed'):
        run(research, progress=events.append)
    assert events[-1].stage == 'saving'
    assert not any(e.stage == 'complete' for e in events)
