"""Saved and live strategy comparisons keep account values and audit details distinct."""

from datetime import UTC, datetime
from decimal import Decimal

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from research.backtesting import BacktestResult, ExecutionSettings, compare_results
from research.backtesting.compare import strategy_labels, total_pnl
from research.runs import load_run, save_run


def _spec(name, source="examples/one.py", alpha="examples/alphas.py"):
    return dict(name="file_strategy", version="1", config=dict(
        strategy_id=name, strategy_file=source, alpha_file=alpha,
    ))


def _result(name, value, *, source="examples/one.py", initial=100):
    stamps = [datetime(2024, 1, d, tzinfo=UTC) for d in (3, 4)]
    equity = pl.DataFrame({"timestamp": stamps, "valuation_time": stamps, "equity": [float(initial), float(value)],
                           "equity_exact": [str(initial), str(value)]})
    return BacktestResult(
        "PORTFOLIO", _spec(name, source), ExecutionSettings(initial_cash=initial), equity,
        pl.DataFrame(), pl.DataFrame(),
        {"initial_cash": float(initial), "final_equity": float(value), "total_return": float(value) / initial - 1,
         "max_drawdown": max(0, 1 - float(value) / initial), "trade_count": 1, "total_fees": 1.0},
    )


def test_label_disambiguation_includes_source_and_alpha_only_as_needed():
    registered = {"name": "variant"}
    specs = [_spec("one"), _spec("same"), _spec("same", "examples/two.py"),
             _spec("same", alpha="examples/other.py"), registered, registered]
    names = strategy_labels(specs)
    assert len(set(names)) == len(specs)
    assert names[:4] == ["one", "same · examples/one.py · examples/alphas.py", "same · examples/two.py",
                         "same · examples/one.py · examples/other.py"]


def test_rank_uses_unrounded_equity_after_costs_including_open_positions():
    # The display float for every account rounds to the same amount.
    initial = 10 ** 18
    results = [_result("loss", "999999999999999999.99999", initial=initial),
               _result("best", "1000000000000000000.001", initial=initial),
               _result("flat", "1000000000000000000", initial=initial),
               _result("tied", "1000000000000000000.001", initial=initial)]
    results[0].metrics["realized_pnl"] = 100.0
    results[1].metrics["realized_pnl"] = -100.0
    comparison = compare_results(results)
    assert comparison.select("rank", "result_index", "strategy", "total_pnl").rows() == [
        (1, 1, "best", 0.001), (1, 3, "tied", 0.001), (3, 2, "flat", 0.0), (4, 0, "loss", -0.00001)]
    assert comparison["total_pnl_exact"].to_list() == ["0.001", "0.001", "0", "-0.00001"]
    assert results[0].strategy_spec["config"]["strategy_id"] == "loss"
    assert "rank" not in results[0].metrics
    assert "rank" not in compare_results([results[0]]).columns


def test_total_pnl_accepts_custom_ledger_and_metric_formats(tmp_path):
    result = _result("custom", 125)
    result.equity = pl.DataFrame()
    assert total_pnl(result) == Decimal(25)
    result.metrics = {"total_pnl_exact": "0.0000000001", "total_pnl": 0.0}
    assert total_pnl(result) == Decimal("0.0000000001")
    result.metrics = {}
    with pytest.raises(ValueError, match="custom"):
        total_pnl(result)
    result.metrics = {"final_equity_exact": "invalid"}
    with pytest.raises(ValueError, match="custom"):
        save_run(tmp_path, [_result("valid", 110), result], {})
    assert not list(tmp_path.iterdir())


def test_saved_ranking_opens_winner_and_keeps_each_results_data_separate(tmp_path, monkeypatch):
    from dashboard.pages import backtest

    results = [_result("same", 96), _result("same", 106, source="examples/two.py")]
    results[0].completed_trades = pl.DataFrame({"symbol": ["A"], "net_pnl": [-4.0]})
    results[1].completed_trades = pl.DataFrame({"symbol": ["B"], "net_pnl": [6.0]})
    stamp = "2024-01-03T00:00:00+00:00"
    shared = dict(mode="batch", timeframe="15m", trade_valid_stretches=True, tickers=["A", "B"],
                  requested_tickers=["A", "B"], unavailable_bars={"A": [stamp]}, start=stamp,
                  warnings=[dict(ticker="", code="shared", message="Shared")],
                  additional_feeds={"1d": {"unavailable_bars": {"B": [stamp, stamp]}}},
                  strategy_runs=[
                      dict(timeframe="15m", mode="signals", entry_windows={"A": 0, "B": 4}),
                      dict(timeframe="1d", mode="portfolio", entry_windows={"A": 1, "B": 1},
                           stale_positions={"B": dict(last_close_time=stamp, price=53, age_bars=1, market_value=106)},
                           warnings=[dict(ticker="B", code="stale_valuation", message="Stale")]),
                  ])
    saved = save_run(tmp_path, results, shared)
    restored = load_run(tmp_path, saved.run_id)
    assert saved.comparison.equals(restored.comparison)
    assert restored.results[0].metrics["final_equity"] == 96
    assert restored.comparison["strategy"].to_list() == ["same · examples/two.py", "same · examples/one.py"]
    monkeypatch.setattr(backtest, "_test_run", restored, raising=False)
    app = AppTest.from_string("from dashboard.pages.backtest import _show_result, _test_run\n_show_result(_test_run)").run()
    assert not app.exception and not app.error

    def table(column):
        return next(t.value for t in app.dataframe if column in t.value.columns)

    ranking = table("rank")
    assert ranking["timeframe"].tolist() == ["1d", "15m"]
    assert ranking["total_pnl"].tolist() == [6., -4.]
    assert ranking["stale_positions"].tolist() == [1, 0]
    assert ranking["max_drawdown_pct"].tolist() == pytest.approx([0., 4.])
    assert app.metric[0].value == "$6.00"
    inspect = app.selectbox(key=f"result-{saved.run_id}")
    assert inspect.value == 1
    assert table("completed_trades")["symbol"].tolist() == ["B"]
    assert table("code")["code"].tolist() == ["shared", "stale_valuation"]
    assert table("Potential opens")["Potential opens"].tolist() == [1, 1]
    assert table("Potential opens")["Missing · 15m"].sum() == 1
    assert table("Potential opens")["Missing · 1d"].sum() == 2
    assert any("Open positions with stale prices" in w.value for w in app.warning)
    assert any("Rebalance decisions" == s.value for s in app.subheader)
    inspect.set_value(0).run()
    assert not app.exception and not app.error
    assert table("completed_trades")["symbol"].tolist() == ["A"]
    assert table("Potential opens")["Potential opens"].tolist() == [0, 4]
    assert table("code")["code"].tolist() == ["shared"]
    assert not any("Open positions with stale prices" in w.value for w in app.warning)
    assert not any("Rebalance decisions" == s.value for s in app.subheader)
    assert table("rank").equals(ranking)
