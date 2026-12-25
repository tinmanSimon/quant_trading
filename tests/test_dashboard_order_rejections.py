"""Rejection reports read one selected strategy and preserve original order IDs."""

from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.pages import backtest
from research.backtesting import BacktestResult, ExecutionSettings
from research.runs import load_run, save_run


START = datetime(2024, 1, 2, 23, 45, tzinfo=UTC)


def _result(orders, label="example", value=100):
    equity = pl.DataFrame({"timestamp": [START], "valuation_time": [START], "equity": [float(value)]})
    return BacktestResult("PORTFOLIO", dict(name=label, version="1", config={}),
                          ExecutionSettings(initial_cash=100), equity, pl.DataFrame(), orders,
                          {"final_equity": float(value), "total_return": value / 100 - 1})


def _open(tmp_path, monkeypatch, results):
    saved = save_run(tmp_path, results, {})
    restored = load_run(tmp_path, saved.run_id)
    monkeypatch.setattr(backtest, "_test_run", restored, raising=False)
    view = AppTest.from_string("""
import streamlit as st
from dashboard.pages.backtest import _show_result, _test_run

# AppTest cannot click an expander. Keep the inspected result open on each rerun.
for i in range(len(_test_run.results)):
    st.session_state[f"rejections-{_test_run.run_id}-{i}"] = True
_show_result(_test_run)
""").run()
    assert not view.exception and not view.error
    return view, saved.run_id


def _table(view, column):
    return next(t.value for t in view.dataframe if column in t.value.columns)


def test_ranking_reason_counts_filters_and_original_signal(tmp_path, monkeypatch):
    orders = pl.DataFrame({
        "timestamp": [START + timedelta(minutes=15 * i) for i in range(5)],
        "symbol": ["ABC", "A", "A", "A", "ABC"],
        "side": ["buy", "buy", "sell", "buy", "sell"],
        "position_action": ["entry", "entry", "exit", "entry", "exit"],
        "status": ["filled", "rejected", "rejected", "reduced", "rejected"],
        "reason": ["", "no_available_holdings", "no_reported_volume", "affordability_limit", "no_reported_volume"],
        "signal_evidence": [None, None, '{"exit_rule":{"role":"exit","passed":true}}', None, None],
    })
    app, run_id = _open(tmp_path, monkeypatch, [_result(orders.head(1), "quiet"), _result(orders, "active", 110)])
    rank = _table(app, "rank")
    assert rank["strategy"].tolist() == ["active", "quiet"]
    assert rank["order_count"].tolist() == [5, 1]
    assert rank["rejected_order_count"].tolist() == [3, 0]
    assert rank["order_rejection_rate_pct"].tolist() == [60, 0]
    assert rank["entry_rejection_rate_pct"].tolist() == pytest.approx([100 / 3, 0])
    assert rank["exit_rejection_rate_pct"][0] == 100
    assert any("3 of 6 orders rejected (50.00%)" in c.value for c in app.caption)
    summary = _table(app, "rejected_orders")
    assert summary["reason"].tolist() == ["No reported volume", "Portfolio full"]
    assert summary["entries"].tolist() == [0, 1]
    assert summary["exits"].tolist() == [2, 0]
    assert summary["of_rejections_pct"].tolist() == pytest.approx([200 / 3, 100 / 3])
    assert summary["of_orders_pct"].tolist() == [40, 20]
    assert _table(app, "order_number")["order_number"].tolist() == [2, 3, 5]
    key = f"{run_id}-1"
    app.text_input(key=f"reject-ticker-{key}").set_value(" a ")
    app.selectbox(key=f"reject-reason-{key}").set_value("no_reported_volume")
    app.date_input(key=f"reject-from-{key}").set_value(date(2024, 1, 3))
    app.date_input(key=f"reject-to-{key}").set_value(date(2024, 1, 3)).run()
    assert not app.exception
    rejected = _table(app, "order_number")
    assert rejected["order_number"].tolist() == [3]
    assert "signal_evidence" not in rejected.columns
    next(box for box in app.selectbox if box.label == "Inspect rejected order").set_value(3).run()
    assert not app.exception
    assert _table(app, "rule")["rule"].tolist() == ["exit_rule"]
    app.date_input(key=f"reject-to-{key}").set_value(date(2024, 1, 2)).run()
    assert any("first date" in w.value for w in app.warning)
    app.date_input(key=f"reject-from-{key}").set_value(date(2024, 1, 2)).run()
    assert any("No rejected orders match" in c.value for c in app.caption)
    app.selectbox(key=f"result-{run_id}").set_value(0).run()
    assert not app.exception
    assert next(m.value for m in app.metric if m.label == "Exit rejection rate") == "—"
    assert not any(t for t in app.dataframe if "rejected_orders" in t.value.columns)


def test_legacy_rejections_without_actions_page_before_sending_to_browser(tmp_path, monkeypatch):
    orders = pl.DataFrame({"symbol": ["A"] * 500 + ["B", "B"],
                           "status": ["rejected"] * 500 + ["filled", "rejected"]})
    app, run_id = _open(tmp_path, monkeypatch, [_result(orders)])
    assert _table(app, "rejected_orders")["reason"].tolist() == ["Unspecified"]
    assert "entries" not in _table(app, "rejected_orders").columns
    assert len(_table(app, "order_number")) == 500
    next(n for n in app.number_input if n.label == "Rejected orders page").set_value(2).run()
    assert not app.exception
    assert _table(app, "order_number")["order_number"].tolist() == [502]
    app.text_input(key=f"reject-ticker-{run_id}-0").set_value("A").run()
    assert not app.exception
    assert _table(app, "order_number")["order_number"].tolist() == list(range(1, 501))


def test_no_attempts_have_no_rate(tmp_path, monkeypatch):
    app, _ = _open(tmp_path, monkeypatch, [_result(pl.DataFrame(schema={"status": pl.String}))])
    assert any("No orders were submitted" in c.value for c in app.caption)
    assert not any(m for m in app.metric if "rejection" in m.label)
