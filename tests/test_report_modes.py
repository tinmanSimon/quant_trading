"""Reporting and profiling never change the account or execution clock."""

import json
from unittest.mock import patch

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal
import pytest

from research import ResearchError
from research.backtesting.reporting import REPORT_MODES, apply_custom_report
from research.backtesting.signal_schedule import _Rows
from research.backtesting.streaming import stream_tables
from test_backtest_checkpoints import _interrupt
from test_factor_engine import frame, simulate as simulate_factors
from test_mtf_portfolio import MONDAY, STEP, signals, simulate
from test_strategy_batch import app, _options
from test_strategy_snapshots import _single


def attempts(mode="full", *, short=False):
    stamps = [MONDAY + i * STEP for i in range(5)]
    entries = dict(short=[0, 1, 2, 3], cover=[1]) if short else dict(buy=[0, 1, 2, 3], sell=[1])
    return simulate(
        {s: signals(**entries) for s in ("A", "B")}, stamps=stamps, options={"enable_shorts": short},
        values=dict(volume=[100, 100, 0, 100, 100]), report_mode=mode,
        entry_readiness={s: np.ones(5, dtype=bool) for s in ("A", "B")},
        allocation_mode="holding_slots", initial_available_holdings=1,
    )


def compare_reports(full, reduced, mode):
    assert reduced.metadata["report_mode"] == mode
    assert full.metadata["order_rejections"] == reduced.metadata["order_rejections"]
    assert full.metrics == reduced.metrics
    for table in ("equity", "completed_trades", "open_positions", "trades", "orders"):
        expected = getattr(full, table)
        if table == "orders" and mode != "full":
            if mode == "research":
                expected = expected.filter(pl.col("status") != "rejected")
            else:
                expected = expected.with_columns(
                    pl.when(pl.col("status") != "rejected").then("signal_evidence").alias("signal_evidence"))
        if "signal_evidence" in expected.columns and mode == "research":
            expected = expected.with_columns(pl.lit(None, dtype=pl.String).alias("signal_evidence"))
        assert_frame_equal(expected, getattr(reduced, table), check_exact=True)


@pytest.mark.parametrize("mode", REPORT_MODES)
@pytest.mark.parametrize("short", [True, False])
def test_modes_keep_order_totals_and_original_exit_on_retry(tmp_path, mode, short):
    full = attempts(short=short)
    assert full.metrics["rejected_order_count"] == 4
    result = attempts(mode, short=short)
    compare_reports(full, result, mode)
    assert result.trades["symbol"].to_list() == ["A", "A", "B"]
    assert result.trades["decision_bar_timestamp"][1] == MONDAY + STEP
    assert result.trades["decision_timestamp"][1] == MONDAY + 2 * STEP
    assert result.trades["timestamp"][1] == MONDAY + 3 * STEP
    if mode != "research":
        assert json.loads(result.trades["signal_evidence"][1]) == {"bar": 1}
    with stream_tables(tmp_path, 0):
        streamed = attempts(mode, short=short)
    assert streamed.metrics == result.metrics
    for name in ("orders", "trades"):
        assert_frame_equal(pl.read_parquet(tmp_path / f"0-{name}.parquet"), getattr(result, name), check_exact=True)


@pytest.mark.parametrize("engine", ["python", "auto"])
def test_research_counts_a_full_portfolio_without_materializing_rejected_bars(engine):
    # One fill, then every other eligible name keeps trying on each open.
    stamps = [MONDAY + i * STEP for i in range(5)]
    decisions = {f"T{i:03}": signals(buy=[0, 1, 2, 3]) for i in reversed(range(128))}
    options = dict(stamps=stamps, allocation_mode="holding_slots", initial_available_holdings=1)
    full = simulate(decisions, execution_engine="python", **options)
    assert full.metrics["order_count"] == 1 + 4 * 127
    assert full.metrics["order_rejection_rate"] > .99
    assert full.metadata["order_rejections"] == [
        {"position_action": "entry", "reason": "no_available_holdings", "count": 4 * 127}]
    touched = set()
    original = _Rows.__getitem__

    def trace(self, index):
        touched.add(self.frame["symbol"][0])
        return original(self, index)

    diagnostics = {}
    with patch.object(_Rows, "__getitem__", trace):
        research = simulate(decisions, report_mode="research", execution_engine=engine,
                            engine_diagnostics=diagnostics, **options)
    assert touched == (set() if diagnostics["execution_engine_used"] == "native" else {"T000"})
    compare_reports(full, research, "research")


@pytest.mark.parametrize("mode", REPORT_MODES)
def test_portfolio_targets_and_custom_reports(mode):
    factors = simulate_factors({"A": frame("A", [10, 11, 12], volumes=[100, 100, 0])}, report_mode=mode)
    assert factors.metrics["rejected_order_count"] == 1
    assert factors.orders.height == (0 if mode == "research" else 1)
    custom = attempts()
    apply_custom_report(custom, mode)
    compare_reports(attempts(), custom, mode)


@pytest.mark.parametrize("mode", ["standard", "research"])
def test_profiled_reports_are_durable_and_have_separate_checkpoints(app, tmp_path, mode):
    strategies = [_single("15m", 2), _single("15m", 3)]
    options = dict(_options(), allocation_mode="holding_slots", initial_available_holdings=1)
    _interrupt(app, strategies, 1, allocation_mode="holding_slots", initial_available_holdings=1)
    run = app.backtest(**options, strategies=strategies, workers=2, report_mode=mode)
    assert "profile" not in run.manifest and "resumed" not in run.manifest["batch_execution"]
    full = app.backtest(**options, strategies=strategies, workers=1, profile=True)
    assert "resumed" not in full.manifest["batch_execution"]
    profile = full.manifest["profile"]
    assert profile["validation_s"] > 0 and profile["execution_s"] > 0 and profile["peak_rss_bytes"] > 0
    for detail in full.manifest["strategy_runs"]:
        secs = detail["account_profile"]["seconds"]
        for stage in ("simulation", "signal_preparation", "alphas", "schedule", "signal_evidence",
                      "order_records", "save_tables", "write_ledger", "verify_ledger"):
            assert secs[stage] > 0
    assert app.load_run(full.run_id).manifest == full.manifest
    assert run.manifest["report_mode"] == mode
    reloaded = app.import_run(app.export_run(run.run_id, tmp_path / "report.zip"))
    for expected, result in zip(full.results, reloaded.results, strict=True):
        assert result.metrics["rejected_order_count"] > 0
        compare_reports(expected, result, mode)
    resumed = app.backtest(**options, strategies=strategies, workers=1)
    assert resumed.manifest["batch_execution"]["resumed"] == 1
    assert resumed.manifest["report_mode"] == "full"


def test_invalid_reporting_options_fail_before_snapshot(app):
    with patch.object(app, "_snapshot", side_effect=AssertionError):
        for options in (dict(report_mode="summary"), dict(report_mode=None), dict(profile=1)):
            with pytest.raises((ResearchError, ValueError)):
                app.backtest(**_options(), strategies=[_single("1d", 3)], **options)
