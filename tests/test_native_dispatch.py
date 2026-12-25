"""Opt-in strict execution, automatic fallback and saved engine diagnostics."""

import os
import shutil
import sys
from unittest.mock import patch

import pytest
from polars.testing import assert_frame_equal

from research import ResearchError
from research.backtesting import ExecutionSettings, native_backend, native_build
from test_backtest_checkpoints import _interrupt
from test_mtf_portfolio import signals, simulate
from test_strategy_batch import app, _options
from test_strategy_snapshots import _single


_COMPILER = pytest.mark.skipif(sys.platform != "linux" or not shutil.which("g++", path=os.defpath),
                               reason="Native execution requires a Linux system g++")


def test_unavailable_compiler_falls_back_before_recording_or_fails_on_request(app, monkeypatch):
    opts = dict(_options(), strategies=[_single("15m", 2)], allocation_mode="holding_slots")
    with patch.object(native_build, "load_library", side_effect=AssertionError("unexpected build")):
        python = app.backtest(**opts, execution_engine="python")
    assert python.manifest["execution_engine_used"] == "python"
    assert "engine_fallback" not in python.manifest
    monkeypatch.setattr(native_build, "load_library", lambda: None)
    monkeypatch.setattr(native_build, "load_error", lambda: "No compiler.")
    automatic = app.backtest(**opts)
    reloaded = app.load_run(automatic.run_id)
    assert reloaded.manifest["execution_engine"] == "auto"
    assert reloaded.manifest["execution_engine_used"] == "python"
    assert reloaded.manifest["engine_fallback"] == "No compiler."
    assert_frame_equal(python.results[0].orders, reloaded.results[0].orders, check_exact=True)
    with pytest.raises(ResearchError, match="No compiler"):
        app.backtest(**opts, execution_engine="native")
    assert len(app.list_runs()) == 2


def test_invalid_and_unsupported_engine_choices_rejected_before_data_access(app):
    opts = dict(_options(), strategies=[_single("15m", 2)])
    with patch.object(app, "_snapshot", side_effect=AssertionError("unexpected data access")):
        with pytest.raises(ResearchError, match="execution_engine"):
            app.backtest(**opts, execution_engine="gpu")
        with pytest.raises(ResearchError, match="holding_slots"):
            app.backtest(**opts, execution_engine="native")


def test_changed_engine_request_or_sources_cannot_reuse_completed_checkpoints(app):
    strategies = [_single("15m", i) for i in (2, 3)]
    _interrupt(app, strategies, 1, execution_engine="python")
    opts = dict(_options(), strategies=strategies, workers=1)
    assert "resumed" not in app.backtest(**opts).manifest["batch_execution"]
    with patch.object(native_build, "source_fingerprint", return_value="changed"):
        assert "resumed" not in app.backtest(**opts, execution_engine="python").manifest["batch_execution"]
    assert app.backtest(**opts, execution_engine="python").manifest["batch_execution"]["resumed"] == 1


@_COMPILER
@pytest.mark.parametrize("workers", [1, 2])
def test_native_profiles_and_worker_choice_survive_reload(app, workers):
    strategies = [_single("15m", 2)] * 3
    opts = dict(_options(), strategies=strategies, workers=workers, allocation_mode="holding_slots",
                initial_available_holdings=1, report_mode="standard")
    reference = app.backtest(**opts, execution_engine="python")
    run = app.backtest(**opts, execution_engine="native", profile=True)
    saved = app.load_run(run.run_id)
    assert saved.manifest["execution_engine"] == "native"
    for detail in saved.manifest["strategy_runs"]:
        assert detail["execution_engine_used"] == "native"
        assert "engine_fallback" not in detail
        assert detail["account_profile"]["seconds"]["native_execution"] > 0
    assert_frame_equal(saved.comparison, reference.comparison, check_exact=True)
    for result, expected in zip(saved.results, reference.results, strict=True):
        assert result.metrics == expected.metrics
        assert_frame_equal(result.orders, expected.orders, check_exact=True)


@_COMPILER
def test_precision_fallback_restarts_the_whole_account():
    # The fractional share count fits Python's ledger but exceeds signed int64 units.
    opts = dict(allocation_mode="holding_slots", initial_available_holdings=1,
                settings=ExecutionSettings(initial_cash=10**14, fractional_shares=True))
    decisions = {"A": signals(buy=[0], sell=[1])}
    diagnostics = {}
    actual = simulate(decisions, engine_diagnostics=diagnostics, **opts)
    assert diagnostics["execution_engine_used"] == "python"
    assert "numeric" in diagnostics["engine_fallback"]
    expected = simulate(decisions, execution_engine="python", **opts)
    assert actual.orders.height == 2
    assert_frame_equal(actual.orders, expected.orders, check_exact=True)
    with pytest.raises(ResearchError, match="numeric"):
        simulate(decisions, execution_engine="native", **opts)


@_COMPILER
def test_custom_exit_reason_and_invalid_signals_preserve_the_reference_contract():
    decision = signals(buy=[0], sell=[1])
    decision.exit_reason = None
    diagnostics = {}
    result = simulate({"A": decision}, allocation_mode="holding_slots", engine_diagnostics=diagnostics)
    assert diagnostics["execution_engine_used"] == "python"
    assert result.open_positions.height == 1
    with pytest.raises(ValueError, match="cannot both be true"):
        simulate({"A": signals(buy=[0], short=[0])}, options={"enable_shorts": True},
                 allocation_mode="holding_slots", execution_engine="native")


@_COMPILER
def test_input_copy_limit_honors_automatic_and_strict_execution(monkeypatch):
    monkeypatch.setattr(native_backend, "_MAX_COPY_BYTES", 0)
    decision = signals(buy=[0])
    decision.long_entry = decision.long_entry[::-1]
    diagnostics = {}
    simulate({"A": decision}, allocation_mode="holding_slots", engine_diagnostics=diagnostics)
    assert "private copies" in diagnostics["engine_fallback"]
    with pytest.raises(ResearchError, match="private copies"):
        simulate({"A": decision}, allocation_mode="holding_slots", execution_engine="native")
