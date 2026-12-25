"""Ledger spilling preserves decisions, execution evidence and exact cash accounting."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import fields
from decimal import Decimal
from threading import Barrier

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal
import pyarrow.parquet as pq
import pytest

from research.backtesting import ExecutionSettings, streaming
from research.backtesting.metrics import calculate_metrics
from test_factor_engine import frame, simulate as simulate_factors
from test_mtf_portfolio import MONDAY, STEP, signals, simulate as simulate_signals


def _check(tmp_path, index, run, tables):
    eager = run()
    with streaming.stream_tables(tmp_path, index) as written:
        streamed = run()
    assert written == tables
    for field in fields(eager):
        expected, actual = getattr(eager, field.name), getattr(streamed, field.name)
        if field.name in written:
            assert actual.is_empty() and actual.schema == expected.schema
            path = tmp_path / f"{index}-{field.name}.parquet"
            with pq.ParquetFile(path) as reader:
                for i in range(reader.num_row_groups):
                    assert reader.metadata.row_group(i).num_rows <= streaming._GROUP_ROWS
            actual = pl.read_parquet(path)
        if isinstance(expected, pl.DataFrame):
            assert_frame_equal(actual, expected, check_exact=True)
            for name, dtype in expected.schema.items():
                if dtype == pl.Float64:
                    assert expected[name].to_numpy().tobytes() == actual[name].to_numpy().tobytes()
        else:
            assert actual == expected
    original_metrics = calculate_metrics(eager.equity, eager.trades)
    assert all(streamed.metrics[key] == value for key, value in original_metrics.items())
    return eager


_SIGNAL = {"orders", "trades", "completed_trades"}
_FACTOR = {"orders", "trades", "factor_values", "rebalances", "targets", "positions"}


def test_full_slot_rejections_keep_each_decision_and_exact_cash_scale(tmp_path):
    stamps = [MONDAY + i * STEP for i in range(4)]

    def run():
        return simulate_signals(
            {s: signals(4, buy=[0, 1, 2]) for s in "ABCDE"}, stamps=stamps,
            values=dict(prices=[17.45] * 4, volume=[100, 0, 100, 100]),
            settings=ExecutionSettings(initial_cash=10000.0, fractional_shares=True),
            allocation_mode="holding_slots", initial_available_holdings=3,
        )

    result = _check(tmp_path, 0, run, _SIGNAL)
    # A rejected allocation of one third leaves cash unchanged numerically,
    # while the Decimal subtraction preserves its new scale.
    initial, after_rejection, after_fills, final = result.equity["cash_exact"]
    assert initial == "10000.0"
    assert after_rejection == "10000." + "0" * 795
    assert after_fills == final == result.trades["cash_exact"][-1]
    rejected = result.orders.filter(pl.col("reason") == "no_available_holdings")
    assert rejected.select("symbol", "bar_timestamp", "decision_bar_timestamp", "signal_evidence").rows() == [
        (s, stamps[i + 1], stamps[i], f'{{"bar": {i}}}') for i in (1, 2) for s in "DE"
    ]
    assert rejected["cash_exact"].to_list() == [final] * 4
    for column in ("entry_budget", "fees", "quantity", "requested_quantity", "holdings"):
        assert rejected[column + "_exact"].to_list() == ["0"] * 4


@pytest.mark.parametrize("short", [True, False])
def test_streamed_rejections_pending_exits_fees_and_exact_cash(tmp_path, monkeypatch, short):
    # Every append writes immediately, including the zero-volume exit whose
    # decision must be available again on the next bar despite the flush.
    monkeypatch.setattr(streaming, "_GROUP_ROWS", 1)
    stamps = [MONDAY + i * STEP for i in range(10)]
    values = dict(prices=[101, 100, 100, 97, 103, 99, 100, 100, 98, 102],
                  volume=[100, 100, 0, 100, 100, 100, 100, 100, 100, 100])
    actions = {"short": [0, 3, 5, 7], "cover": [1, 4, 6, 8]} if short else {
        "buy": [0, 3, 5, 7], "sell": [1, 4, 6, 8]}

    def run():
        return simulate_signals(
            {s: signals(len(stamps), **actions) for s in ("A", "B")}, stamps=stamps, values=values,
            options={"enable_shorts": short, "trailing_stop": .12},
            settings=ExecutionSettings(fractional_shares=True, commission_fixed=.5, slippage_bps=1),
            allocation_mode="holding_slots", initial_available_holdings=1,
            entry_readiness={s: np.ones(len(stamps), dtype=bool) for s in ("A", "B")},
        )

    result = _check(tmp_path, 0, run, _SIGNAL)
    assert {"no_reported_volume", "no_available_holdings"} <= set(result.orders["reason"])
    assert result.trades["decision_bar_timestamp"][1] == stamps[1]
    assert result.trades["bar_timestamp"][1] == stamps[3]
    assert result.metrics["completed_trade_count"] == result.completed_trades.height > 1
    assert Decimal(result.metrics["realized_pnl_exact"]) == sum(
        Decimal(v) for v in result.completed_trades["net_pnl_exact"])


def test_streamed_factor_audits_include_execution_adjustments_and_final_expiry(tmp_path, monkeypatch):
    monkeypatch.setattr(streaming, "_GROUP_ROWS", 2)

    def run():
        return simulate_factors(
            {"A": frame("A", [10, 11, 12, 9, 12, 15, 14, 11]),
             "B": frame("B", [10, 10, 16, 13, 11, 12, 16, 17]),
             "C": frame("C", [12, 11, 12, 14, 12, 10, 11, 12])},
            settings=ExecutionSettings(fractional_shares=True, commission_bps=2),
        )

    result = _check(tmp_path, 0, run, _FACTOR)
    assert result.rebalances["status"][-1] == "expired"
    assert result.targets["execution_target_weight"].drop_nulls().len() > 0
    assert result.open_positions.height and result.trades.height > 2
    assert result.metrics["gross_turnover"] == sum(result.rebalances["turnover"])


def test_empty_streamed_tables_retain_types(tmp_path):
    result = _check(tmp_path, 0, lambda: simulate_signals({"A": signals()}), _SIGNAL)
    assert result.orders.is_empty()


def test_large_evidence_flushes_before_the_row_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(streaming, "_EVIDENCE_LIMIT", 1024)
    with streaming.stream_tables(tmp_path, 0):
        table = streaming.LedgerTable(streaming.claim_tables(), "orders",
                                      {"signal_evidence": pl.String, "cash": pl.Float64})
        for cash in (-0.0, 0.0, None):
            table.append({"signal_evidence": "X" * 1200, "cash": cash})
            assert table.pending == 0
        table.finish()
    path = tmp_path / "0-orders.parquet"
    with pq.ParquetFile(path) as reader:
        assert reader.num_row_groups == 3
    assert np.signbit(pl.read_parquet(path)["cash"][0])


def test_worker_contexts_cannot_steal_each_others_ledgers(tmp_path):
    barrier = Barrier(2, timeout=10)

    def account(index):
        symbol = f"X{index}"
        with streaming.stream_tables(tmp_path, index) as written:
            barrier.wait()
            simulate_signals({symbol: signals(buy=[0])})
            assert written == _SIGNAL
            # A second low-level engine in the same context must stay eager.
            second = simulate_signals({"OTHER": signals(buy=[0])})
            assert second.orders["symbol"].to_list() == ["OTHER"]
        assert pl.read_parquet(tmp_path / f"{index}-orders.parquet")["symbol"].to_list() == [symbol]

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(account, [0, 1]))
