"""Rejection summaries count order attempts independently of the trade ledger."""

import csv
from hashlib import sha256
import json
from unittest.mock import patch
from zipfile import ZipFile

import polars as pl
import pytest

from research.backtesting.metrics import order_summary
from research.backtesting.streaming import stream_tables
from research.run_archive import import_run, summary_csv
from research.runs import load_run, save_run
from test_factor_engine import frame, simulate as simulate_factors
from test_mtf_portfolio import MONDAY, STEP, signals, simulate
from test_research_runs_review import manifest


def _attempts(short=False):
    stamps = [MONDAY + i * STEP for i in range(5)]
    orders = dict(short=[0, 1], cover=[1, 2]) if short else dict(buy=[0, 1], sell=[1, 2])
    return simulate(
        {"A": signals(**orders), "B": signals(**orders)},
        stamps=stamps, options={"enable_shorts": short},
        values=dict(volume=[100, 100, 0, 100, 100]),
        allocation_mode="holding_slots", initial_available_holdings=1,
    )


@pytest.mark.parametrize("short", [True, False])
def test_streamed_orders_count_retries_and_use_action_not_side(tmp_path, short):
    # B is rejected twice while A is held. A's first exit has zero volume.
    eager = _attempts(short)
    with stream_tables(tmp_path, 0):
        streamed = _attempts(short)
    assert streamed.orders.is_empty()
    assert streamed.metrics == eager.metrics
    expected = dict(order_count=5, rejected_order_count=3, order_rejection_rate=3 / 5,
                    entry_order_count=3, rejected_entry_count=2, entry_rejection_rate=2 / 3,
                    exit_order_count=2, rejected_exit_count=1, exit_rejection_rate=1 / 2)
    reasons = [
        dict(reason="no_available_holdings", position_action="entry", count=2),
        dict(reason="no_reported_volume", position_action="exit", count=1),
    ]
    assert {k: streamed.metrics[k] for k in expected} == expected
    assert streamed.metadata["order_rejections"] == reasons
    assert order_summary(pl.scan_parquet(tmp_path / "0-orders.parquet")) == (expected, reasons)


def test_no_orders_and_no_exits_have_undefined_rates(tmp_path):
    empty = simulate({"A": signals()})
    for key in ("order", "entry", "exit"):
        assert empty.metrics[f"{key}_rejection_rate"] is None
    assert empty.metrics["order_count"] == 0
    assert empty.metadata["order_rejections"] == []
    entry_only = simulate({"A": signals(buy=[0])})
    assert entry_only.metrics["entry_rejection_rate"] == 0.0
    assert entry_only.metrics["exit_rejection_rate"] is None
    saved = save_run(tmp_path, [empty], manifest())
    row, = csv.DictReader(summary_csv(saved).decode().splitlines())
    assert row["order_count"] == "0"
    assert row["order_rejection_rate_pct"] == ""


def test_factor_orders_have_no_entry_exit_split_and_reduced_is_a_fill():
    result = simulate_factors({"A": frame("A", [10, 11, 12], volumes=[100, 100, 0])})
    assert result.metrics["order_rejection_rate"] == 1
    assert "entry_rejection_rate" not in result.metrics
    assert result.metadata["order_rejections"] == [
        dict(position_action=None, reason="no_reported_volume", count=1)]
    orders = pl.LazyFrame({"status": ["reduced", "rejected", "filled"], "side": ["buy"] * 3})
    metrics, reasons = order_summary(orders)
    assert metrics == dict(order_count=3, rejected_order_count=1, order_rejection_rate=1 / 3)
    assert reasons == [dict(position_action=None, reason=None, count=1)]
    assert order_summary(pl.LazyFrame({"custom": [1]})) == ({}, [])


def test_ranking_and_csv_preserve_strategy_mapping_and_use_percentages(tmp_path):
    saved = save_run(tmp_path, [_attempts(), simulate({"A": signals()})], manifest())
    with patch.object(pl, "scan_parquet", side_effect=AssertionError("unexpected ledger scan")):
        restored = load_run(tmp_path, saved.run_id)
        rows = {r["result_index"]: r for r in csv.DictReader(summary_csv(restored).decode().splitlines())}
    assert saved.comparison.equals(restored.comparison)
    assert rows["0"]["rejected_order_count"] == "3"
    assert float(rows["0"]["order_rejection_rate"]) == 0.6
    assert float(rows["0"]["order_rejection_rate_pct"]) == 60
    assert float(rows["0"]["entry_rejection_rate_pct"]) == pytest.approx(200 / 3)
    assert float(rows["0"]["exit_rejection_rate_pct"]) == 50
    assert rows["1"]["entry_rejection_rate_pct"] == ""


def test_legacy_reconstruction_is_cached_and_does_not_change_the_saved_record(tmp_path):
    original = _attempts()
    saved = save_run(tmp_path, [original], manifest())
    path = saved.path / "manifest.json"
    document = json.loads(path.read_text())
    entry, = document["results"]
    del entry["metadata"]["order_rejections"]
    for key in order_summary(original.orders.lazy())[0]:
        del entry["metrics"][key]
    path.write_text(json.dumps(document))
    (saved.path / "manifest.sha256").write_text(sha256(path.read_bytes()).hexdigest())
    with patch.object(pl, "scan_parquet", wraps=pl.scan_parquet) as scan:
        restored = load_run(tmp_path, saved.run_id)
        assert restored.comparison.equals(saved.comparison)
        assert restored.manifest == document
        assert restored.results[0].metrics == original.metrics
        restored.results[0].metadata["order_rejections"][0]["count"] = 9999
        again = load_run(tmp_path, saved.run_id)
        assert again.results[0].metadata == original.metadata
        scan.assert_called_once_with(saved.path / "0-orders.parquet")
    assert json.loads(path.read_text()) == document

    # Older ZIP exports contain a CSV without these fields. The verified
    # tables supply the report while the original manifest stays untouched.
    archive = tmp_path / "legacy.zip"
    with ZipFile(archive, "w") as out:
        for artifact in saved.path.iterdir():
            out.write(artifact, artifact.name)
        out.writestr("strategy_summary.csv", "strategy,trade_count\nunified,2\n")
    imported = import_run(tmp_path / "restored", archive)
    assert imported.manifest == document
    assert imported.results[0].metadata == original.metadata
    assert summary_csv(imported) == summary_csv(saved)
