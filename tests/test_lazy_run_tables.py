"""Reopening an archived comparison should not read every account into RAM."""

from dataclasses import fields
from pathlib import Path
from unittest.mock import Mock, patch

import polars as pl
import pytest

from dashboard.backtest_tables import paged_table
from dashboard.return_columns import account_returns
from research import ResearchError
from research.backtesting import BacktestResult
from research.runs import list_runs, load_run, save_run
from test_research_runs_review import manifest, result


def test_ranking_and_summary_use_no_parquet_rows_until_inspection(tmp_path):
    original = result()
    saved = save_run(tmp_path, [original, original], manifest())
    with (patch.object(pl, "scan_parquet", wraps=pl.scan_parquet) as scan,
          patch.object(pl, "read_parquet", side_effect=AssertionError("eager read"))):
        run = load_run(tmp_path, saved.run_id)
        assert run.comparison.equals(saved.comparison)
        assert len(run.results) == 2
        account = run.results[1]
        assert isinstance(account, BacktestResult)
        assert fields(account) == fields(original)
        assert account.metrics == original.metrics
        assert list_runs(tmp_path)[0]["tickers"] == ["AAPL"]
        assert "PORTFOLIO" in repr(account)
        scan.assert_not_called()
        assert account.orders.equals(original.orders)
        assert [Path(call.args[0]).name for call in scan.call_args_list] == ["1-orders.parquet"]
        assert account.scan_table("trades").collect().equals(original.trades)
        assert scan.call_count == 2


def test_table_changes_are_detected_after_open_and_on_reopen(tmp_path):
    saved = save_run(tmp_path, [result()], manifest())
    run = load_run(tmp_path, saved.run_id)
    artifact = saved.path / "0-orders.parquet"
    content = artifact.read_bytes()
    artifact.write_bytes(bytes([content[0] ^ 1]) + content[1:])
    with pytest.raises(ResearchError, match="changed"):
        run.results[0].scan_table("orders")
    with pytest.raises(ResearchError, match="checksum"):
        load_run(tmp_path, saved.run_id)


def test_saved_pages_keep_original_order_numbers_and_previous_valuation(tmp_path):
    original = result()
    original.orders = pl.DataFrame({"value": range(1201)})
    original.equity = pl.DataFrame({"equity": [100.0 + n for n in range(1201)]})
    saved = save_run(tmp_path, [original], manifest())
    account = load_run(tmp_path, saved.run_id).results[0]
    ui = Mock()
    ui.number_input.return_value = 3
    orders = account.scan_table("orders").with_row_index("order_number", offset=1)
    paged_table(ui, orders, key="orders", label="Orders")
    page = ui.dataframe.call_args.args[0]
    assert page.row(0) == (1001, 1000)
    assert page.height == 201
    paged_table(ui, account.scan_table("equity"), key="equity", label="Account", preceding=1,
                transform=lambda rows: account_returns(rows, 100))
    expected = account_returns(original.equity, 100).slice(1000)
    assert ui.dataframe.call_args.args[0].equals(expected)


def test_list_summary_does_not_expose_cached_mutable_values(tmp_path):
    save_run(tmp_path, [result()], manifest())
    one, = list_runs(tmp_path)
    one["strategy_names"].clear()
    one["tickers"].clear()
    two, = list_runs(tmp_path)
    assert two["strategy_names"] and two["tickers"] == ["AAPL"]
