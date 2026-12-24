from types import SimpleNamespace

import polars as pl

from dashboard.trade_summary import most_traded_tickers


def result(symbols, pnl, *, variant=1):
    return SimpleNamespace(strategy_spec={'name': 'example', 'version': '1', 'config': {'variant': variant}},
                           completed_trades=pl.DataFrame({'symbol': symbols, 'net_pnl': pnl}))


def test_ticker_summary_counts_round_trips_and_separates_strategy_variants():
    first = result(['AAA', 'BBB', 'AAA', 'CCC'], [20., 7., -5., 0.])
    second = result(['BBB', 'AAA'], [-3., 2.])
    other_strategy = result(['AAA'], [100.], variant=2)
    summary = most_traded_tickers([first, second, other_strategy])
    assert summary['completed_trades'].to_list() == [3, 2, 1, 1]
    row = summary.row(0, named=True)
    assert row['symbol'] == 'AAA'
    assert (row['profit'], row['loss'], row['net_pnl']) == (22., -5., 17.)
    assert summary['net_pnl'].sum() == 121
    assert summary.filter(pl.col('symbol') == 'AAA').height == 2
    assert first.completed_trades.height == 4


def test_ticker_summary_empty_or_missing_completed_trades():
    empty = SimpleNamespace(completed_trades=pl.DataFrame())
    assert most_traded_tickers([empty]).is_empty()
    assert most_traded_tickers([]).columns == ['strategy', 'symbol', 'completed_trades', 'profit', 'loss', 'net_pnl']
