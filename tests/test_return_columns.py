import polars as pl
import pytest

from dashboard.return_columns import account_returns, completed_trade_returns, summary_returns


def test_trade_percentages_include_costs_and_direction_without_mutation():
    frame = pl.DataFrame({'quantity': [2., 2., 0.], 'entry_price': [100., 100., 100.],
                          'entry_fees': [1., 1., 0.], 'net_pnl': [18., -22., 0.]})
    result = completed_trade_returns(frame)
    assert result['net_return_pct'].to_list()[:2] == pytest.approx([1800/201, -2200/201])
    assert result['net_return_pct'][2] is None
    assert 'net_return_pct' not in frame.columns


def test_account_change_is_both_period_and_cumulative():
    result = account_returns(pl.DataFrame({'equity': [1000., 1100., 990., 0., 0.]}), 1000)
    assert result['period_change_pct'].to_list()[:4] == pytest.approx([0, 10, -10, -100])
    assert result['period_change_pct'][-1] is None
    assert result['total_change_pct'].to_list() == pytest.approx([0, 10, -1, -100, -100])


def test_saved_summary_fraction_is_presented_as_percentage():
    frame = pl.DataFrame({'total_return': [.125, -.05]})
    assert summary_returns(frame)['total_return_pct'].to_list() == pytest.approx([12.5, -5])
    assert 'total_return_pct' not in frame.columns


def test_completed_outcome_is_last_and_legacy_labels_use_net_pnl():
    frame = pl.DataFrame({'outcome': ['target', 'stop', 'close', 'close', 'close', 'win', 'loss'],
                          'quantity': [1.] * 7, 'entry_price': [100.] * 7, 'entry_fees': [0.] * 7,
                          'net_pnl': [10., -10., 10., -10., 0., -1., -1.]})
    result = completed_trade_returns(frame)
    assert result.columns[-1] == 'outcome'
    assert result['outcome'].to_list() == ['win', 'lose', 'close_win', 'close_lose', 'close_win', 'lose', 'lose']
    assert frame.columns[0] == 'outcome'
    assert frame['outcome'][0] == 'target'


def test_outcome_order_without_return_fields_and_no_trades():
    frame = pl.DataFrame(schema={'outcome': pl.String, 'symbol': pl.String})
    assert completed_trade_returns(frame).columns == ['symbol', 'outcome']
