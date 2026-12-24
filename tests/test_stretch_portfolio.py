"""Portfolio rebalancing across ticker-specific breaks in market history."""

import polars as pl

from data_pipeline import DataRequest
from research import Research, UnifiedStrategy
from test_mtf_portfolio import MONDAY, STEP, bars


def test_missing_open_then_frozen_target_recovery_and_stale_final_position(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    times = [MONDAY + i * STEP for i in range(10)]
    end = times[-1] + STEP
    for symbol, prices, missing in [
        ("A", [30, 30, 10, 10, 10, 12, 12, 12, 12, 12], [3, 4]),
        ("B", [25] * 10, [8, 9]),
    ]:
        source = bars(times, symbol, prices=prices).filter(~pl.int_range(pl.len()).is_in(missing))
        app.pipeline.ingest_frame(DataRequest(symbol, MONDAY, end, timeframe="15m"), source)
    strategy = UnifiedStrategy(
        execution_timeframe="15m", mode="portfolio",
        factors=[dict(id="mean", name="sma", lookback=2)], weights=[dict(factor="mean")],
        portfolio=dict(portfolio=dict(name="equal_weight", config={"top_n": 1}),
                       max_turnover=2, max_position_weight=1, cash_reserve=0),
    )
    saved = app.backtest(["A", "B"], strategies=[strategy], start=times[2], end=end,
                         trade_valid_stretches=True)
    restored = app.load_run(saved.run_id)
    result, = restored.results

    # A loses its lead just before the gap. Its sale must be rejected at
    # the missing open, then frozen until two real closes rebuild the SMA.
    rejected = result.orders.filter((pl.col("bar_timestamp") == times[3]) & (pl.col("symbol") == "A"))
    assert rejected.select("side", "quantity", "reason").rows() == [("sell", 0, "no_reported_volume")]
    assert result.trades.select("symbol", "side", "timestamp").rows() == [
        ("A", "buy", times[2]), ("A", "sell", times[7]), ("B", "buy", times[7]),
    ]
    frozen = result.targets.filter((pl.col("symbol") == "A") & pl.col("frozen"))
    decisions = frozen.join(result.rebalances, on="rebalance_id")["decision_bar_timestamp"]
    assert sorted(decisions) == times[3:6]
    assert result.equity.schema["stale_position_count"] == pl.Int64
    assert result.equity["stale_position_count"].to_list() == [0, 0, 1, 1, 0, 0, 0, 1, 1]
    assert result.equity["equity"].to_list() == [10_000] * 4 + [12_000] * 5
    assert restored.manifest["stale_positions"] == {
        "B": dict(last_close_time=times[8].isoformat(), age_bars=2, market_value=12_000, price=25),
    }
