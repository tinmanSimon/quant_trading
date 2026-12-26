"""Time a single Python account when nearly every signal hits the holding limit."""

from datetime import UTC, datetime, timedelta
import json
from statistics import median
from time import perf_counter
from types import SimpleNamespace

import numpy as np
import polars as pl

from research.backtesting.portfolio import run_portfolio_backtest
from research.instruments import ExpectedBar
from research.signal_cache import BatchSignals
from research.strategies import UnifiedStrategy


def workload():
    monday = datetime(2024, 6, 10, 13, 30, tzinfo=UTC)
    step = timedelta(minutes=15)
    days = [monday + timedelta(days=i) for i in range(19) if i % 7 < 5]
    stamps = [day + i * step for day in days for i in range(26)]
    clock = tuple(ExpectedBar(t, t, t + step) for t in stamps)
    n = len(stamps)
    prices = [100] * n
    frames, signals = {}, BatchSignals()
    for i in range(128):
        symbol = f"T{i:03}"
        frames[symbol] = pl.DataFrame(dict(timestamp=stamps, symbol=[symbol] * n,
                                           open=prices, high=prices, low=prices, close=prices, volume=prices))
        signals[symbol] = SimpleNamespace(
            long_entry=np.ones(n, bool), short_entry=np.zeros(n, bool),
            exit_long=np.zeros(n, bool), exit_short=np.zeros(n, bool),
            explain=lambda index: json.dumps({"bar": index}),
        )
    strategy = UnifiedStrategy(factors=[], rules=[
        dict(name="buy", timeframe="15m", role="entry", condition=dict(op="always"))])
    return frames, strategy, dict(signals=signals, bar_times=dict.fromkeys(frames, clock),
                                 start=stamps[1], end=stamps[-1] + step, allocation_mode="holding_slots",
                                 initial_available_holdings=1, execution_engine="python")


def main():
    frames, strategy, options = workload()
    for mode, repeats in (("research", 48), ("standard", 24)):
        times = []
        for i in range(repeats + 2):
            start = perf_counter()
            result = run_portfolio_backtest(frames, strategy, report_mode=mode, **options)
            elapsed = (perf_counter() - start) * 1000
            orders, rejected = result.metrics["order_count"], result.metrics["rejected_order_count"]
            if (orders, rejected) != (47_626, 47_625):
                raise AssertionError(f"{mode} workload changed: {orders} orders, {rejected} rejections")
            if i >= 2:
                times.append(elapsed)
        print(f"{mode}: {median(times):.3f} ms median over {repeats} runs, {orders} orders, {rejected} rejected")


if __name__ == "__main__":
    main()
