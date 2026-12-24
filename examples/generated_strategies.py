"""Pair with examples/alphas.py in Backtest → Compare strategies."""

from itertools import product

from research import StrategyLibrary

strategies = StrategyLibrary()

# Edit the grid here. The example alpha file defines 10, 20 and 50 bar SMAs.
TOP_COUNTS = (5, 20)
SMA_PAIRS = ((10, 20), (20, 50))  # (fast, slow) in 15-minute bars
EXIT_MODES = ("crossover", "bracket")


def add_strategy(top_n, fast_period, slow_period, exit_mode):
    # Each call gives the decorated functions their own parameters.
    fast = f"sma_15m_{fast_period}"
    slow = f"sma_15m_{slow_period}"
    my_strategy = strategies.create(
        id=f"top{top_n}_sma{fast_period}_{slow_period}_{exit_mode}",
        name=f"Top {top_n} momentum · 15m SMA {fast_period}/{slow_period} · {exit_mode}",
        execution_timeframe="15m",
    )

    @my_strategy.filter(timeframe="1d", alphas=["momentum"])
    def leaders(ctx):
        return ctx.top_n("momentum", top_n)

    @my_strategy.buy(requires=[leaders], alphas=[fast, slow], history=2)
    def buy(ctx):
        return ctx.cross_above(fast, slow)

    if exit_mode == "crossover":
        # Keep checking held tickers even if they leave the daily top N.
        @my_strategy.sell(alphas=[fast, slow], history=2)
        def sell(ctx):
            return ctx.cross_below(fast, slow)

    elif exit_mode == "bracket":
        # Set both prices once at entry. No sell callback is needed.
        my_strategy.position_management(stop_loss=0.02, take_profit=0.03)
    else:
        raise ValueError(f"Unknown exit mode: {exit_mode}")


# 2 daily screens × 2 intraday SMA pairs × 2 exit modes = 8 strategies.
for count, (fast_period, slow_period), mode in product(TOP_COUNTS, SMA_PAIRS, EXIT_MODES):
    add_strategy(count, fast_period, slow_period, mode)
