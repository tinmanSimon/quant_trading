"""Pair with examples/alphas.py for a grid of 12 independent accounts."""

from itertools import product

from research import Alpha, StrategyLibrary


strategies = StrategyLibrary()
close = Alpha("close_15m")

for daily, intraday, days in product((20, 50), (10, 20, 50), (3, 5)):
    average = Alpha(f"sma_15m_{intraday}")
    strategy = strategies.create(
        f"sma_1d{daily}_15m{intraday}_hold{days}",
        timeframe="15m",
        max_holding_days=days,
    )
    # Membership freezes at the prior daily close. Filters gate entries.
    strategy.filter(Alpha("momentum") > 0, id="positive_momentum")
    strategy.filter(Alpha("close_1d") > Alpha(f"sma_1d_{daily}"), id="uptrend")
    strategy.buy_when(close.cross_above(average), id="enter")
    strategy.sell_when(close < average, id="exit_position")
