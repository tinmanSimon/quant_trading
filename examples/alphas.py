"""Pair with examples/strategies.py. Only referenced IDs are evaluated."""

from research import AlphaLibrary
from research.timeframes import BACKTEST_TIMEFRAMES

alphas = AlphaLibrary()
alphas.add("momentum", "momentum", "1d", 20, description="Twenty-session return")
alphas.add("volatility", "volatility", "1d", 20)
for tf in BACKTEST_TIMEFRAMES:
    alphas.add(f"close_{tf}", "close", tf)
    alphas.add(f"distance_{tf}", "sma_distance", tf, 20)
    for period in (10, 20, 50):
        alphas.add(f"sma_{tf}_{period}", "sma", tf, period)


@alphas.custom("mean_range", "1d", 10, description="Average high-low range relative to close")
def mean_range(bars):
    return ((bars["high"] - bars["low"]) / bars["close"]).mean()
