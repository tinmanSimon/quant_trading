"""Pair with examples/alphas.py to screen daily or every 15 minutes."""

from research import Alpha, ScreenLibrary


screens = ScreenLibrary()
uptrend = (Alpha("close_1d") > Alpha("sma_1d_20")) & (Alpha("momentum") > 0)

daily = screens.create("daily_uptrend", "Daily uptrend", timeframe="1d")
daily.filter(uptrend, id="uptrend")
daily.show("close_1d", "sma_1d_20", "momentum")

intraday = screens.create("intraday_cross", "15-minute crossover in a daily uptrend", timeframe="15m")
trend = intraday.filter(uptrend, id="uptrend", timeframe="1d")
intraday.filter(Alpha("close_15m").cross_above(Alpha("sma_15m_10")), id="cross", requires=[trend])
intraday.show("close_15m", "sma_15m_10", "close_1d", "sma_1d_20", "momentum")
