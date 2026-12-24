"""Editable examples. Copy this file and alphas.py into the private file folders."""

from research import StrategyLibrary

strategies = StrategyLibrary()

# One screen can combine several alpha series and arbitrary Python logic.
trend = strategies.create("signals", "Daily leaders with 15-minute entries", "15m")


@trend.filter(timeframe="1d", alphas=["momentum"])
def leaders(ctx):
    return ctx.top_n("momentum", 20)


@trend.buy(requires=[leaders], alphas=["distance_15m"])
def buy(ctx):
    return ctx.alpha("distance_15m") > 0


@trend.sell(alphas=["distance_15m"])
def sell(ctx):
    # Exits stay active even if the ticker leaves the daily screen.
    return ctx.alpha("distance_15m") < 0


custom = strategies.create("custom", "Risk-ranked daily screen and SMA crossover", "15m")


@custom.filter(timeframe="1d", alphas=["momentum", "volatility", "close_1d", "sma_1d_50"])
def daily_screen(ctx):
    scores = {}
    for ticker, alpha in ctx.universe.items():
        if alpha["close_1d"] > alpha["sma_1d_50"]:
            scores[ticker] = alpha["momentum"] - 0.3 * alpha["volatility"]
    return sorted(scores, key=scores.get, reverse=True)[:30]


@custom.buy(requires=[daily_screen], alphas=["close_15m", "sma_15m_20"], history=2)
def crossover(ctx):
    return ctx.cross_above("close_15m", "sma_15m_20")


@custom.sell(alphas=["close_15m", "sma_15m_20"])
def exit_position(ctx):
    return (ctx.alpha("close_15m") < ctx.alpha("sma_15m_20")
            or ctx.position.holding_sessions >= 5 and ctx.position.unrealized_return < 0)


def single_interval(strategy_id, interval):
    distance = f"distance_{interval}"
    example = strategies.create(strategy_id, f"SMA signals ({interval})", interval)

    @example.buy(alphas=[distance])
    def above(ctx):
        return ctx.alpha(distance) > 0

    @example.sell(alphas=[distance])
    def below(ctx):
        return ctx.alpha(distance) < 0


for key, tf in (("daily", "1d"), ("intraday", "15m"), ("hourly", "1h")):
    single_interval(key, tf)

for tf in ("1m", "2m", "5m", "30m", "90m", "4h"):
    single_interval(f"single_{tf}", tf)


for key, tf in (("portfolio", "15m"), ("portfolio_daily", "1d")):
    strategies.create(key, f"Daily momentum and volatility portfolio ({tf})", tf, mode="portfolio",
                      weights=[dict(factor="momentum"), dict(factor="volatility", direction=-1)])


# A trailing stop can handle the entire exit without a sell callback.
trailing = strategies.create("trailing_15m", "15m crossover with a 5% trailing stop", "15m")
trailing.position_management(trailing_stop=0.05)


@trailing.buy(alphas=["close_15m", "sma_15m_20"], history=2)
def crossover_15m(ctx):
    return ctx.cross_above("close_15m", "sma_15m_20")


# Every buy on a strategy made here requires both trend filters.
@strategies.creator
def create_trend_strategy(strategy):
    @strategy.filter(timeframe="4h", alphas=["close_4h", "sma_4h_10"], required_for="buy")
    def trend_4h(ctx):
        return [s for s, a in ctx.universe.items() if a["close_4h"] > a["sma_4h_10"]]

    @strategy.filter(timeframe="1h", alphas=["close_1h", "sma_1h_10"], required_for="buy")
    def confirm_1h(ctx):
        return [s for s, a in ctx.universe.items() if a["close_1h"] > a["sma_1h_10"]]

    @strategy.buy(alphas=["close_15m", "sma_15m_20"], history=2)
    def enter_15m(ctx):
        return ctx.cross_above("close_15m", "sma_15m_20")


multi = create_trend_strategy("multi_15m_1h_4h", "4h trend and 1h confirmation with 15m entries", "15m")


@multi.sell(alphas=["close_15m", "sma_15m_20"])
def exit_15m(ctx):
    return ctx.alpha("close_15m") < ctx.alpha("sma_15m_20")


multi_trailing = create_trend_strategy("trailing_15m_1h_4h", "4h and 1h filters with a 5% trailing stop", "15m",
                                       trailing_stop=0.05)
