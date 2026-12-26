"""Pair with examples/alphas.py to prioritize simultaneous 15-minute entries."""

from research import Alpha, StrategyLibrary


strategies = StrategyLibrary()
strategy = strategies.create("momentum_priority", "SMA crossover with momentum priority", "15m")
close, average = Alpha("close_15m"), Alpha("sma_15m_20")
strategy.buy_when(close.cross_above(average), id="crossover")
strategy.sell_when(close < average, id="below_average")


@strategy.portfolio_management(alphas=["momentum"], parameters={"max_fills": 3})
def rank_momentum(ctx):
    scores = {c.ticker: c.alpha("momentum") for c in ctx.candidates}
    reasons = {ticker: "20-session return is zero or negative" for ticker, score in scores.items() if score <= 0}
    eligible = [c for c in ctx.candidates if scores[c.ticker] > 0]
    ranked = sorted(eligible, key=lambda c: (-scores[c.ticker], c.ticker))
    # Keep backups in rank order so a rejected order leaves room for the next candidate.
    return ctx.prioritize(ranked, max_fills=ctx.parameters["max_fills"], scores=scores, reasons=reasons)


# With structured rules and holding slots, this version can run in C++.
# Its daily filter excludes nonpositive momentum before the candidate audit.
ranked = strategies.create("ranked_momentum", "SMA crossover with built-in momentum ranking", "15m")
ranked.filter(Alpha("momentum") > 0, id="positive_momentum")
ranked.buy_when(close.cross_above(average), id="crossover")
ranked.sell_when(close < average, id="below_average")
ranked.prioritize_entries("momentum", max_fills=3)
