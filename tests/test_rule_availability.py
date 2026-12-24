"""Causal re-entry and independent exit histories after missing market bars."""

from dataclasses import replace

import numpy as np
import pytest

from research import AlphaLibrary, Strategy, UnifiedStrategy
from research.strategies.rules import FactorStore, prepare_portfolio, prepare_signals
from test_mtf_portfolio import MONDAY, STEP
from test_unified_rules import _snapshot, factor, rule


def feed(prices, *, gaps=(), confirmed=(), tf="15m", closes=None):
    if closes is None:
        closes = [(MONDAY + i * STEP).isoformat() for i in range(1, len(prices["A"]) + 1)]
    data = _snapshot(tf, closes, prices)
    starts = {s: bars[0].open for s, bars in data.bars.items()}
    available = {s: np.ones(len(values), bool) for s, values in prices.items()}
    available["A"][list(gaps)] = False
    observed = {s: a.copy() for s, a in available.items()}
    observed["A"][list(confirmed)] = False
    return replace(data, availability=available, observed=observed, effective_starts=starts)


def test_stateful_factors_restart_on_real_data_and_custom_windows_do_not_bridge_a_gap():
    data = feed({"A": [1, 2, 3, 3, 3, 10, 9, 8]}, gaps=[3, 4])
    lib = AlphaLibrary()
    lib.add("strength", "wilder_rsi", "15m", 2)

    @lib.custom("running", "15m", 2, vectorized=True)
    def running(frame):
        return frame["close"].cum_sum()

    strategy = Strategy("test", "Independent history", "15m")
    strategy.buy(alphas=["running", "strength"])(lambda ctx: True)
    store = FactorStore(strategy.compile(lib.definitions, lib.registry), {"15m": data})
    np.testing.assert_allclose(store.factor("A", "running").values,
                               [np.nan, 3, 6, np.nan, np.nan, np.nan, 19, 27])
    np.testing.assert_allclose(store.factor("A", "strength").values,
                               [np.nan, np.nan, 100, np.nan, np.nan, np.nan, np.nan, 0])


def test_file_exit_uses_its_own_sma_history_during_entry_warmup():
    data = feed({"A": [1, 2, 3, 4, 4, 4, 5, 6, 7, 8]}, gaps=[4, 5])
    lib = AlphaLibrary()
    lib.add("slow", "sma", "15m", 4)
    lib.add("fast", "sma", "15m", 2)
    strategy = Strategy("test", "Independent exits", "15m")
    strategy.buy(alphas=["slow"])(lambda ctx: True)

    @strategy.sell(alphas=["fast"], history=2)
    def leave(ctx):
        return ctx.history("fast", 2) == (5.5, 6.5)

    runtime = prepare_signals(strategy.compile(lib.definitions, lib.registry), {"15m": data})
    position = dict(entry_timestamp=MONDAY, entry_price_exact="1", direction="long", quantity=1)
    for i, bar in enumerate(data.bars["A"]):
        flat = runtime.decide(bar.close, bar.close, {}, {}, 100, 100)
        held = runtime.decide(bar.close, bar.close, {"A": position}, {"A": 1}, 99, 100)
        assert ("A" in flat) == (i in (3, 9))
        assert held["A"].exit_reason == ("signal" if i == 8 else None)


def test_confirmed_placeholder_counts_only_as_history_after_next_observation():
    strategy = UnifiedStrategy(factors=[factor("p", "close")], rules=[
        rule(op="cross_above", factor="p", value=9), rule("exit", "exit"),
    ])
    prices = {"A": [8, 8, 8, 10]}
    bridged = prepare_signals(strategy, {"15m": feed(prices, confirmed=[2])})["A"]
    missing = prepare_signals(strategy, {"15m": feed(prices, gaps=[2])})["A"]
    assert bridged.exit_long.tolist() == [True, True, False, True]
    assert bridged.long_entry.tolist() == [False, False, False, True]
    assert not missing.long_entry.any()
    assert bridged.explain(2) == missing.explain(2)


@pytest.mark.parametrize("callbacks", [True, False])
def test_missing_daily_screen_is_unknown_and_cannot_displace_a_ready_ticker(callbacks):
    daily = feed({"A": [20] * 4, "B": [10] * 4}, gaps=[1], tf="1d",
                 closes=[f"2024-06-0{d}T20:00" for d in range(3, 7)])
    execution = feed({"A": [20] * 8, "B": [10] * 8},
                     closes=[f"2024-06-0{d}T{time}" for d in range(4, 8) for time in ("13:45", "20:00")])
    feeds = {"15m": execution, "1d": daily}
    if callbacks:
        lib = AlphaLibrary()
        lib.add("p", "close", "1d")
        strategy = Strategy("test", "Daily ranking", "15m", exit_on_screen_failure="rank")

        @strategy.filter(timeframe="1d", alphas=["p"])
        def rank(ctx):
            return ctx.top_n("p", 1)

        strategy.buy(requires=[rank])(lambda ctx: True)
        signals = prepare_signals(strategy.compile(lib.definitions, lib.registry), feeds)
    else:
        strategy = UnifiedStrategy(factors=[factor("p", "close", "1d")], rules=[
            rule("rank", "filter", "1d", "top_n", weights=[dict(factor="p")], value=1),
            rule(depends_on=["rank"]),
        ], exit_on_screen_failure="rank")
        signals = prepare_signals(strategy, feeds)
    entry = execution.bars["A"][0].open
    held = {"A": dict(entry_timestamp=entry, entry_price_exact="20", direction="long", quantity=1)}
    for i, bar in enumerate(execution.bars["A"]):
        # The missing June 4 close affects June 5 only, including its final bar.
        if callbacks:
            chosen = set(signals.decide(bar.close, bar.close, {}, {}, 100, 100))
            assert signals.decide(bar.close, bar.close, held, {"A": 20}, 80, 100)["A"].exit_reason is None
        else:
            chosen = {s for s, signal in signals.items() if signal.long_entry[i]}
            assert not signals["A"].screen_exit[i]
        assert chosen == ({"B"} if i in (2, 3) else {"A"})


@pytest.mark.parametrize("callbacks", [True, False])
def test_portfolio_freezes_held_ticker_and_excludes_it_from_ranks_until_ready(callbacks):
    data = feed({"A": [20] * 6, "B": [10] * 6}, gaps=[2, 3])
    weights = [dict(factor="mean")]
    if callbacks:
        lib = AlphaLibrary()
        lib.add("p", "close", "15m")
        lib.add("mean", "sma", "15m", 2)
        strategy = Strategy("test", "Ranking", "15m", mode="portfolio")

        @strategy.filter(alphas=["p"])
        def rank(ctx):
            return ctx.top_n("p", 1)

        strategy.allocation(weights=weights, selection=rank)
        strategy = strategy.compile(lib.definitions, lib.registry)
    else:
        strategy = UnifiedStrategy(mode="portfolio", weights=weights, selection="rank",
                                   factors=[factor("p", "close"), factor("mean", "sma", n=2)],
                                   rules=[rule("rank", "filter", op="top_n", weights=[dict(factor="p")], value=1)])
    features = prepare_portfolio(strategy, {"15m": data})
    for i in range(1, 6):
        a, b = features("A", i), features("B", i)
        if i in (2, 3, 4):
            assert a["__selected"] is None and a["mean"] is None
            assert b["__selected"] is True
        else:
            assert a["__selected"] is True and b["__selected"] is False
