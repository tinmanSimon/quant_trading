"""Reusing completed observations must not cache decisions, accounts or eligibility."""

from datetime import timedelta
import json

import numpy as np
import pytest

from research import AlphaLibrary, Strategy
from research.strategies.rules import prepare_signals
from test_unified_rules import _snapshot


def test_repeated_hourly_values_still_check_cash_gaps_and_observation_time():
    hourly = _snapshot("1h", ["2024-06-07T14:30", "2024-06-07T15:30", "2024-06-07T16:30"],
                       {"A": [101, 102, 103]})
    execution = _snapshot("15m", [f"2024-06-07T{t}" for t in ("15:30", "15:45", "16:00", "16:15", "16:30")],
                          {"A": [5] * 5})
    closes = [bar.close for bar in execution.bars["A"]]
    execution.effective_starts["A"] = closes[0]
    execution.availability["A"] = np.ones(5, dtype=bool)
    execution.entry_readiness["A"] = np.array([True, True, False, True, True])
    alphas = AlphaLibrary()
    alphas.add("price", "close", "1h")
    strategy = Strategy("test", "Repeated observations", "15m")
    calls = []

    @strategy.buy(alphas=["price"], history=2)
    def enter(ctx):
        calls.append((ctx.cash, ctx.history("price", 2)))
        assert ctx.alpha("price", 1) == ctx.history("price", 2)[0]
        with pytest.raises(TypeError):
            ctx._histories["price"] = (0, 0)
        return ctx.cash > 0

    signals = prepare_signals(strategy.compile(alphas.definitions, alphas.registry),
                              {"15m": execution, "1h": hourly})
    decisions = [signals.decide(t, t, {}, {}, cash, 100) for t, cash in zip(closes, [1, 0, 2, 3, 4])]
    assert [bool(d) for d in decisions] == [True, False, False, True, True]
    assert calls == [(1, (101, 102)), (0, (101, 102)), (3, (101, 102)), (4, (102, 103))]
    for i, j in [(4, 2), (0, 1), (3, 1), (4, 2)]:
        detail = json.loads(decisions[i]["A"].explain())["enter"]
        assert detail["closed_at"] == closes[i].isoformat()
        assert detail["factors"]["price"]["closed_at"] == hourly.bars["A"][j].close.isoformat()
        assert detail["factors"]["price"]["history"] == [100+j, 101+j]
    # The next session cannot carry yesterday's last intraday reading.
    signals.readiness.clear()
    tomorrow = closes[-1] + timedelta(days=1)
    assert not signals.decide(tomorrow, tomorrow, {}, {}, 1, 100)


def test_native_history_after_gap_and_non_finite_values_matches_uncached_reads():
    stamps = [f"2024-06-07T{t}" for t in ("14:00", "14:15", "14:30", "14:45", "15:00", "15:15")]
    feed = _snapshot("15m", stamps, {"A": [1.0, 2.0, float("nan"), 4.0, -0.0, 6.0]})
    alphas = AlphaLibrary()
    alphas.add("price", "close", "15m")
    strategy = Strategy("test", "Finite histories", "15m")
    strategy.buy(alphas=["price"], history=2)(lambda ctx: True)
    worker = strategy.compile(alphas.definitions, alphas.registry)
    fast, reference = (prepare_signals(worker, {"15m": feed}) for _ in range(2))
    reference.cacheable.clear()
    rule = fast.actions[0]
    for i in [1, 2, 3, 4, 5, 0, 4, 1]:
        t = int(feed.bars["A"][i].close.timestamp())
        for audit in [False, True]:
            actual = fast._read("A", rule, t, audit=audit)
            assert (actual is None) == (i in (0, 2, 3))
            assert repr(actual) == repr(reference._read("A", rule, t, audit=audit))
