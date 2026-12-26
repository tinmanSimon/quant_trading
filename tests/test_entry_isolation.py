"""Directly compiled entry callbacks start each account with their original state."""

from threading import Lock

import pytest

from research import Alpha, AlphaLibrary, ResearchError, Strategy
from test_entry_management import _market


_calls = 0


def _next_call():
    global _calls
    _calls += 1
    return _calls


def _first_only(ctx, seen=[], *, history={}):
    seen.append(ctx.timestamp)
    history[ctx.timestamp] = _next_call()
    first = len(seen) == len(history) == history[ctx.timestamp] == 1
    return ctx.prioritize(ctx.candidates[:1] if first else [])


def _compile(policy):
    library = AlphaLibrary()
    library.add("price", "close", "15m")
    strategy = Strategy("direct", timeframe="15m")
    strategy.buy_when(Alpha("price") > 0)
    strategy.portfolio_management()(policy)
    return strategy.compile(library.definitions, library.registry)


@pytest.mark.parametrize("workers", [1, 2])
def test_module_callback_globals_helpers_and_defaults_are_private(tmp_path, workers):
    app, options = _market(tmp_path, {"A": [10] * 3, "B": [10] * 3})
    worker = _compile(_first_only)
    # More accounts than processes also exercises reuse of a child process.
    run = app.backtest(**options, strategies=[worker] * 3, workers=workers)
    assert [r.orders["symbol"].to_list() for r in run.results] == [["A"]] * 3
    assert run.manifest["batch_execution"]["signal_hits"] == 2
    assert worker.entry_policy is _first_only
    assert _calls == 0
    assert _first_only.__defaults__ == ([],)
    assert _first_only.__kwdefaults__ == {"history": {}}


def test_live_rules_and_policy_share_a_closure_only_inside_one_run(tmp_path):
    app, options = _market(tmp_path, {"A": [10] * 3, "B": [10] * 3})
    strategy = Strategy("direct", timeframe="15m")
    seen = []
    signals = 0

    @strategy.buy()
    def buy(ctx):
        nonlocal signals
        signals += 1
        seen.append(ctx.ticker)
        return True

    @strategy.portfolio_management()
    def choose(ctx):
        first = signals == 2 and seen == ["A", "B"]
        return ctx.prioritize(ctx.candidates[:1] if first else [])

    worker = strategy.compile({}, AlphaLibrary().registry)
    for _ in range(2):
        result, = app.backtest(**options, strategies=[worker]).results
        assert result.orders["symbol"].to_list() == ["A"]
    batch = app.backtest(**options, strategies=[worker] * 2, workers=2)
    assert [r.orders["symbol"].to_list() for r in batch.results] == [["A"], ["A"]]
    assert not seen and signals == 0


def test_resume_identifies_initial_policy_state_and_ignores_run_mutations(tmp_path, monkeypatch):
    app, options = _market(tmp_path, {"A": [10] * 2})
    worker = _compile(_first_only)
    options.update(strategies=[worker, worker], workers=1)

    def interrupt(event):
        if event.stage == "saving":
            raise RuntimeError("interrupt publication")

    with pytest.raises(RuntimeError, match="interrupt publication"):
        app.backtest(**options, progress=interrupt)
    with monkeypatch.context() as patch:
        patch.setitem(_next_call.__globals__, "_calls", 1)
        changed = app.backtest(**options)
        assert not changed.manifest["batch_execution"].get("resumed")
        assert all(r.orders.is_empty() for r in changed.results)
    original = app.backtest(**options)
    assert original.manifest["batch_execution"]["resumed"] == 2
    assert [r.orders["symbol"].to_list() for r in original.results] == [["A"], ["A"]]


def test_uncopyable_policy_fails_before_market_access(tmp_path, monkeypatch):
    app, options = _market(tmp_path, {"A": [10] * 2})
    lock = Lock()

    def choose(ctx):
        with lock:
            return ctx.prioritize(ctx.candidates)

    monkeypatch.setattr(app, "_snapshot", lambda *args, **kwargs: pytest.fail("unexpected market access"))
    with pytest.raises(ResearchError, match="Cannot isolate entry policy 'choose'"):
        app.backtest(**options, strategies=[_compile(choose)])
