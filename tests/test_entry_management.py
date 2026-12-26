"""Portfolio managers choose which signals to fund before execution sees the next open."""

from unittest.mock import patch

import pytest

from data_pipeline import DataRequest
from research import Research, ResearchError
from research.backtesting import ExecutionSettings
from test_file_definitions import catalog
from test_file_runtime import ALPHAS, sample
from test_mtf_portfolio import MONDAY, STEP, bars
from test_mtf_research import _at


PRICES = """
alphas = AlphaLibrary()
alphas.add("p", "close", "15m")
"""


def _market(tmp_path, prices, *, volume=None):
    app = Research(tmp_path / "data", tmp_path / "runs")
    stamps = [MONDAY + i * STEP for i in range(len(next(iter(prices.values()))))]
    end = stamps[-1] + STEP
    for symbol, values in prices.items():
        frame = bars(stamps, symbol, prices=values, volume=(volume or {}).get(symbol))
        app.pipeline.ingest_frame(DataRequest(symbol, MONDAY, end, timeframe="15m"), frame)
    return app, dict(tickers=list(prices), start=stamps[1], end=end, settings=ExecutionSettings(initial_cash=300))


@pytest.mark.parametrize("engine", ["auto", "python"])
def test_fifty_signals_compete_for_three_slots_without_changing_default_priority(tmp_path, engine):
    app, options = _market(tmp_path, {f"T{i:02}": [10 + i, 10] for i in reversed(range(50))})
    library = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategies = StrategyLibrary()
        ranked = strategies.create("ranked", timeframe="15m")
        plain = strategies.create("plain", timeframe="15m")
        for s in (ranked, plain):
            s.buy_when(Alpha("p") > 0)

        @ranked.portfolio_management(alphas=["p"])
        def manage(ctx):
            assert len(ctx.candidates) == 50 and ctx.available_slots == 3
            return ctx.prioritize(sorted(ctx.candidates, key=lambda c: -c.alpha("p")))
    """)
    run = app.backtest(**options, strategies=[library.resolve("ranked"), library.resolve("plain")],
                       allocation_mode="holding_slots", initial_available_holdings=3, workers=1,
                       execution_engine=engine)
    managed_account, plain_account = run.manifest["strategy_runs"]
    assert managed_account["execution_engine_used"] == "python"
    if engine == "auto":
        from research.backtesting import native_build
        if native_build.load_library() is not None:
            assert plain_account["execution_engine_used"] == "native"
    ranked, plain = app.load_run(run.run_id).results
    assert ranked.orders["symbol"].to_list() == ["T49", "T48", "T47"]
    assert ranked.metadata["entry_summary"] == dict(
        candidates=50, selected=50, attempted=3, filled=3, rejected=0, skipped=47,
        skip_reasons={"no_available_holdings": 47})
    decisions = ranked.entry_decisions
    assert decisions["symbol"].to_list() == [f"T{i:02}" for i in reversed(range(50))]
    assert decisions["rank"].to_list() == list(range(1, 51))
    assert decisions["status"].to_list() == ["filled"] * 3 + ["skipped"] * 47
    assert ranked.metrics["rejected_order_count"] == 0
    assert plain.trades["symbol"].to_list() == ["T00", "T01", "T02"]
    assert plain.metrics["rejected_order_count"] == 47
    assert plain.metadata["simultaneous_entry_priority"] == "ticker_ascending"
    assert ranked.metadata["simultaneous_entry_priority"] != "ticker_ascending"


@pytest.mark.parametrize("workers", [1, 2])
def test_structured_rules_share_signals_but_keep_daily_priorities_private(sample, tmp_path, workers):
    library = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategies = StrategyLibrary()
        for name in ("higher", "lower"):
            s = strategies.create(name, timeframe="15m")
            s.buy_when(Alpha("p") > 0)

            @s.portfolio_management(alphas=["daily"])
            def manage(ctx, higher=name == "higher"):
                # Friday closes at 110 and 108. Monday closes at 90 and 111.
                assert {c.ticker: c.alpha("daily") for c in ctx.candidates} == {"A": 110, "B": 108}
                return ctx.prioritize(sorted(ctx.candidates, key=lambda c: c.alpha("daily"), reverse=higher))
    """)
    strategies = [library.resolve(key) for key in ("higher", "lower")]
    opts = dict(tickers=["B", "A"], start=_at(11), end=_at(11, 14), provider="massive",
                strategies=strategies, allocation_mode="holding_slots", initial_available_holdings=1)
    with patch.object(sample, "_snapshot", side_effect=AssertionError("unexpected data access")):
        with pytest.raises(ResearchError, match="entry policies"):
            sample.backtest(**opts, execution_engine="native")
    run = sample.backtest(**opts, workers=workers)
    assert [r.trades["symbol"].to_list() for r in run.results] == [["A"], ["B"]]
    assert run.manifest["batch_execution"]["signal_hits"] == 1
    for account in run.manifest["strategy_runs"]:
        assert account["execution_engine_used"] == "python"
        assert account["engine_fallback"]


def test_reused_file_strategy_starts_each_account_with_fresh_policy_state(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10, 10], "B": [10, 10, 10]})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        calls = 0

        @strategy.portfolio_management()
        def first_only(ctx):
            global calls
            calls += 1
            return ctx.prioritize(ctx.candidates[:1] if calls == 1 else [])
    """).resolve("test")
    for _ in range(2):
        result, = app.backtest(**options, strategies=[strategy]).results
        assert result.orders["symbol"].to_list() == ["A"]


@pytest.mark.parametrize("count,expected", [
    (0, []),
    (1, [("C", "no_reported_volume")]),
    (3, [("C", "no_reported_volume"), ("B", "")]),
])
def test_rejection_uses_only_explicit_backups_and_does_not_consume_max_fills(tmp_path, count, expected):
    app, options = _market(tmp_path, {"A": [10, 10], "B": [20, 10], "C": [30, 10]},
                           volume={"C": [100, 0]})
    strategy = catalog(tmp_path, PRICES, f"""
        strategy = Strategy("test", timeframe="15m")
        @strategy.buy()
        def buy(ctx):
            return True

        @strategy.portfolio_management(alphas=["p"])
        def manage(ctx):
            assert ctx.timestamp.minute == 45
            assert all(c.direction == "long" for c in ctx.candidates)
            ranked = sorted(ctx.candidates, key=lambda c: -c.alpha("p"))
            return ctx.prioritize(ranked[:{count}], max_fills=1)
    """).resolve("test")
    result, = app.backtest(**options, strategies=[strategy], allocation_mode="holding_slots",
                           initial_available_holdings=3).results
    assert result.orders.select("symbol", "reason").rows() == expected
    assert result.open_positions["symbol"].to_list() == (["B"] if count == 3 else [])
    assert result.metrics["rejected_order_count"] == int(count > 0)


def test_before_open_snapshot_then_completed_sale_funds_the_next_candidate(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 20, 20], "B": [30, 10, 5]})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        strategy.sell_when(Alpha("p") > 0)

        @strategy.portfolio_management(alphas=["p"])
        def manage(ctx):
            if ctx.timestamp.minute == 45:
                assert ctx.cash == ctx.equity == 300 and not ctx.positions
            else:
                assert ctx.cash == ctx.available_slots == 0 and ctx.equity == 300
                assert ctx.positions["B"].quantity == 30
                assert [c.ticker for c in ctx.candidates] == ["A"]
            return ctx.prioritize(sorted(ctx.candidates, key=lambda c: -c.alpha("p")))
    """).resolve("test")
    result, = app.backtest(**options, strategies=[strategy], allocation_mode="holding_slots",
                           initial_available_holdings=1).results
    assert result.orders.select("symbol", "side", "entry_budget").rows() == [
        ("B", "buy", 300), ("B", "sell", 300), ("A", "buy", 150)]


@pytest.mark.parametrize("allocation,budget", [("per_entry", 100), ("fixed_tenth", 180)])
def test_custom_priority_preserves_sizing_and_skips_unfunded_fixed_entries(tmp_path, allocation, budget):
    app, options = _market(tmp_path, {s: [10, 10] for s in "ABC"})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        @strategy.portfolio_management()
        def manage(ctx):
            assert ctx.available_slots is None
            return ctx.prioritize(ctx.candidates[1:])
    """).resolve("test")
    result, = app.backtest(**options, strategies=[strategy], allocation_mode=allocation,
                           entry_percentage=60).results
    assert result.orders["symbol"].to_list() == (["B", "C"] if allocation == "per_entry" else ["B"])
    assert result.orders["entry_budget"].to_list() == [budget] * result.orders.height
    assert result.metrics["rejected_order_count"] == 0


def test_missing_policy_alpha_omits_candidate_but_leaves_short_exit_active(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10, 10], "B": [20, 10, 10]})
    strategy = catalog(tmp_path, PRICES + """
@alphas.custom("rank_input", timeframe="15m", lookback=1)
def score(bars):
    return 1.0 if bars["close"][-1] > 10 else None
""", """
        from research import Alpha
        strategy = Strategy("short", timeframe="15m", enable_shorts=True)
        strategy.short_when(Alpha("p") > 0)
        strategy.cover_when(Alpha("p") > 0)
        @strategy.portfolio_management(alphas=["rank_input"])
        def manage(ctx):
            # At the second decision, there is no candidate with a finite score.
            assert [(c.ticker, c.direction) for c in ctx.candidates] == [("B", "short")]
            return ctx.prioritize(ctx.candidates)
    """).resolve("short")
    result, = app.backtest(**options, strategies=[strategy]).results
    assert result.orders.select("symbol", "side").rows() == [("B", "sell"), ("B", "buy")]


@pytest.mark.parametrize("expression,message", [
    ("ctx.candidates", "EntryPlan"),
    ("ctx.prioritize(set(ctx.candidates))", "ordered sequence"),
    ("ctx.prioritize(ctx.candidates * 2)", "duplicates"),
    ("ctx.prioritize([replace(ctx.candidates[0])])", "current decision"),
    ("ctx.prioritize(ctx.candidates, max_fills=0)", "max_fills"),
    ("ctx.prioritize(ctx.candidates, max_fills=2**63)", "max_fills"),
    ("ctx.prioritize([], scores={'A': float('nan')})", "finite numbers"),
    ("ctx.prioritize([], scores={'A': True})", "finite numbers"),
    ("ctx.prioritize([], scores={'ZZ': 2})", "ineligible tickers"),
    ("ctx.prioritize([], reasons={'ZZ': 'ignored'})", "ineligible tickers"),
    ("ctx.prioritize([], reasons={'A': ' '})", "nonempty strings"),
    ("ctx.prioritize([], reasons={'A': 'x' * 1025})", "1024 characters"),
    ("ctx.prioritize([], reasons=['text'])", "keyed by ticker"),
    ("ctx.candidates[0].alpha('p')", "Undeclared alpha"),
    ("setattr(ctx, 'cash', 0)", "cannot assign"),
    ("setattr(ctx.candidates[0], 'ticker', 'ZZ')", "cannot assign"),
])
def test_invalid_plan_fails_with_policy_and_decision_time(tmp_path, expression, message):
    app, options = _market(tmp_path, {"A": [10, 10]})
    strategy = catalog(tmp_path, PRICES, f"""
        from dataclasses import replace
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        @strategy.portfolio_management()
        def custom_priority(ctx):
            return {expression}
    """).resolve("test")
    with pytest.raises(ValueError, match=f"custom_priority.*13:45:00.*{message}"):
        app.backtest(**options, strategies=[strategy])
    assert not app.list_runs()


@pytest.mark.parametrize("parameters", [
    ["limit"], {2: "two"}, {"": 3}, {"limit": float("inf")}, {"bad": [1]}, {"nested": {"a": 1}},
])
def test_policy_settings_must_be_named_finite_json_scalars(parameters):
    from research import Strategy

    with pytest.raises(ValueError):
        Strategy("test", timeframe="15m").portfolio_management(parameters=parameters)


def test_saved_policy_settings_invalidate_checkpoints_without_changing_signals(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10], "B": [20, 10]})

    def strategies(limit):
        pair = catalog(tmp_path, PRICES, f"""
            from research import Alpha
            strategies = StrategyLibrary()
            ranked = strategies.create("ranked", timeframe="15m")
            plain = strategies.create("plain", timeframe="15m")
            for s in (plain, ranked):
                s.buy_when(Alpha("p") > 0)
            settings = {{"limit": {limit}}}
            @ranked.portfolio_management(id="cheapest", parameters=settings)
            def policy(ctx):
                try:
                    ctx.parameters["limit"] = 0
                except TypeError:
                    pass
                else:
                    raise AssertionError("policy parameters are mutable")
                # Scores are explanatory only. The first ticker must stay first.
                return ctx.prioritize(ctx.candidates, max_fills=ctx.parameters["limit"], scores={{"A": 1, "B": 2}})
            settings["limit"] = 999
        """)
        return [pair.resolve(key) for key in ("ranked", "plain")]

    def interrupt(event):
        if event.stage == "saving":
            raise RuntimeError("interrupt publication")

    options.update(workers=1, allocation_mode="holding_slots", initial_available_holdings=2)
    with pytest.raises(RuntimeError, match="interrupt publication"):
        app.backtest(**options, strategies=strategies(1), progress=interrupt)
    changed = app.backtest(**options, strategies=strategies(2))
    assert not changed.manifest["batch_execution"].get("resumed")
    assert changed.results[0].orders["symbol"].to_list() == ["A", "B"]
    old = app.backtest(**options, strategies=strategies(1))
    assert old.manifest["batch_execution"]["resumed"] == 2
    assert old.results[0].orders["symbol"].to_list() == ["A"]
    assert old.results[1].orders.equals(changed.results[1].orders)
    spec = old.manifest["strategy_runs"][0]["graph"]["config"]["entry_policy"]
    assert spec == {"id": "cheapest", "alphas": [], "parameters": {"limit": 1}}
