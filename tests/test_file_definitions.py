"""Offline checks for authoring, resolving and recording a two-file strategy."""

import json
from textwrap import dedent
from types import SimpleNamespace

import polars as pl
import pytest

from research import AlphaLibrary, StrategyLibrary, load_files
from research.strategies import strategy_spec


def catalog(root, alpha_code, strategy_code):
    folder = root / "examples"
    folder.mkdir(exist_ok=True)
    (folder / "alphas.py").write_text("from research import AlphaLibrary\n" + dedent(alpha_code))
    (folder / "strategies.py").write_text("from research import Strategy, StrategyLibrary\n" + dedent(strategy_code))
    return load_files("examples/alphas.py", "examples/strategies.py", project_dir=root)


def test_hundred_alpha_library_and_fifty_chained_rules_only_load_selected_dependencies(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        for n in range(1, 101):
            alphas.add(f"daily_{n}", "sma", "1d", n)
        alphas.add("entry", "momentum", "15m", 5)
        alphas.add("unused_fast", "close", "1m")
        alphas.add("unused_long", "sma", "1d", 10000)
    """, """
        strategies = StrategyLibrary()
        s = strategies.create("combined", "Combined daily screen", "15m", version="3")
        parents = []
        for n in range(1, 51):
            inputs = [f"daily_{2*n-1}", f"daily_{2*n}"]

            @s.filter(id=f"gate_{n}", timeframe="1d", alphas=inputs, history={inputs[1]: 3}, requires=parents)
            def screen(ctx):
                raise AssertionError("Callbacks must not run while selecting a strategy")
            parents = [screen]

        @s.buy(alphas=["entry"], history=4, requires=parents)
        def buy(ctx):
            raise AssertionError("Callbacks must not run while selecting a strategy")
    """)
    assert len(pair.alphas) == 103
    strategy = pair.resolve("combined")
    assert strategy.lookbacks == {"1d": 102, "15m": 9}
    assert len(strategy.factors) == 101
    assert {factor["id"] for factor in strategy.factors} == set(pair.alphas) - {"unused_fast", "unused_long"}
    assert len(strategy.rules) == 51
    assert [rule["depends_on"] for rule in strategy.rules] == [[]] + [[f"gate_{n}"] for n in range(1, 51)]
    assert strategy.rules[49]["alphas"] == ["daily_99", "daily_100"]
    spec = strategy_spec(strategy)
    assert spec["name"] == "file_strategy" and spec["version"] == "3"
    assert spec["config"]["strategy_id"] == "combined"
    assert spec["config"]["fingerprints"] == pair.fingerprints
    assert json.loads(json.dumps(spec, allow_nan=False)) == spec
    assert "Callbacks must not run" not in json.dumps(spec)
    spec["config"]["rules"].clear()
    spec["config"]["fingerprints"].clear()
    assert len(strategy.config["rules"]) == 51 and len(strategy.config["fingerprints"]) == 2


def test_generated_independent_strategies_and_isolated_selection_errors(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        for n in range(1, 61):
            alphas.add(f"ma{n}", "sma", "1d", n)
    """, """
        strategies = StrategyLibrary()
        for n in range(1, 61):
            s = strategies.create(f"s{n}", f"MA {n}", "1d")

            @s.buy(alphas=[f"ma{n}"])
            def enter(ctx, period=n):
                return ctx.alpha(f"ma{period}") > period

        broken = strategies.create("broken", "Missing alpha", "15m")
        broken.buy(alphas=["typo"])(lambda ctx: False)
    """)
    assert len(pair.strategies) == 61
    with pytest.raises(ValueError, match="Unknown strategy ID.*other"):
        pair.resolve("other")
    with pytest.raises(ValueError, match="strategies.py.*broken.*alphas.py.*typo"):
        pair.resolve("broken")
    for n in range(1, 61):
        active = pair.resolve(f"s{n}")
        assert active.label == f"MA {n}" and active.lookbacks == {"1d": n}
        assert active.rules[0]["alphas"] == [f"ma{n}"]
        values = {f"ma{n}": n + 1}
        assert active.worker.functions["enter"](SimpleNamespace(alpha=values.__getitem__))


def test_creator_scopes_shared_setup_to_each_new_strategy(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("daily", "sma", "1d", 20)
    """, """
        strategies = StrategyLibrary()

        @strategies.creator
        def screened(s):
            s.position_management(max_holding_days=5)

            @s.filter(id="trend", timeframe="1d", alphas=["daily"], required_for="buy")
            def gate(ctx):
                raise AssertionError("Filter ran during setup")

            @s.buy(requires=[gate])
            def first(ctx):
                return False

        a = screened("a", "First", "15m", version="2")
        b = screened(id="b", name="Second", execution_timeframe="1h")
        a.position_management(max_holding_days=2)

        @a.filter()
        def local(ctx):
            return list(ctx.universe)

        @a.buy(requires=[local])
        def second(ctx):
            return True

        plain = strategies.create("plain", "Independent", "15m")
        plain.buy()(second)
    """)
    a, b, plain = (pair.resolve(key) for key in ("a", "b", "plain"))
    assert a.version == "2" and a.worker.max_holding_days == 2
    assert [r["depends_on"] for r in a.rules if r["role"] == "entry"] == [["trend"], ["trend", "local"]]
    assert b.lookbacks == {"1d": 20, "1h": 1} and b.worker.max_holding_days == 5
    assert [r["name"] for r in b.rules] == ["trend", "first"]
    assert a.worker.functions["trend"] is not b.worker.functions["trend"]
    assert a.fresh().config == a.config
    assert plain.lookbacks == {"15m": 1} and plain.worker.max_holding_days is None
    assert plain.rules[0]["depends_on"] == []


def test_required_filters_apply_to_selected_actions_in_any_declaration_order():
    s = StrategyLibrary().create("both", "Long and short", "1d", enable_shorts=True)
    s.buy(id="buy", match="any", requires=["liquid"])(lambda ctx: True)
    s.sell(id="sell")(lambda ctx: False)
    s.filter(id="liquid", required_for=["buy", "short"])(lambda ctx: list(ctx.universe))
    s.filter(id="trend", required_for="buy")(lambda ctx: list(ctx.universe))
    s.short(id="short")(lambda ctx: True)
    s.cover(id="cover")(lambda ctx: False)
    assert {r["name"]: r["depends_on"] for r in s.rules if r["role"] != "filter"} == {
        "buy": ["liquid", "trend"], "sell": [], "short": ["liquid"], "cover": []}
    assert s.rules[0]["match"] == "all"
    with pytest.raises(ValueError, match="required_for"):
        s.filter(required_for="buys")


def test_failed_creator_does_not_register_an_incomplete_strategy():
    strategies = StrategyLibrary()

    def deferred(s):
        yield s

    with pytest.raises(ValueError, match="cannot yield"):
        strategies.creator(deferred)

    @strategies.creator
    def broken(s):
        s.filter(id="duplicate", required_for="buy")(lambda ctx: [])
        s.filter(id="duplicate", required_for="buy")(lambda ctx: [])

    with pytest.raises(ValueError, match="Duplicate rule"):
        broken("bad", "Bad", "15m")
    assert strategies.definitions == {}


def test_custom_window_and_vectorized_calculations_resolve_in_one_program(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()

        @alphas.custom("spread", "15m", 2, description="Two closing prices", version="2")
        def spread(window):
            assert window.height == 2
            return window["close"][-1] - window["close"][0]

        @alphas.series("change", "15m", warmup=2)
        def change(frame):
            return frame["close"].diff()
    """, """
        strategy = Strategy("custom", "Custom pair", "15m", enable_shorts=True)

        @strategy.filter(alphas=["change", "spread"], vectorized=True)
        def screen(ctx):
            return ctx.frame["ticker"]

        @strategy.short(alphas=["spread"], requires=[screen])
        def short(ctx):
            return ctx.alpha("spread") < 0

        @strategy.cover(alphas=["change"])
        def cover(ctx):
            return ctx.alpha("change") > 0
    """)
    active = pair.resolve("custom")
    assert active.lookbacks == {"15m": 2}
    assert [rule["role"] for rule in active.rules] == ["filter", "short_entry", "short_exit"]
    assert active.rules[0]["condition"]["vectorized"] is True
    assert pair.alphas["spread"]["description"] == "Two closing prices"
    assert active.worker.factor_specs["spread"].version == "2"
    frame = pl.DataFrame({"close": [10., 9., 12.]})
    for definition in active.worker.factor_specs.values():
        values = active.worker.factor_registry.load(definition).calculate(frame)
        assert values.to_list() == [None, -1., 3.]


def test_portfolio_includes_filter_scoring_and_sizing_alphas(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("liquid", "volume", "1d")
        alphas.add("trend", "momentum", "1d", 10)
        alphas.add("risk", "volatility", "1d", 30)
        alphas.add("unused", "sma", "5m", 100)
    """, """
        strategy = Strategy("targets", "Rank", "15m", mode="portfolio")

        @strategy.filter(timeframe="1d", alphas=["liquid"])
        def screen(ctx):
            return list(ctx.universe)

        strategy.allocation(
            selection=screen, weights=[{"factor": "trend"}],
            portfolio={"name": "inverse_volatility", "config": {"volatility_factor": "risk"}},
        )
    """)
    active = pair.resolve("targets")
    assert active.mode == "portfolio" and active.worker.selection == "screen"
    assert active.lookbacks == {"1d": 31, "15m": 1}
    assert set(active.worker.factor_specs) == {"liquid", "trend", "risk"}
    assert [w["factor"] for w in active.worker.weights] == ["trend"]


def test_entry_policy_declares_inputs_without_changing_market_rule_type(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("price", "close", "15m")
        alphas.add("trend", "momentum", "1d", 10)
        alphas.add("unused", "sma", "5m", 100)

        @alphas.custom("strength", "1d", 3, depends_on=["trend"])
        def strength(bars, inputs):
            return inputs["trend"].mean()
    """, """
        from research import Alpha
        strategies = StrategyLibrary()
        structured = strategies.create("structured", timeframe="15m")
        callback = strategies.create("callback", timeframe="15m")
        plain = strategies.create("plain", timeframe="15m")

        @structured.portfolio_management(alphas=["strength", "price"])
        @callback.portfolio_management(id="custom", alphas=["strength", "price"])
        def prioritize(ctx):
            raise AssertionError("Policy ran while resolving the strategy")

        structured.buy_when(Alpha("price") > 0)
        plain.buy_when(Alpha("price") > 0)

        @callback.buy(alphas=["price"])
        def enter(ctx):
            return ctx.alpha("price") > 0
    """)
    plain = pair.resolve("plain")
    assert "entry_policy" not in plain.worker.config
    assert plain.lookbacks == {"15m": 1}
    for key, name in (("structured", "prioritize"), ("callback", "custom")):
        active = pair.resolve(key)
        worker = active.worker
        assert hasattr(worker, "functions") == (key == "callback")
        assert active.lookbacks == {"15m": 1, "1d": 13}
        assert set(worker.factor_specs) == {"price", "trend", "strength"}
        assert worker.entry_policy_alphas == ("strength", "price")
        assert worker.entry_policy_id == name
        assert worker.entry_policy.__name__ == "prioritize"
        assert active.config["worker"]["config"]["entry_policy"] == {
            "id": name, "alphas": ["strength", "price"]}
        fresh = active.fresh()
        assert fresh.config == active.config and fresh.worker.entry_policy is not worker.entry_policy
    assert pair.resolve("structured").rules == plain.rules


def test_entry_policy_rejects_invalid_callbacks_and_incompatible_workers():
    library = StrategyLibrary()
    strategy = library.create("test", timeframe="1d")
    for invalid in (library.create("targets", timeframe="1d", mode="portfolio"),
                    library.bind("bound", "Bound", "1d", worker=object())):
        with pytest.raises(ValueError, match="signal strategy"):
            invalid.portfolio_management()
        with pytest.raises(ValueError, match="signal strategy"):
            invalid.prioritize_entries("price")
    with pytest.raises(ValueError, match="Duplicate alpha reference"):
        strategy.portfolio_management(alphas=["price", "price"])
    with pytest.raises(ValueError, match="single context argument"):
        strategy.portfolio_management()(lambda one, two: [])
    with pytest.raises(ValueError, match="Entry policy ID"):
        strategy.portfolio_management(id=" ")(lambda ctx: [])

    def deferred(ctx):
        yield "A"

    async def asynchronous(ctx):
        return []

    with pytest.raises(ValueError, match="cannot yield"):
        strategy.portfolio_management()(deferred)
    with pytest.raises(ValueError, match="synchronous"):
        strategy.portfolio_management()(asynchronous)
    strategy.portfolio_management()(lambda ctx: [])
    with pytest.raises(ValueError, match="only one"):
        strategy.portfolio_management()(lambda ctx: [])
    with pytest.raises(ValueError, match="only one"):
        strategy.prioritize_entries("price")
    ranked = library.create("ranked", timeframe="1d")
    ranked.prioritize_entries("price")
    with pytest.raises(ValueError, match="only one"):
        ranked.prioritize_entries("other")
    with pytest.raises(ValueError, match="only one"):
        ranked.portfolio_management()(lambda ctx: [])


@pytest.mark.parametrize("custom", [False, True])
def test_entry_policy_validates_final_execution_mode_and_direct_compilation_inputs(custom):
    from research import Alpha

    alphas = AlphaLibrary()
    alphas.add("price", "close", "1d")
    strategy = StrategyLibrary().create("test", timeframe="1d")
    if custom:
        strategy.portfolio_management(alphas=["priority"])(lambda ctx: ctx.prioritize([]))
        strategy.buy()(lambda ctx: True)
    else:
        strategy.prioritize_entries("priority")
        strategy.buy_when(Alpha("price") > 0)
    with pytest.raises(ValueError, match="Missing alpha IDs.*priority"):
        strategy.compile(alphas.definitions, alphas.registry)

    alphas.add("priority", "volume", "1d")
    strategy.position_management(mode="portfolio", weights=[{"factor": "price"}])
    with pytest.raises(ValueError, match="entry policy requires a signal strategy"):
        strategy.compile(alphas.definitions, alphas.registry)


def test_entry_ranking_resolves_inputs_and_distinguishes_a_same_named_callback(tmp_path):
    from research.portfolio.entries import EntryRanking

    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("price", "close", "15m")
        alphas.add("risk", "volatility", "1d", 20)
    """, """
        from research import Alpha
        strategies = StrategyLibrary()
        ranked = strategies.create("ranked", timeframe="15m")
        ranked.prioritize_entries("risk", prefer="lower", top_n=5, max_fills=2)
        custom = strategies.create("custom", timeframe="15m")
        for s in (ranked, custom):
            s.buy_when(Alpha("price") > 0)

        @custom.portfolio_management(alphas=["risk"], parameters={"prefer": "lower", "top_n": 5, "max_fills": 2})
        def rank_by_alpha(ctx):
            return ctx.prioritize([])

        live = strategies.create("live", timeframe="15m")
        live.buy()(lambda ctx: True)
        live.prioritize_entries("risk")
    """)
    ranked, custom, live = (pair.resolve(key) for key in ("ranked", "custom", "live"))
    worker = ranked.worker
    assert not hasattr(worker, "functions") and worker.lookbacks == {"1d": 21, "15m": 1}
    assert worker.entry_policy == EntryRanking("risk", prefer="lower", top_n=5, max_fills=2)
    assert worker.entry_policy_id == "rank_by_alpha" and worker.entry_policy_alphas == ("risk",)
    assert worker.entry_policy_parameters == {"prefer": "lower", "top_n": 5, "max_fills": 2}
    assert worker.config["entry_policy"] == {**custom.worker.config["entry_policy"], "kind": "rank_by_alpha"}
    assert "kind" not in custom.worker.config["entry_policy"]
    assert ranked.fresh().config == ranked.config
    assert hasattr(live.worker, "functions") and live.worker.entry_policy_parameters == {"prefer": "higher"}


@pytest.mark.parametrize("options", [
    {"alpha": ""}, {"alpha": " price"}, {"alpha": "price", "prefer": "sideways"},
    {"alpha": "price", "top_n": 0}, {"alpha": "price", "max_fills": True},
])
def test_invalid_entry_rankings_fail_at_registration(options):
    with pytest.raises(ValueError):
        StrategyLibrary().create("test", timeframe="1d").prioritize_entries(**options)


@pytest.mark.parametrize(("definition", "reason"), [
    ('s.buy(alphas=["intraday"], timeframe="1d")(buy)', "entry and exit"),
    ('s.buy(requires=["missing"])(buy)', "Unknown rule dependencies"),
    ('s.filter(id="f", requires=["f"])(check)\ns.buy(requires=["f"])(buy)', "cycle"),
    ('s.filter(id="f", timeframe="1d", alphas=["intraday"])(check)\ns.buy(requires=["f"])(buy)', "faster"),
    ('s.buy()(buy)\ns.sell(requires=[buy])(sell)', "must be a filter"),
    ('s.filter()(check)\ns.buy()(buy)', "no dependent rule"),
    ('s.short()(buy)', "enable_shorts"),
    ('s.sell()(sell)', "at least one entry"),
    ('s.buy()(buy)\ns.portfolio_management(alphas=["missing"])(check)', "Missing alpha IDs"),
    ('s.buy()(buy)\ns.prioritize_entries("missing")', "Missing alpha IDs"),
])
def test_bad_definition_rejected_before_callbacks_or_data_reads(tmp_path, definition, reason):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("intraday", "close", "15m")
    """, dedent("""
        s = strategy = Strategy("invalid", "Invalid", "15m")
        def buy(ctx): raise AssertionError("unexpected entry")
        def sell(ctx): raise AssertionError("unexpected exit")
        def check(ctx): raise AssertionError("unexpected filter")
    """) + definition)
    with pytest.raises(ValueError, match=reason):
        pair.resolve("invalid")


def test_registration_catches_ambiguous_names_and_invalid_callback_signatures():
    alphas = AlphaLibrary()
    alphas.add("price", "close", "1d")
    with pytest.raises(ValueError, match="Duplicate alpha"):
        alphas.custom("price", "1d", 1)(lambda bars: 0)
    with pytest.raises(ValueError, match="reserved"):
        alphas.add("ticker", "close", "1d")
    library = StrategyLibrary()
    strategy = library.create("test", "Test", "1d")
    with pytest.raises(ValueError, match="Duplicate strategy"):
        library.create("test", "Duplicate", "1d")
    with pytest.raises(ValueError, match="Duplicate alpha reference"):
        strategy.buy(alphas=["price", "price"])(lambda ctx: True)
    with pytest.raises(ValueError, match="undeclared alpha"):
        strategy.buy(history={"price": 4})(lambda ctx: True)
    with pytest.raises(ValueError, match="positive integer"):
        strategy.buy(alphas=["price"], history=0)(lambda ctx: True)
    with pytest.raises(ValueError, match="Only universe filters"):
        strategy.buy(vectorized=True)(lambda ctx: True)
    with pytest.raises(ValueError, match="single context argument"):
        strategy.buy()(lambda first, second: True)
    strategy.buy(id="enter")(lambda ctx: False)
    with pytest.raises(ValueError, match="Duplicate rule"):
        strategy.sell(id="enter")(lambda ctx: False)


@pytest.mark.parametrize(("alpha", "strategy", "error"), [
    ("alphas = {}", "strategies = StrategyLibrary()", "alphas.py.*AlphaLibrary"),
    ("alphas = AlphaLibrary()", "strategy = object()", "strategies.py.*StrategyLibrary"),
    ("alphas = AlphaLibrary()", "strategies = StrategyLibrary()", "at least one strategy"),
])
def test_file_exports_must_be_named_libraries_or_a_single_strategy(tmp_path, alpha, strategy, error):
    with pytest.raises(ValueError, match=error):
        catalog(tmp_path, alpha, strategy)


def test_portfolio_requires_explicit_weights_instead_of_trading_every_declared_alpha(tmp_path):
    pair = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("daily", "sma", "1d", 20)
        alphas.add("intraday", "sma", "1m", 100)
    """, """
        strategy = Strategy("unweighted", "Missing weights", "1d", mode="portfolio")
    """)
    with pytest.raises(ValueError, match="explicit alpha weights"):
        pair.resolve("unweighted")
