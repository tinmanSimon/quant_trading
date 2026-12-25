"""Reevaluate named screens as historical order gates on the real execution clocks."""

import json

import pytest
from polars.testing import assert_frame_equal

from research import load_files, load_screens
from research.simulation import Simulator
from research.strategies import strategy_spec
from test_file_definitions import catalog
from test_file_runtime import ALPHAS, sample
from test_mtf_research import _at, _query


_ALPHA, _STRATEGY, _SCREENS = "examples/alphas.py", "examples/strategies.py", "examples/screens.py"
_SOURCES = """
from research import Alpha, ScreenLibrary
screens = ScreenLibrary()
leaders = screens.create("leaders", timeframe="1d", version="4")
leaders.filter(Alpha("m").top_n(1), id="rank")
leaders.show("slow")  # Display-only SMA999 cannot affect historical eligibility.
custom = screens.create("custom", timeframe="1d")
@custom.filter(alphas=["m"], id="rank")
def rank(ctx):
    return ctx.top_n("m", 1)
mixed = screens.create("mixed", timeframe="1d")
positive = mixed.filter(Alpha("daily") > 0, id="positive")
@mixed.filter(alphas=["m"], requires=[positive])
def includes(ctx):
    return ctx.top_n("m", 1)
mixed.filter(Alpha("daily").lag() > 0)
rapid = screens.create("rapid", timeframe="5m")
rapid.filter(Alpha("fast") > 0)
"""


def _plans(root, code):
    pair = catalog(root, ALPHAS, code)
    (root / _SCREENS).write_text(_SOURCES)
    return pair, load_screens(_ALPHA, _SCREENS, project_dir=root)


_PAIR = """
from research import Alpha
strategies = StrategyLibrary()
for prefix in ["signal", "callback", "target", "python_target"]:
    for manual in (False, True):
        mode = "portfolio" if prefix in ("target", "python_target") else "signals"
        s = strategies.create(prefix + ("_manual" if manual else ""), timeframe="15m", mode=mode)
        if manual:
            if prefix in ("callback", "python_target"):
                @s.filter(timeframe="1d", alphas=["m"], id="screen:custom", required_for=["buy"])
                def gate(ctx):
                    return ctx.top_n("m", 1)
            else:
                gate = s.filter(Alpha("m").top_n(1), id="screen:leaders")
        if mode == "portfolio":
            s.allocation(weights=[dict(factor="m")], selection=gate if manual else None,
                         schedule=dict(name="daily", version="1", config={}),
                         portfolio=dict(name="equal_weight", version="1", config={"top_n": 1}),
                         max_turnover=2, max_position_weight=1, cash_reserve=0)
        elif prefix == "callback":
            @s.buy(alphas=["p"])
            def enter(ctx):
                return ctx.alpha("p") > 0
            @s.sell(alphas=["p"])
            def leave(ctx):
                return ctx.alpha("p") < 95
        else:
            s.buy_when(~(Alpha("p") <= 0), id="enter")
            s.sell_when(Alpha("p") < 95, id="leave")
"""


def _run(app, strategy):
    return app.backtest(**dict(_query("A", "B"), strategies=[strategy])).results[0]


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("name,screen", [
    ("signal", "leaders"), ("callback", "custom"), ("target", "leaders"), ("python_target", "custom"),
])
def test_screen_matches_handwritten_filters(sample, tmp_path, simulation, name, screen):
    pair, screens = _plans(tmp_path, _PAIR)
    strategy = pair.resolve(name, screen=screens.resolve(screen))
    if simulation:
        simulator = Simulator(sample)
        sample = simulator.research(simulator.start(start=_at(13), layer="raw", provider="massive"))
    actual = _run(sample, strategy)
    manual = pair.resolve(name + "_manual")
    assert strategy.has_screen and not manual.has_screen
    expected = _run(sample, manual)
    assert strategy.lookbacks["1d"] == 2 and "slow" not in {f["id"] for f in strategy.factors}
    assert strategy.config["screen_id"] == screen
    assert actual.trades.height > 0 and actual.metrics == expected.metrics
    for table in ("trades", "orders", "equity", "open_positions", "completed_trades",
                  "rebalances", "targets", "positions", "factor_values"):
        assert_frame_equal(getattr(actual, table), getattr(expected, table), check_exact=True)
    if strategy.mode == "signals":
        assert actual.trades["symbol"].to_list() == ["A", "A", "B"]
        assert json.loads(actual.trades["signal_evidence"][0])[f"screen:{screen}"]["closed_at"] == _at(8, 21).isoformat()


@pytest.mark.parametrize("name,screen", [("signal", "custom"), ("callback", "leaders"),
                                         ("callback", "mixed"), ("signal", "mixed"), ("target", "mixed")])
def test_mixed_structured_and_callback_rules(sample, tmp_path, name, screen):
    pair, screens = _plans(tmp_path, _PAIR)
    actual = _run(sample, pair.resolve(name, screen=screens.resolve(screen)))
    expected = _run(sample, pair.resolve(name + "_manual"))
    assert_frame_equal(actual.trades.drop("signal_evidence", strict=False),
                       expected.trades.drop("signal_evidence", strict=False), check_exact=True)
    assert_frame_equal(actual.equity, expected.equity, check_exact=True)


def test_declared_screen_file_binding_provenance_and_isolation(tmp_path):
    pair, screens = _plans(tmp_path, """
        from research import Alpha
        strategies = StrategyLibrary()
        s = strategies.create("entry", timeframe="15m")
        s.use_screen("custom", exit_on_failure=True)
        s.buy_when(Alpha("p") > 0)
        s = strategies.create("other", timeframe="15m")
        gate = s.use_screen("leaders", screen_file="examples/screens.py")
        s.position_management(exit_on_screen_failure=gate)
        s.buy_when(Alpha("p") > 0)
    """)
    with pytest.raises(ValueError, match="screen_file"):
        pair.resolve("entry")
    with pytest.raises(ValueError, match="conflicts"):
        pair.resolve("entry", screen=screens.resolve("leaders"))
    strategy = load_files(_ALPHA, _STRATEGY, screen_file=_SCREENS, project_dir=tmp_path).resolve("entry")
    assert set(strategy.config["fingerprints"]) == {_ALPHA, _STRATEGY, _SCREENS}
    assert strategy.worker.exit_on_screen_failure == "screen:custom"
    fresh = strategy.fresh()
    assert strategy_spec(fresh) == strategy_spec(strategy)
    assert fresh.worker.functions["screen:custom"] is not strategy.worker.functions["screen:custom"]
    other = pair.resolve("other")
    assert other.config["screen_version"] == "4" and other.config["screen_exit_on_failure"]
    assert strategy_spec(other.fresh()) == strategy_spec(other)
    (tmp_path / _SCREENS).write_text("raise RuntimeError('do not run changed Python')")
    with pytest.raises(ValueError, match="changed"):
        strategy.fresh()


def test_reject_incompatible_clock_and_non_signal_exit(tmp_path):
    pair, screens = _plans(tmp_path, _PAIR)
    with pytest.raises(ValueError, match="faster"):
        pair.resolve("signal", screen=screens.resolve("rapid"))
    with pytest.raises(ValueError, match="signal strategy"):
        pair.resolve("target", screen=screens.resolve("leaders"), exit_on_screen_failure=True)


@pytest.mark.parametrize("name,screen", [("signal", "leaders"), ("callback", "leaders"),
                                         ("signal", "custom"), ("callback", "custom")])
def test_opt_in_screen_exit_occurs_on_the_next_open(sample, tmp_path, name, screen):
    pair, screens = _plans(tmp_path, _PAIR)
    strategy = pair.resolve(name, screen=screens.resolve(screen), exit_on_screen_failure=True)
    trades = _run(sample, strategy).trades
    row = trades.row(1, named=True)
    assert row["exit_reason"] == "screen_failure"
    assert row["timestamp"] == _at(12, 13, 30) and row["decision_timestamp"] == _at(11, 20)


@pytest.mark.parametrize("screen", ["leaders", "custom", "mixed"])
def test_late_entrant_cannot_displace_a_daily_leader(tmp_path, screen):
    from research import Research
    from test_mtf_research import _feed

    app = Research(tmp_path / "data", tmp_path / "runs")
    for ticker in ("A", "B"):
        _feed(app, ticker, "1d")
        _feed(app, ticker, "15m", first=11 if ticker == "A" else 7)
    pair, screens = _plans(tmp_path, """
        from research import Alpha
        strategy = Strategy("late", timeframe="15m")
        strategy.buy_when(Alpha("mean") > 0)
    """)
    strategy = pair.resolve("late", screen=screens.resolve(screen))
    run = app.backtest(**dict(_query("A", "B"), strategies=[strategy], skip_initial_missing_bars=True))
    assert run.results[0].trades.select("symbol", "timestamp").rows() == [("B", _at(11, 13, 45))]
    assert run.manifest["strategy_files"]["screen_id"] == screen


def test_screen_remains_mandatory_with_alternative_short_entry_filters(sample, tmp_path):
    pair, screens = _plans(tmp_path, """
        strategy = Strategy("short", timeframe="15m", enable_shorts=True)
        @strategy.filter(required_for="short")
        def mandatory(ctx):
            return list(ctx.universe)
        @strategy.filter()
        def accept(ctx):
            return list(ctx.universe)
        @strategy.filter()
        def reject(ctx):
            return []
        @strategy.short(requires=[accept, reject], match="any")
        def enter(ctx):
            return ctx.timestamp.day == 11
        @strategy.cover()
        def exit(ctx):
            return ctx.timestamp.day == 12
    """)
    strategy = pair.resolve("short", screen=screens.resolve("leaders"))
    result = _run(sample, strategy)
    assert result.trades.select("symbol", "position_action").rows() == [("A", "entry"), ("A", "exit")]
    assert "screen:leaders" not in json.loads(result.trades["signal_evidence"][-1])


@pytest.mark.parametrize("screen", ["leaders", "custom"])
def test_portfolio_respects_existing_selection_and_screen_together(sample, tmp_path, screen):
    pair, screens = _plans(tmp_path, """
        from research import Alpha
        strategy = Strategy("intersect", timeframe="15m", mode="portfolio")
        small = strategy.filter(Alpha("daily") < 110, id="small")
        strategy.allocation(weights=[dict(factor="m")], selection=small,
                            schedule=dict(name="daily", version="1", config={}),
                            portfolio=dict(name="equal_weight", version="1", config={"top_n": 1}),
                            max_turnover=2, max_position_weight=1, cash_reserve=0)
    """)
    strategy = pair.resolve("intersect", screen=screens.resolve(screen))
    assert _run(sample, strategy).trades.is_empty()
