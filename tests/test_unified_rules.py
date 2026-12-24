"""Price availability, screening ranks, dependencies and extensions."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path

import polars as pl
import pytest

from research.datasets import DatasetSnapshot
from research.instruments import ExpectedBar
from research.factors import FactorRegistry
from research.strategies.unified import UnifiedStrategy, default_config
from research.strategies.rules import prepare_signals, prepare_portfolio
from research.timeframes import INTRADAY_DURATIONS


def _snapshot(tf, closes, histories, starts=None):
    """Supply actual UTC completion times. Daily labels always name midnight."""
    frames, calendars = {}, {}
    for symbol, values in histories.items():
        stamps = [datetime.fromisoformat(t).replace(tzinfo=UTC) for t in closes[-len(values):]]
        bars = tuple(
            ExpectedBar(t.replace(hour=0, minute=0), t.replace(hour=14, minute=30), t)
            if tf == "1d" else ExpectedBar(t - INTRADAY_DURATIONS[tf], t - INTRADAY_DURATIONS[tf], t)
            for t in stamps
        )
        calendars[symbol] = bars
        frames[symbol] = pl.DataFrame({
            "timestamp": [b.timestamp for b in bars], "symbol": [symbol] * len(bars),
            **{name: list(map(float, values)) for name in ("open", "high", "low", "close", "volume")},
        })
    return DatasetSnapshot(frames, calendars, {}, effective_starts=starts or {})


def factor(alias, name, tf="15m", n=1, **options):
    return dict(id=alias, name=name, timeframe=tf, lookback=n, **options)


def rule(name="buy", role="entry", tf="15m", op="always", **options):
    links = {k: options.pop(k) for k in ("depends_on", "match") if k in options}
    return dict(name=name, role=role, timeframe=tf, condition=dict(op=op, **options), **links)


def leaders(name="leaders", **options):
    return rule(name, "filter", "1d", "top_n", weights=[dict(factor="ret")], value=1, **options)


@pytest.mark.parametrize("mode", ["signals", "portfolio"])
@pytest.mark.parametrize("tf", ["1d", "4h", "15m", "5m"])
def test_defaults_and_detached_stage_config(mode, tf):
    strategy = UnifiedStrategy(mode=mode, execution_timeframe=tf)
    assert strategy.lookbacks["1d"] == 21
    assert strategy.config == default_config(mode, tf) == UnifiedStrategy(**strategy.config).config
    config = strategy.config
    config["factors"][0]["lookback"] = 1
    assert strategy.config["factors"][0]["lookback"] == 20
    intraday = UnifiedStrategy(factors=[], rules=[rule()])
    assert intraday.lookbacks == {"15m": 1}


def test_daily_portfolio_example_rebalances_at_session_close_and_accepts_explicit_overrides():
    example = Path(__file__).parents[1] / "examples" / "portfolio.json"
    spec, = json.loads(example.read_text())
    assert spec["config"] == default_config("portfolio")
    assert spec["config"]["portfolio"]["schedule"]["name"] == "daily"
    weekly = UnifiedStrategy(mode="portfolio", portfolio={"schedule": {"name": "weekly"}})
    assert weekly.portfolio["schedule"]["name"] == "weekly"
    intraday = UnifiedStrategy(mode="portfolio", factors=[factor("short", "sma", n=4)])
    assert intraday.portfolio["schedule"]["name"] == "every_n_bars"


def test_daily_screen_prior_session_only_and_cross_sectional_ranking_at_equal_timestamps():
    strat = UnifiedStrategy(factors=[factor("ret", "momentum", "1d"), factor("gap", "sma_distance", n=2)],
                            rules=[rule(depends_on=["screen"]), leaders("screen"),
                                   rule("sell", "exit", op="lt", factor="gap", value=0)])
    # Friday before DST change, then Monday after DST. Both ticker scores
    # are equal on Friday and ticker A wins regardless of input order.
    feeds = {
        "1d": _snapshot("1d", ["2024-03-07T21:00", "2024-03-08T21:00", "2024-03-11T20:00"],
                        {"B": [10, 11, 12], "A": [10, 11, 9]}),
        "15m": _snapshot("15m", ["2024-03-11T13:45", "2024-03-11T20:00", "2024-03-12T13:45"],
                         {"B": [3, 2, 1], "A": [1, 2, 1]}),
    }
    result = prepare_signals(strat, feeds)
    assert result["A"].long_entry.tolist() == [True, True, False]
    assert result["B"].long_entry.tolist() == [False, False, True]
    assert result["A"].exit_long.tolist() == [False, False, True]
    screen = json.loads(result["A"].explain(1))["screen"]
    assert screen["rank"] == 1 and screen["passed"]
    assert screen["closed_at"] == "2024-03-08T21:00:00+00:00"
    assert screen["value"] == pytest.approx(.1)
    # Removing a future daily observation cannot change Monday's result.
    feeds["1d"] = _snapshot("1d", ["2024-03-07T21:00", "2024-03-08T21:00"],
                            {"A": [10, 11], "B": [10, 11]})
    assert prepare_signals(strat, feeds)["A"].explain(1) == result["A"].explain(1)


def test_rank_applies_filter_and_accounts_for_shorter_history_and_joint_start():
    factors = [factor("ret", "momentum", "1d"), factor("volume", "average_volume", "1d")]
    rules = [rule("liquid", "filter", "1d", "gt", factor="volume", value=15),
             leaders("rank", depends_on=["liquid"]), rule(depends_on=["rank"])]
    feeds = {
        "1d": _snapshot("1d", ["2024-06-05T20:00", "2024-06-06T20:00", "2024-06-07T20:00"],
                        {"A": [10, 20, 20], "B": [1, 30, 80], "C": [1, 10], "D": [2, 40]}),
        "15m": _snapshot("15m", ["2024-06-07T13:45", "2024-06-10T13:45"],
                         {"A": [10, 20], "B": [30, 35], "C": [1], "D": [2]},
                         {"B": datetime(2024, 6, 10, 13, 30, tzinfo=UTC)}),
    }
    result = prepare_signals(UnifiedStrategy(factors=factors, rules=rules), feeds)
    assert result["A"].long_entry.tolist() == [True, False]
    assert result["B"].long_entry.tolist() == [False, False]
    assert result["D"].long_entry.tolist() == [True]
    assert json.loads(result["C"].explain(0))["rank"]["rank"] is None


def test_optional_screen_exit_is_available_at_next_open_and_retries_with_prior_daily_evidence():
    factors = [factor("ret", "momentum", "1d")]
    rules = [leaders(), rule(depends_on=["leaders"])]
    feeds = {
        "1d": _snapshot("1d", ["2024-11-26T21:00", "2024-11-27T21:00", "2024-11-29T18:00"],
                        {"A": [2, 4, 3], "B": [2, 1, 2]}),
        "15m": _snapshot("15m", ["2024-11-26T14:45", "2024-11-27T14:45", "2024-11-29T18:00",
                                 "2024-12-02T14:45", "2024-12-02T15:00"],
                         {"A": [2, 4, 3, 5, 6], "B": [2, 1, 2, 1, 1]}),
    }
    disabled = prepare_signals(UnifiedStrategy(factors=factors, rules=rules), feeds)["A"]
    assert not disabled.screen_exit.any() and disabled.screen_exit_close(3) is None
    strat = UnifiedStrategy(factors=factors, rules=rules, exit_on_screen_failure="leaders")
    assert UnifiedStrategy(**strat.config).exit_on_screen_failure == "leaders"
    signals = prepare_signals(strat, feeds)
    assert signals["A"].screen_exit.tolist() == [False, False, False, True, True]
    assert signals["B"].screen_exit.tolist() == [False, False, True, False, False]
    assert signals["A"].screen_exit_close(0) is None
    assert signals["A"].screen_exit_close(3) == datetime(2024, 11, 29, 18, tzinfo=UTC)
    evidence = json.loads(signals["A"].explain_screen_exit(3))
    assert set(evidence) == {"leaders"}
    assert evidence["leaders"]["rank"] == 2 and not evidence["leaders"]["passed"]
    assert evidence["leaders"]["closed_at"] == "2024-11-29T18:00:00+00:00"


def test_three_intervals_and_simultaneous_closes_no_stale_intraday_carry():
    strat = UnifiedStrategy(execution_timeframe="5m", factors=[
        factor("distance", "sma_distance", "1d", 2), factor("break", "breakout")], rules=[
        rule("select", "filter", "1d", "gt", factor="distance", value=0),
        rule("armed", "filter", "15m", "gt", factor="break", value=0, depends_on=["select"]),
        rule(tf="5m", depends_on=["armed"]),
    ])
    feeds = {
        "1d": _snapshot("1d", ["2024-06-05T20:00", "2024-06-06T20:00", "2024-06-07T20:00"],
                        {"A": [10, 20, 30]}),
        "15m": _snapshot("15m", ["2024-06-06T20:00", "2024-06-07T13:45", "2024-06-10T13:45"],
                         {"A": [2, 3, 4]}),
        "5m": _snapshot("5m", ["2024-06-07T13:40", "2024-06-07T13:45", "2024-06-07T13:50",
                                "2024-06-10T13:35", "2024-06-10T13:45"], {"A": [3] * 5}),
    }
    prepared = prepare_signals(strat, feeds)["A"]
    assert prepared.long_entry.tolist() == [False, True, True, False, True]
    assert json.loads(prepared.explain(3))["armed"]["closed_at"] is None
    assert json.loads(prepared.explain(4))["armed"]["closed_at"] == "2024-06-10T13:45:00+00:00"


@pytest.mark.parametrize("calc,op,threshold,n,expected", [
    ("momentum", "gt", .1, 2, [False, False, True, False]),
    ("momentum", "lt", 0., 2, [False, False, False, True]),
    ("rsi", "gt", 80., 2, [False, False, True, False]),
    ("rsi", "lt", 35., 2, [False, False, False, True]),
    ("sma_distance", "lt", 0., 3, [False, False, False, True]),
    ("sma_distance", "gt", 0., 3, [False, False, True, False]),
    ("breakout", "gt", 0., 2, [False, False, True, False]),
    ("breakdown", "lt", 0., 2, [False, False, False, True]),
    ("close", "gte", 11., 1, [False, True, True, False]),
    ("open", "lte", 11., 1, [True, True, False, True]),
    ("volume", "cross_above", 11., 1, [False, False, True, False]),
    ("high", "cross_below", 11., 1, [False, False, False, True]),
])
def test_rolling_calculations(calc, op, threshold, n, expected):
    strat = UnifiedStrategy(factors=[factor("f", calc, n=n)], rules=[rule(op=op, factor="f", value=threshold)])
    feed = _snapshot("15m", ["2024-06-07T13:45", "2024-06-07T14:00", "2024-06-07T14:15", "2024-06-07T14:30"],
                     {"A": [10, 11, 12, 8]})
    assert prepare_signals(strat, {"15m": feed})["A"].long_entry.tolist() == expected


def test_window_callback_receives_only_declared_history_and_reuses_aliases():
    seen = []

    def rising(window, *, threshold):
        seen.append(window["close"].to_list())
        return window["close"][-1] - window["close"][0] > threshold

    registry = FactorRegistry()
    registry.register_window("rising", "1", rising, default_config={"threshold": 0.},
                             parameters={"threshold": {"type": "number"}})
    with pytest.raises(ValueError, match="already registered"):
        registry.register_window("rising", "1", rising)
    strat = UnifiedStrategy(factor_registry=registry, factors=[
        factor(alias, "rising", n=2, config={"threshold": 1}) for alias in ("rising_a", "rising_b")
    ], rules=[
        rule("short", "short_entry", op="gt", factor="rising_a", value=.5),
        rule("cover", "short_exit", op="lt", factor="rising_b", value=.5),
    ], enable_shorts=True)
    feed = _snapshot("15m", ["2024-06-07T13:45", "2024-06-07T14:00", "2024-06-07T14:15"], {"A": [2, 4, 3]})
    signals = prepare_signals(strat, {"15m": feed})["A"]
    assert seen == [[2., 4.], [4., 3.]]
    assert signals.short_entry.tolist() == [False, True, False]
    assert signals.exit_short.tolist() == [False, False, True]
    assert not signals.long_entry.any()


def test_numeric_crossovers_and_any_dependencies_on_daily_clock():
    strategy = UnifiedStrategy(execution_timeframe="1d", factors=[
        factor("close", "close", "1d"), factor("avg", "sma", "1d", 2),
    ], rules=[
        rule("cross", "filter", "1d", "cross_above", factor="close", value="avg"),
        rule("cheap", "filter", "1d", "lte", factor="close", value=8),
        rule(tf="1d", match="any", depends_on=["cross", "cheap"]),
    ])
    daily = _snapshot("1d", ["2024-06-04T20:00", "2024-06-05T20:00", "2024-06-06T20:00", "2024-06-07T20:00"],
                      {"A": [10, 9, 11, 8]})
    signals = prepare_signals(strategy, {"1d": daily})["A"]
    assert strategy.lookbacks == {"1d": 3}
    assert signals.long_entry.tolist() == [False, False, True, True]
    evidence = json.loads(signals.explain(2))["cross"]
    assert evidence["closed_at"] == "2024-06-06T20:00:00+00:00"
    assert evidence["factors"]["avg"]["value"] == 10


def test_portfolio_uses_just_closed_daily_bar_only_at_native_session_close():
    daily = _snapshot("1d", ["2024-11-26T21:00", "2024-11-27T21:00", "2024-11-29T18:00"],
                      {"A": [1, 3, 2], "B": [2, 1, 4]})
    intraday = _snapshot("15m", ["2024-11-27T21:00", "2024-11-29T14:45", "2024-11-29T18:00"],
                         {"A": [3, 2, 1], "B": [1, 2, 3]})
    factors = [factor("ret", "momentum", "1d"), factor("tick", "close")]
    strategy = UnifiedStrategy(mode="portfolio", factors=factors, rules=[leaders()], selection="leaders")
    feeds = {"1d": daily, "15m": intraday}
    at = prepare_portfolio(strategy, feeds)
    assert at("A", 0)["__selected"] and at("A", 1)["__selected"] and not at("A", 2)["__selected"]
    assert at("A", 1)["ret"] == 2 and at("A", 1)["tick"] == 2
    assert at("B", 2)["__closed_at"]["ret"] == "2024-11-29T18:00:00+00:00"
    assert at("B", 2)["ret"] == 3
    intraday_signals = UnifiedStrategy(factors=factors, rules=[leaders(), rule(depends_on=["leaders"])])
    signal = prepare_signals(intraday_signals, feeds)["A"]
    assert signal.long_entry.tolist() == [False, True, True]
    assert json.loads(signal.explain(2))["leaders"]["factors"]["ret"]["closed_at"] == "2024-11-27T21:00:00+00:00"


def test_weighted_percentile_and_selection_agree_in_both_execution_modes():
    factors = [factor("ret", "momentum"), factor("volume", "volume")]
    weights = [dict(factor="ret", direction=1, weight=3.), dict(factor="volume", direction=-1, weight=1.)]
    top = rule("pick", "filter", op="percentile", weights=weights, value=.25)
    data = {"B": [10, 12], "C": [10, 11], "D": [10, 8], "A": [10, 12]}
    feeds = {"15m": _snapshot("15m", ["2024-06-07T13:45", "2024-06-07T14:00"], data)}
    signals = prepare_signals(UnifiedStrategy(
        factors=factors, rules=[top, rule(depends_on=["pick"])]), feeds)
    at = prepare_portfolio(UnifiedStrategy(
        mode="portfolio", factors=factors, rules=[top], weights=weights, selection="pick"), feeds)
    for symbol in data:
        assert signals[symbol].long_entry.tolist() == [False, symbol == "A"]
        assert at(symbol, 0)["__selected"] is None
        assert at(symbol, 1)["__selected"] == (symbol == "A")
    rank = json.loads(signals["A"].explain(1))["pick"]
    assert rank["rank"] == 1 and rank["score"] == pytest.approx((3.5 / 4 * .75) + (1.5 / 4 * .25))


def test_short_circuit_skips_intraday_calculation_for_rejected_symbols():
    seen = []
    reg = FactorRegistry()
    reg.register_window("slow", "1", lambda window: seen.append(window["symbol"][0]) or 1)
    strategy = UnifiedStrategy(factors=[factor("ret", "momentum", "1d"), factor("slow", "slow")],
                               rules=[leaders(), rule(op="gt", factor="slow", value=0, depends_on=["leaders"])],
                               factor_registry=reg)
    feeds = {"15m": _snapshot("15m", ["2024-06-07T13:45", "2024-06-07T14:00"], {"A": [2, 3], "B": [2, 3]}),
             "1d": _snapshot("1d", ["2024-06-05T20:00", "2024-06-06T20:00"], {"A": [2, 3], "B": [3, 2]})}
    result = prepare_signals(strategy, feeds)
    assert seen == ["A", "A"] and not result["B"].long_entry.any()


@pytest.mark.parametrize("kwargs,expected", [
    ({"rules": []}, "entry"),
    ({"execution_timeframe": "2h"}, "Unsupported timeframe"),
    ({"rules": [rule(), rule()]}, "unique"),
    ({"rules": [rule(depends_on=["wrong"])]}, "Unknown rule"),
    ({"rules": [rule(depends_on=["x"]), rule("x", "filter", depends_on=["buy"])]}, "cycle"),
    ({"rules": [rule(tf="5m")]}, "faster"),
    ({"rules": [rule(tf="1d")]}, "execution timeframe"),
    ({"factors": [factor("f", "unknown")]}, "Unknown factor"),
    ({"factors": [factor("f", "close", n=2)]}, "lookback 1"),
    ({"factors": [factor("f", "close"), factor("f", "high")]}, "unique"),
    ({"rules": [rule(op="top_n", weights=[dict(factor="f")], value=0)]}, "positive integer"),
    ({"rules": [rule(op="percentile", weights=[dict(factor="f")], value=1.1)]}, "supported range"),
    ({"rules": [rule(threshold=2)]}, "invalid parameters"),
    ({"rules": [rule("short", "short_entry")]}, "enable_shorts"),
    ({"allow_overnight": 1}, "boolean"),
    ({"stop_loss": 1.}, "stop_loss"),
    ({"max_holding_days": False}, "max_holding_days"),
    ({"take_profit": 1., "enable_shorts": True}, "take_profit"),
    ({"exit_on_screen_failure": "buy"}, "1d filter"),
    ({"exit_on_screen_failure": "missing"}, "1d filter"),
    ({"rules": [rule("day", "filter"), rule()], "exit_on_screen_failure": "day"}, "1d filter"),
    ({"rules": [rule("dead", "filter"), rule()]}, "no dependent rule"),
    ({"rules": [rule(op="gt", factor="f", value="mistake")]}, "Unknown factor"),
    ({"rules": [rule("day", "filter", "1d", "gt", factor="f", value=0), rule(depends_on=["day"])]}, "faster"),
    ({"mode": "portfolio", "rules": [], "selection": "error"}, "selection"),
    ({"mode": "portfolio", "rules": [], "portfolio": {"portfolio": {"name": "inverse_volatility"}}}, "explicit"),
])
def test_invalid_config(kwargs, expected):
    with pytest.raises(ValueError, match=expected):
        UnifiedStrategy(**{"rules": [rule()], "factors": [factor("f", "close")], **kwargs})


def test_portfolio_first_open_uses_preceding_intraday_ranking():
    intraday = _snapshot("15m", ["2024-11-29T17:45", "2024-11-29T18:00", "2024-12-02T14:45"],
                         {"A": [1, 3, 2], "B": [2, 1, 4]},
                         starts={s: datetime(2024, 12, 2, 14, 30, tzinfo=UTC) for s in ("A", "B")})
    strat = UnifiedStrategy(mode="portfolio", factors=[factor("ret", "momentum")],
                            rules=[rule("pick", "filter", op="top_n", weights=[dict(factor="ret")], value=1)],
                            selection="pick")
    at = prepare_portfolio(strat, {"15m": intraday})
    assert at("A", 1)["__selected"] and not at("B", 1)["__selected"]
    assert at("B", 2)["__selected"] and not at("A", 2)["__selected"]


def test_percentile_boundary_with_binary_roundoff():
    feeds = {"15m": _snapshot("15m", ["2024-06-07T13:45"], {f"T{i}": [i + 1] for i in range(100)})}
    strategy = UnifiedStrategy(factors=[factor("price", "close")], rules=[
        rule(op="percentile", weights=[dict(factor="price")], value=.07)])
    signals = prepare_signals(strategy, feeds)
    assert sum(int(row.long_entry[0]) for row in signals.values()) == 7


def test_future_screen_membership_does_not_change_earlier_decision_evidence():
    strat = UnifiedStrategy(factors=[factor("ret", "momentum", "1d"), factor("intraday", "close")], rules=[
        leaders(), rule(op="gt", factor="intraday", value=0, depends_on=["leaders"]),
        rule("sell", role="exit", op="lt", factor="intraday", value=10)])
    feeds = {"15m": _snapshot("15m", ["2024-06-06T14:00", "2024-06-07T14:00"], {"A": [1, 2], "B": [2, 1]})}
    results = []
    for future in [1, 100]:
        feeds["1d"] = _snapshot("1d", ["2024-06-04T20:00", "2024-06-05T20:00", "2024-06-06T20:00"],
                                {"A": [2, 1, future], "B": [2, 3, 4]})
        results.append(prepare_signals(strat, feeds)["A"])
    assert results[0].explain(0) == results[1].explain(0)
    assert not results[0].long_entry[1] and results[1].long_entry[1]
