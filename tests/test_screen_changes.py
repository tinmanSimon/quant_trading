"""Verify explanations and change tracking across successful screen decisions."""

from dataclasses import replace

import polars as pl
import pytest

from research.screening.changes import track
from research.simulation import Simulator
from test_screening import _at, _plan, _save, research


def test_explain_uses_recorded_native_values_and_cached_selection(research, tmp_path):
    for symbol, latest in [("A", 15), ("B", 15), ("C", 12), ("D", 8)]:
        _save(research, symbol, [10, latest])
    _save(research, "SHORT", [20], stamps=[_at(3)])
    plan = _plan(tmp_path, """
        price = Alpha("daily")
        gate = s.filter(price > price.lag(), id="rising")
        leaders = s.filter(price.percentile(0.5), requires=[gate], id="leaders")
        calls = 0

        @s.filter(alphas=["daily"], history=2, requires=[leaders])
        def custom(ctx):
            global calls
            calls += 1
            assert calls == 1
            return ["A"]
    """)
    options = dict(tickers=["B", "A", "C", "D", "SHORT", "MISSING"], as_of=_at(3, 21))
    first = research.screen(plan, **options)
    repeat = research.screen(plan, **options)
    assert repeat.stats["reused_rules"] == 3
    assert first.explain("A") == repeat.explain("A")
    gate, leaders, custom = repeat.explain("A")
    assert gate["condition"] == "daily > daily.lag(1)"
    assert gate["inputs"] == custom["inputs"] == {"daily": [10., 15.]}
    assert gate["sources"]["daily"] == dict(timeframe="1d", closed_at=_at(3, 21))
    assert (leaders["eligible"], leaders["cutoff"], leaders["rank"]) == (3, 2, 1)
    assert custom["requires"] == ["leaders"] and custom["status"] == "passed"
    assert leaders["comparisons"] == custom["comparisons"] == repeat.explain("SHORT")[0]["comparisons"] == []
    assert repeat.explain("B")[1]["rank"] == 2
    assert repeat.explain("B")[2]["status"] == "failed"
    assert repeat.explain("C")[2]["status"] == "blocked"
    assert repeat.explain("D")[1]["rank"] is None
    assert repeat.explain("SHORT")[0]["status"] == "unavailable"
    assert repeat.explain("SHORT")[1]["status"] == "blocked"
    assert repeat.explain("MISSING")[0]["reason"]
    assert repeat.explain("UNREQUESTED") == []
    assert plan.functions["custom"].__globals__["calls"] == 1


def test_explanation_aligns_crossing_and_lagged_inputs_at_each_native_close(research, tmp_path):
    for symbol, values in {"A": [6, 8, 11], "B": [6, 10, 11], "C": [8, 8, 11]}.items():
        _save(research, symbol, [9, 10, 99])
        _save(research, symbol, values, timeframe="15m", stamps=[_at(4, 14, 30), _at(4, 14, 45), _at(4, 15)])
    plan = _plan(tmp_path, """
        price = Alpha("price")
        s.filter(price.cross_above(Alpha("daily")) & ~(price.lag(2) >= 7))
    """, timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    options = dict(tickers=["A", "B", "C"], as_of=_at(4, 15, 15))
    result = research.screen(plan, **options)
    assert result.explain("A") == research.screen(plan, **options, incremental=False).explain("A")
    rule, = result.explain("A")
    assert rule["status"] == "passed"
    assert rule["inputs"] == {"daily": [9., 10.], "price": [6., 8., 11.]}
    assert rule["sources"]["daily"]["closed_at"] == _at(3, 21)
    assert rule["sources"]["price"]["closed_at"] == rule["closed_at"] == _at(4, 15, 15)
    assert "crosses above" in rule["condition"] and "not (price.lag(2)" in rule["condition"]
    assert rule["comparisons"] == [{"condition": "price crosses above daily", "passed": True},
                                   {"condition": "not (price.lag(2) >= 7.0)", "passed": True}]
    assert [c["passed"] for c in result.explain("B")[0]["comparisons"]] == [False, True]
    assert [c["passed"] for c in result.explain("C")[0]["comparisons"]] == [True, False]


@pytest.mark.parametrize("simulation", [False, True])
def test_track_compares_distinct_decisions_and_keeps_changes_between_closes(research, tmp_path, simulation):
    prices = {"ENTER": [8, 12], "EXIT": [13, 9], "IN": [12, 12], "OUT": [9, 9], "LOST": [15]}
    for ticker, series in prices.items():
        _save(research, ticker, series)
    _save(research, "READY", [17], stamps=[_at(3)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 10)')
    tickers = [*prices, "READY"]
    if simulation:
        simulator = Simulator(research)
        run = simulator.start(start=_at(2, 21), layer="raw", provider="yahoo")
        first = simulator.research(run).screen(plan, tickers=tickers)
        run = simulator.advance(run, 1, "day")
        second = simulator.research(run).screen(plan, tickers=tickers)
        repeat = simulator.research(simulator.advance(run, 1, "second")).screen(plan, tickers=tickers)
    else:
        first, second, repeat = [research.screen(plan, tickers=tickers, as_of=when)
                                 for when in (_at(2, 21), _at(3, 21), _at(3, 22))]
    baseline = track(None, first)
    assert set(baseline.changes["change"]) == {"baseline", "unavailable"}
    advanced = track(baseline, second)
    assert dict(advanced.changes.rows()) == {"ENTER": "entered", "EXIT": "exited", "IN": "still_matched",
                                             "OUT": "still_unmatched", "LOST": "unavailable",
                                             "READY": "newly_evaluable"}
    refreshed = track(advanced, repeat)
    assert refreshed.previous is first and refreshed.current is repeat and not refreshed.revised
    assert advanced.changes.equals(refreshed.changes)
    assert track(refreshed, first).previous is None
    assert track(advanced, replace(repeat, simulation_id="other")).previous is None
    assert track(advanced, replace(repeat, definition="edited")).previous is None


def test_revised_undisplayed_inputs_reset_baseline_at_same_close(research, tmp_path):
    source = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 11)')
    first = research.screen(plan, tickers=["ABC"], as_of=_at(2, 21))
    second = research.screen(plan, tickers=["ABC"], as_of=_at(3, 21))
    advanced = track(track(None, first), second)
    assert advanced.changes["change"].item() == "entered"
    new = research.pipeline.read_dataset(source.dataset_id).with_columns(pl.col("open", "high", "low", "close") + 1)
    research.pipeline.store.replace_raw(source.dataset_id, new, confirm=source.dataset_id)
    corrected = research.screen(plan, tickers=["ABC"], as_of=_at(3, 21))
    assert corrected.frame.equals(second.frame) and corrected.explain("ABC") != second.explain("ABC")
    revised = track(advanced, corrected)
    assert revised.previous is None and revised.revised
    assert revised.changes["change"].item() == "baseline"
    assert track(revised, corrected).revised


def test_discovery_does_not_count_added_and_removed_tickers_as_entries_and_exits(research, tmp_path):
    for symbol in ["A", "B", "C"]:
        _save(research, symbol, [11, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 10)')
    initial = research.screen(plan, tickers=["A", "B"], as_of=_at(2, 21))
    later = research.screen(plan, tickers=["B", "C"], as_of=_at(3, 21))
    assert dict(track(track(None, initial), later).changes.rows()) == {"B": "still_matched", "C": "baseline"}
