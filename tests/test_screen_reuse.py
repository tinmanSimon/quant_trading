"""V4 reuses numeric state while rules, active graphs and universes change."""

from datetime import timedelta

import pytest

from research import Research, load_screens
from research.simulation import Simulator
from test_screen_incremental import _check
from test_screen_library import ALPHAS, SCREENS, _catalog
from test_screening import _at, _save, research


def _check_plans(app, plans, *, tickers=("ABC",), **kwargs):
    results = (app.screen_many(plans, tickers=tickers, **kwargs) if len(plans) > 1
               else {plans[0].id: app.screen(plans[0], tickers=tickers, **kwargs)})
    for plan in plans:
        ref = app.screen(plan, tickers=tickers, incremental=False, **kwargs)
        _check(results[plan.id], ref)
        for ticker in tickers:
            assert results[plan.id].explain(ticker) == ref.explain(ticker)
    return results[plans[0].id]


@pytest.mark.parametrize("simulation", [False, True])
def test_edited_conditions_hidden_parents_and_activation_reuse_across_apis(research, tmp_path, simulation):
    _save(research, "ABC", [10, 12, 14, 16, 20], stamps=[_at(i) for i in (2, 3, 4, 5, 8)])
    catalog = _catalog(tmp_path, """
        a = screens.create("first")
        a.filter(Alpha("mean") > 12)
        a.show("mean")
        b = screens.create("second")
        b.filter(Alpha("spread") > 0)
        b.show("spread", "daily")
    """, """
        @alphas.custom("mean", "1d", 2, depends_on=["daily"])
        def mean(bars, inputs):
            return inputs["daily"].mean()

        @alphas.custom("spread", "1d", 2, depends_on=["mean"])
        def spread(bars, inputs):
            return inputs["mean"][-1] - inputs["mean"][0]
    """)
    options = dict(as_of=_at(4, 21))
    view = research
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=options["as_of"], layer="raw", provider="yahoo")
        view = sim.research(run)
    first = catalog.resolve("first")
    initial = _check_plans(view, [first], **options)
    assert initial.frame["matched"].item() and initial.stats["new_alpha_outputs"] == 5

    path = tmp_path / SCREENS
    path.write_text(path.read_text().replace('> 12', '> 20').replace('show("mean")', 'show("daily", "mean")'))
    edited = load_screens(ALPHAS, SCREENS, project_dir=tmp_path)
    first, second = edited.resolve("first"), edited.resolve("second")
    revised = _check_plans(view, [first], **options)
    assert not revised.frame["matched"].item() and revised.frame["daily"].item() == 14.
    assert revised.stats["new_alpha_outputs"] == revised.stats["loaded_bars"] == 0
    assert revised.stats["reused_rules"] == 0
    both = _check_plans(view, [first, second], **options)
    assert both.stats["new_alpha_outputs"] == both.stats["backfilled_alpha_outputs"] == 1
    assert both.stats["reused_alpha_outputs"] == 5
    assert both.stats["batched_windows"] + both.stats["scalar_windows"] == 1
    for subset in ([first], [second], [second, first]):
        kept = _check_plans(view, subset, **options)
        assert kept.stats["new_alpha_outputs"] == kept.stats["loaded_bars"] == 0

    if simulation:
        run = sim.advance(run, 1, "day")
        view = sim.research(run)
    forward = _check_plans(view, [first, second], as_of=_at(5, 21))
    assert forward.stats["new_alpha_outputs"] == 3 and forward.stats["loaded_bars"] == 1
    if simulation:
        view = sim.research(sim.advance(run, 3, "day"))
    dropped = _check_plans(view, [first], as_of=_at(8, 21))
    assert dropped.stats["new_alpha_outputs"] == 2 and dropped.stats["loaded_bars"] == 1


def test_renaming_and_changing_one_lookback_preserves_other_carries_on_restart(research, tmp_path):
    _save(research, "ABC", [100, 91, 82, 77, 102, 98], stamps=[_at(i) for i in (2, 3, 4, 5, 8, 9)])
    catalog = _catalog(tmp_path, """
        a = screens.create("initial")
        a.filter(Alpha("old") > 0)
        a.show("old", "rsi")
        b = screens.create("edited")
        b.filter(Alpha("renamed") > 0)
        b.show("renamed", "rsi", "long")
    """, """
        alphas.add("old", "sma", "1d", 2)
        alphas.add("renamed", "sma", "1d", 2)
        alphas.add("long", "sma", "1d", 3)
        alphas.add("rsi", "wilder_rsi", "1d", 2)
    """)
    initial, edited = catalog.resolve("initial"), catalog.resolve("edited")
    _check_plans(research, [initial], as_of=_at(5, 21))
    app = Research(tmp_path / "data", tmp_path / "runs")
    changed = _check_plans(app, [edited], as_of=_at(5, 21))
    assert changed.stats["restored_alphas"] == 2
    assert changed.stats["new_alpha_outputs"] == 2
    _check_plans(app, [initial], as_of=_at(5, 21))
    app = Research(tmp_path / "data", tmp_path / "runs")
    both = _check_plans(app, [initial, edited], as_of=_at(5, 21))
    assert both.stats["restored_alphas"] == 3
    assert both.stats["new_alpha_outputs"] == both.stats["cache_bytes_written"] == 0
    next_day = _check_plans(app, [initial], as_of=_at(8, 21))
    assert next_day.stats["new_alpha_outputs"] == 2 and next_day.stats["loaded_bars"] == 1
    longer = _check_plans(app, [edited], as_of=_at(9, 21))
    assert longer.stats["backfilled_alpha_outputs"] == 3 and longer.stats["new_alpha_outputs"] == 6


def test_deeper_lag_backfills_only_short_node_preserving_gapped_state(research, tmp_path):
    stamps = [_at(day, 14, 30) + timedelta(minutes=15 * i)
              for day in (2, 3, 4, 5) for i in range(26)]
    stamps.pop(39)
    _save(research, "ABC", [i % 19 + 10 for i in range(len(stamps))], timeframe="15m", stamps=stamps)
    catalog = _catalog(tmp_path, """
        for lag in (1, 25, 70):
            d = screens.create(f"lag{lag}", timeframe="15m")
            d.filter(Alpha("mean") > Alpha("mean").lag(lag))
            d.show("mean", "rsi")
    """, """
        alphas.add("mean", "sma", "15m", 3)
        alphas.add("rsi", "wilder_rsi", "15m", 8)
    """)
    _check_plans(research, [catalog.resolve("lag1")], as_of=_at(5, 20))
    within_tail = _check_plans(research, [catalog.resolve("lag25")], as_of=_at(5, 20))
    assert within_tail.stats["loaded_bars"] == within_tail.stats["new_alpha_outputs"] == 0
    deep = _check_plans(research, [catalog.resolve("lag70")], as_of=_at(5, 20))
    assert deep.stats["backfilled_alpha_outputs"] == deep.stats["replayed_alpha_outputs"] == 95
    assert deep.stats["new_alpha_outputs"] == 0
    assert deep.stats["reused_alpha_outputs"] == 83
    forward = _check_plans(research, [catalog.resolve("lag70")], as_of=_at(5, 21))
    assert forward.stats["new_alpha_outputs"] == 8 and forward.stats["loaded_bars"] == 4


def test_added_tickers_only_compute_missing_history_and_rank_eligible_universe(research, tmp_path):
    for name, price in (("A", 10), ("B", 15), ("C", 20)):
        _save(research, name, [price, price])
    plan = _catalog(tmp_path, 'screens.create("rank").filter(Alpha("daily").top_n(1))').resolve("rank")
    _check_plans(research, [plan], tickers=["A", "B"])
    broader = _check_plans(research, [plan], tickers=["A", "B", "C"])
    assert broader.stats["new_bars"] == broader.stats["loaded_bars"] == 2
    assert broader.stats["reused_alpha_outputs"] == 4
    assert broader.frame["matched"].to_list() == [False, False, True]
    narrower = _check_plans(research, [plan], tickers=["B"])
    assert narrower.stats["new_bars"] == narrower.stats["loaded_bars"] == 0
    assert narrower.frame["matched"].item()


def test_changed_custom_helpers_refresh_descendants_and_keep_native_parent(research, tmp_path):
    _save(research, "ABC", [10, 11, 12, 13])
    helper = tmp_path / "private_strategies" / "scale.py"
    helper.parent.mkdir()
    helper.write_text("factor = 2")
    catalog = _catalog(tmp_path, """
        a = screens.create("first")
        a.filter(Alpha("total") > 75)
        a.show("total")
    """, """
        from ..scale import factor
        @alphas.custom("scaled", "1d", 1, depends_on=["daily"])
        def scaled(bars, inputs):
            return inputs["daily"][-1] * factor

        @alphas.series("total", "1d", warmup=1, depends_on=["scaled"])
        def total(bars, inputs):
            return inputs["scaled"].cum_sum()
    """)
    prior = _check_plans(research, [catalog.resolve("first")], as_of=_at(4, 21))
    assert prior.frame["total"].item() == 66
    app = Research(tmp_path / "data", tmp_path / "runs")
    helper.write_text("factor = 3")
    edited = load_screens(ALPHAS, SCREENS, project_dir=tmp_path).resolve("first")
    result = _check_plans(app, [edited], as_of=_at(4, 21))
    assert result.frame["total"].item() == 99
    assert result.stats["restored_alphas"] == 1
    assert result.stats["new_alpha_outputs"] == 6 and result.stats["reused_alpha_outputs"] == 3
    app = Research(tmp_path / "data", tmp_path / "runs")
    later = _check_plans(app, [edited], as_of=_at(5, 21))
    assert later.stats["restored_alphas"] == 3 and later.stats["loaded_bars"] == 1
    assert later.stats["replayed_alpha_outputs"] == 3 and later.stats["fallbacks"] == ["total"]


def test_native_phase_survives_dropping_and_reactivating_windows_after_gaps(research, tmp_path):
    stamps = [_at(4, 14, 30) + timedelta(minutes=15 * i) for i in range(26)]
    stamps.pop(4)
    _save(research, "ABC", [i % 7 + 10 for i in range(len(stamps))], timeframe="15m", stamps=stamps)
    catalog = _catalog(tmp_path, """
        s.filter(Alpha("base") > 0)
        s.show("base")
        v = screens.create("vol", timeframe="15m")
        v.filter(Alpha("vol") > 0)
        v.show("vol", "spread")
    """, """
        alphas.add("base", "sma", "15m", 3)
        alphas.add("vol", "volatility", "15m", 4)
        @alphas.custom("spread", "15m", 3, depends_on=["base"])
        def spread(bars, inputs):
            return inputs["base"][-1] - inputs["base"][0]
    """)
    a, b = catalog.resolve("screen"), catalog.resolve("vol")
    _check_plans(research, [a], as_of=stamps[14])
    _check_plans(research, [a, b], as_of=stamps[14])
    _check_plans(research, [a], as_of=stamps[14])
    app = Research(tmp_path / "data", tmp_path / "runs")
    restored = _check_plans(app, [b, a], as_of=stamps[16])
    assert restored.stats["restored_alphas"] == 3
    assert restored.stats["new_alpha_outputs"] == 6 and restored.stats["loaded_bars"] == 2
    _check_plans(app, [a], as_of=stamps[18])
    app = Research(tmp_path / "data", tmp_path / "runs")
    reactivated = _check_plans(app, [a, b], as_of=stamps[20])
    assert reactivated.stats["restored_alphas"] == 1
    assert reactivated.stats["backfilled_alpha_outputs"] > 0
    _check_plans(app, [a, b], as_of=stamps[23])


def test_new_full_series_replaying_its_own_backfill_counts_no_negative_reuse(research, tmp_path):
    _save(research, "ABC", [10, 11, 12, 13])
    catalog = _catalog(tmp_path, """
        screens.create("first").filter(Alpha("daily") > 0)
        screens.create("second").filter(Alpha("total") > 0)
    """, """
        @alphas.series("total", "1d", warmup=1)
        def total(bars):
            return bars["close"].cum_sum()
    """)
    _check_plans(research, [catalog.resolve("first")], as_of=_at(4, 21))
    changed = _check_plans(research, [catalog.resolve("second")], as_of=_at(5, 21))
    assert changed.stats["new_alpha_outputs"] == 4
    assert changed.stats["reused_alpha_outputs"] == 0
    assert changed.stats["replayed_alpha_outputs"] == 3
