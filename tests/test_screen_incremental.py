"""Check incremental screening through the public API against fresh V1 decisions."""

from datetime import timedelta

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from data_pipeline import DataRequest, FetchResult
from data_pipeline.processing import ScalePrices
from research import ResearchError, load_screens
from research.simulation import Simulator
from test_screening import _at, _plan, _save, research


def _check(actual, reference):
    assert actual.simulation_id == reference.simulation_id
    assert actual.screen_id == reference.screen_id
    assert actual.closed_at == reference.closed_at
    assert actual.feed_closes == reference.feed_closes
    assert_frame_equal(actual.frame, reference.frame, check_exact=True)


def _compare(app, plan, *, tickers=("ABC",), **kwargs):
    current = app.screen(plan, tickers=tickers, **kwargs)
    full = app.screen(plan, tickers=tickers, incremental=False, **kwargs)
    if kwargs.get("as_of") is not None or current.simulation_id:
        assert current.as_of == full.as_of
    _check(current, full)
    return current


@pytest.mark.parametrize("simulation", [False, True])
def test_custom_windows_only_run_on_new_native_bars_including_the_daily_close(research, tmp_path, simulation):
    _save(research, "ABC", [10, 11, 12])
    _save(research, "ABC", [11, 14, 15, 13], timeframe="15m",
          stamps=[_at(4, 20, minute) for minute in (0, 15, 30, 45)])
    calls = tmp_path / "calls"
    plan = _plan(tmp_path, """
        daily = s.filter(Alpha("daily_mean") > 0)
        s.filter(Alpha("spread") > 0, requires=[daily])
        s.show("daily_mean", "spread")
    """, timeframe="15m", alphas=f"""
        from pathlib import Path
        def log(name, bars):
            with Path({str(calls)!r}).open("a") as out:
                print(name, bars["timestamp"][-1].isoformat(), file=out)

        @alphas.custom("daily_mean", "1d", 2)
        def mean(bars):
            log("daily", bars)
            return bars["close"].mean()

        alphas.add("price", "close", "15m")
        @alphas.custom("spread", "15m", 2, depends_on=["price"])
        def spread(bars, inputs):
            log("intraday", bars)
            return inputs["price"][-1] - inputs["price"][0]
    """)
    first = _at(4, 20, 30)
    if simulation:
        simulator = Simulator(research)
        run = simulator.start(start=first, layer="raw", provider="yahoo")
    for offset, new, reused, expected in [
        (0, 4, 0, [("daily", _at(3)), ("intraday", _at(4, 20, 15))]),
        (1, 0, 4, []),
        (15, 1, 4, [("intraday", _at(4, 20, 30))]),
        (30, 2, 5, [("daily", _at(4)), ("intraday", _at(4, 20, 45))]),
    ]:
        when = first + timedelta(minutes=offset)
        if simulation:
            if when > run.now:
                run = simulator.advance(run, int((when - run.now).total_seconds()), "second")
            current = simulator.research(run)
        else:
            current = research
        options = dict(tickers=["ABC"], as_of=None if simulation else when)
        calls.write_text("")
        latest = current.screen(plan, **options)
        assert sorted(calls.read_text().splitlines()) == [f"{name} {stamp.isoformat()}" for name, stamp in expected]
        assert latest.as_of == when
        assert latest.stats["new_bars"] == new and latest.stats["reused_bars"] == reused
        _check(latest, current.screen(plan, incremental=False, **options))


@pytest.mark.parametrize("merged", [False, True])
def test_latest_local_data_reuses_a_verified_prefix_after_ingestion_or_merge(research, tmp_path, merged):
    old = _save(research, "ABC", [11, 10])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily").cross_above(Alpha("mean")))
        s.show("daily", "mean")
    """, alphas='alphas.add("mean", "sma", "1d", 2)')
    before = _compare(research, plan)
    assert before.closed_at == _at(3, 21)
    assert _compare(research, plan).stats["new_bars"] == 0
    if merged:
        extra = pl.DataFrame({"timestamp": [_at(4)], "symbol": "ABC", "volume": 100.,
                              **dict.fromkeys(("open", "high", "low", "close"), [12.])})
        request = DataRequest("ABC", _at(2), _at(5), "1d", "yahoo")
        tail = DataRequest("ABC", _at(4), _at(5), "1d", "yahoo")
        research.pipeline.store.merge_raw(request, [(tail, FetchResult(extra))], supersedes=[old.dataset_id])
    else:
        _save(research, "ABC", [12], stamps=[_at(4)])
    after = _compare(research, plan)
    assert after.closed_at == _at(4, 21) and after.frame["matched"].item()
    assert after.stats["new_bars"] == 1 and after.stats["reused_bars"] == 2


def test_rewind_then_correction_to_prior_prices_cannot_reuse_later_values(research, tmp_path):
    source = _save(research, "ABC", [10, 12, 14, 100])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("mean")
    """, alphas='alphas.add("mean", "sma", "1d", 3)')
    _compare(research, plan, as_of=_at(5, 21))
    earlier = _compare(research, plan, as_of=_at(4, 21))
    assert earlier.frame.select("matched", "mean").row(0) == (True, 12.)
    previous = research.pipeline.read_dataset(source.dataset_id)
    changed = previous.with_columns(
        pl.when(pl.col("timestamp") == _at(2)).then(40.).otherwise(pl.col(c)).alias(c)
        for c in ("open", "high", "low", "close"))
    research.pipeline.store.replace_raw(source.dataset_id, changed, confirm=source.dataset_id)
    revised = _compare(research, plan, as_of=_at(4, 21))
    assert revised.frame.select("matched", "mean").row(0) == (False, 22.)


def test_rank_reassesses_entire_eligible_universe_when_current_bars_are_missing(research, tmp_path):
    _save(research, "A", [15, 16, 20, 21], stamps=[_at(i) for i in (2, 3, 5, 8)])
    _save(research, "B", [10, 11, 12, 13, 14], stamps=[_at(i) for i in (2, 3, 4, 5, 8)])
    plan = _plan(tmp_path, """
        gate = s.filter(Alpha("daily") > Alpha("mean"))
        s.filter(Alpha("daily").top_n(1), requires=[gate])
        s.show("mean")
    """, alphas='alphas.add("mean", "sma", "1d", 2)')
    for day, expected in [(3, [True, False]), (4, [None, True]), (5, [None, True]), (8, [True, False])]:
        result = _compare(research, plan, tickers=["B", "A"], as_of=_at(day, 21))
        assert result.frame["matched"].to_list() == expected
    subset = _compare(research, plan, tickers=["B"], as_of=_at(8, 21))
    assert subset.frame.select("ticker", "matched").row(0) == ("B", True)


def test_reloaded_files_keep_unchanged_state_and_invalidate_edited_rules_and_alphas(research, tmp_path):
    _save(research, "ABC", [10, 14])
    plan = _plan(tmp_path, """
        s.filter(Alpha("value") > 11)
        s.show("value")
    """, alphas='alphas.add("value", "sma", "1d", 2)')

    def reload_plan():
        return load_screens("examples/alphas.py", "examples/screens.py", project_dir=tmp_path).resolve("sample")

    assert _compare(research, plan).frame["matched"].item()
    assert _compare(research, reload_plan()).stats["new_bars"] == 0
    rules = tmp_path / "examples/screens.py"
    rules.write_text(rules.read_text().replace("> 11", "> 13"))
    assert not _compare(research, reload_plan()).frame["matched"].item()
    alphas = tmp_path / "examples/alphas.py"
    alphas.write_text(alphas.read_text().replace('"sma", "1d", 2', '"close", "1d"'))
    assert _compare(research, reload_plan()).frame.select("matched", "value").row(0) == (True, 14.)


def test_active_replacement_and_new_simulation_do_not_contaminate_the_pinned_run(research, tmp_path):
    source = _save(research, "ABC", [10, 11, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 50)
        s.show("daily")
    """)
    simulator = Simulator(research)
    run = simulator.start(start=_at(3, 21), layer="raw", provider="yahoo")
    assert _compare(simulator.research(run), plan).frame["daily"].item() == 11.
    current = research.pipeline.read_dataset(source.dataset_id)
    replacement = current.with_columns(pl.col("open", "high", "low", "close") + 100)
    research.pipeline.store.replace_raw(source.dataset_id, replacement, confirm=source.dataset_id)
    assert _compare(research, plan, as_of=_at(4, 21)).frame["daily"].item() == 112.
    # A cached normal screen at the future cutoff must never bypass the simulation guard.
    with pytest.raises(ResearchError, match="simulation clock"):
        simulator.research(run).screen(plan, tickers=["ABC"], as_of=_at(4, 21))
    advanced = simulator.advance(run, 1, "day")
    assert _compare(simulator.research(advanced), plan).frame["daily"].item() == 12.
    restarted = simulator.start(start=_at(3, 21), layer="raw", provider="yahoo")
    assert _compare(simulator.research(restarted), plan).frame["daily"].item() == 111.


def test_processed_visibility_and_switching_pipelines(research, tmp_path):
    raw = _save(research, "ABC", [10, 11, 12])
    p1, p2 = [research.pipeline.process(raw.dataset_id, processors=[ScalePrices(scale)]).pipeline_id
              for scale in (2, 3)]
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("daily").lag())
        s.show("daily")
    """)
    for pipeline_id, value in [(p1, 22.), (p2, 33.)]:
        options = dict(layer="processed", pipeline_ids={"1d": pipeline_id})
        assert _compare(research, plan, as_of=_at(3, 21), **options).frame["daily"].item() == value
        next_day = _compare(research, plan, as_of=_at(4, 21), **options)
        assert next_day.stats["new_bars"] == 1
        assert next_day.frame["daily"].item() == value / 11 * 12


def test_multi_bar_jump_includes_every_intervening_input_for_derived_history(research, tmp_path):
    stamps = [_at(4, 14, 30) + timedelta(minutes=15 * i) for i in range(12)]
    _save(research, "ABC", [10, 13, 9, 15, 16, 11, 12, 10, 11, 14, 13, 15],
          timeframe="15m", stamps=stamps)
    plan = _plan(tmp_path, """
        s.filter(Alpha("mean") > Alpha("mean").lag(3))
        s.show("rsi", "mean")
    """, timeframe="15m", alphas="""
        alphas.add("rsi", "wilder_rsi", "15m", 3)
        @alphas.custom("mean", "15m", 2, depends_on=["rsi"])
        def mean(bars, inputs):
            return inputs["rsi"].mean()
    """)
    initial = _compare(research, plan, as_of=stamps[4])
    assert initial.frame["matched"].item() is None
    latest = _compare(research, plan, as_of=stamps[-1] + timedelta(minutes=15))
    assert latest.frame["matched"].item() is not None
    assert latest.stats["new_bars"] == 8 and latest.stats["reused_bars"] == 4


def test_slow_ranking_is_reused_until_fast_bar_eligibility_changes(research, tmp_path):
    _save(research, "A", [10])
    _save(research, "B", [20])
    stamps = [_at(3, 14, 30) + timedelta(minutes=15 * i) for i in range(3)]
    _save(research, "A", [1, 2, 3], stamps=stamps, timeframe="15m")
    _save(research, "B", [1, 2], stamps=stamps[:2], timeframe="15m")
    plan = _plan(tmp_path, """
        @s.filter(timeframe="1d", alphas=["daily"])
        def leader(ctx):
            return ctx.top_n("daily", 1)
    """, timeframe="15m")
    options = dict(tickers=["A", "B"])
    first = _compare(research, plan, as_of=_at(3, 14, 45), **options)
    assert first.frame["matched"].to_list() == [False, True]
    second = _compare(research, plan, as_of=_at(3, 15), **options)
    assert second.stats["reused_rules"] == 1
    assert second.frame["matched"].to_list() == [False, True]
    third = _compare(research, plan, as_of=_at(3, 15, 15), **options)
    assert third.stats["reused_rules"] == 0
    assert third.frame["matched"].to_list() == [True, None]


def test_same_bar_refresh_preserves_verified_adjustment_recipe_for_next_advance(research, tmp_path, monkeypatch):
    from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
    from data_pipeline.processing import ProcessorRegistry
    from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions

    provider = "verified-import"
    raw = _save(research, "ABC", [10, 11, 12], provider=provider)
    coverage = ActionCoverage("ABC", _at(1).date(), _at(5).date(), source_basis="unadjusted", security_id="A")
    actions = ActionSnapshot("test", _at(5).date(), _at(6), (coverage,), ())
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(actions)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    options = dict(tickers=["ABC"], provider=provider, layer="processed", research_mode="adjusted_price",
                   pipeline_ids={"1d": output.pipeline_id})
    assert research.screen(plan, as_of=_at(3, 21), **options).frame["matched"].item()
    load = ProcessorRegistry.load
    calls = []

    def spy(self, text):
        calls.append(text)
        return load(self, text)

    monkeypatch.setattr(ProcessorRegistry, "load", spy)
    assert research.screen(plan, as_of=_at(3, 22), **options).stats["new_bars"] == 0
    assert research.screen(plan, as_of=_at(4, 21), **options).stats["new_bars"] == 1
    assert not calls


def test_unknown_diagnostics_survive_healthy_tickers_hitting_the_cache(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 10)')
    for day in (3, 3, 4):
        result = _compare(research, plan, tickers=["ABC", "MISSING"], as_of=_at(day, 21))
        assert result.frame["matched"].to_list() == [True, None]


def test_overnight_advance_preserves_slow_inputs_until_their_first_new_close(research, tmp_path):
    _save(research, "ABC", [10, 12, 14], stamps=[_at(3, 20, 45), _at(4, 14, 30), _at(4, 15, 15)],
          timeframe="15m")
    _save(research, "ABC", [20, 21], stamps=[_at(3, 20, 30), _at(4, 14, 30)], timeframe="1h")
    plan = _plan(tmp_path, """
        s.filter(Alpha("hour") > Alpha("hour").lag())
        s.show("hour")
    """, timeframe="15m", alphas='alphas.add("hour", "close", "1h")')
    _compare(research, plan, as_of=_at(3, 21))
    opening = _compare(research, plan, as_of=_at(4, 14, 45))
    assert opening.frame["matched"].item() is None
    latest = _compare(research, plan, as_of=_at(4, 15, 30))
    assert latest.frame["matched"].item() is True
    assert latest.stats["reused_bars"] == 3


def test_failed_screen_never_publishes_partial_state(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    plan = _plan(tmp_path, """
        @s.filter(alphas=["daily"])
        def valid(ctx):
            if ctx.universe["ABC"]["daily"] == 11:
                raise RuntimeError("Bad filter")
            return list(ctx.universe)
    """)
    _compare(research, plan, as_of=_at(2, 21))
    with pytest.raises(ValueError, match="Bad filter"):
        research.screen(plan, tickers=["ABC"], as_of=_at(3, 21))
    latest = _compare(research, plan, as_of=_at(4, 21))
    assert latest.stats["reused_bars"] == 1 and latest.stats["new_bars"] == 2


def test_full_series_fallback_is_visible_and_never_used_for_the_unchanged_close(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("total") > 0)
        s.show("total")
    """, alphas="""
        @alphas.series("total", "1d", warmup=1)
        def total(bars):
            return bars["close"].cum_sum()
    """)
    _compare(research, plan, as_of=_at(3, 21))
    assert not _compare(research, plan, as_of=_at(3, 22)).stats["fallbacks"]
    latest = _compare(research, plan, as_of=_at(4, 21))
    assert latest.frame["total"].item() == 33.
    assert latest.stats["fallbacks"] == ["total"]
    assert latest.stats["replayed_alpha_outputs"] == 2
    assert latest.stats["new_alpha_outputs"] == 1
    assert latest.stats["reused_alpha_outputs"] == 0
    repeat = _compare(research, plan, as_of=_at(4, 22)).stats
    assert repeat["replayed_alpha_outputs"] == repeat["new_alpha_outputs"] == 0
    assert repeat["reused_alpha_outputs"] == 3


@pytest.mark.parametrize("simulation", [False, True])
def test_adaptive_dispatch_counts_ready_windows_not_warmup_or_history(research, tmp_path, simulation):
    stamps = [_at(4, 14, 30) + timedelta(minutes=15 * i) for i in range(26)]
    _save(research, "ABC", list(range(10, 36)), stamps=stamps, timeframe="15m")
    plan = _plan(tmp_path, """
        s.filter(Alpha("mean") > 0)
        s.show("mean", "latest", "complex")
    """, timeframe="15m", alphas="""
        @alphas.custom("mean", "15m", 4)
        def mean(bars):
            return bars["close"].mean()

        @alphas.custom("latest", "15m", 1, depends_on=["mean"])
        def latest(bars, inputs):
            return inputs["mean"][-1]

        @alphas.custom("complex", "15m", 2)
        def complex_window(bars):
            return max(bars["close"].to_list())
    """)
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=stamps[20], layer="raw", provider="yahoo")
    # 20 observations yield 17 means, 17 projections and 19 Python results.
    # Only the projection still batches when a single additional bar arrives.
    for stop, batched, individual, reused in [(20, 34, 19, 0), (20, 0, 0, 53),
                                              (21, 1, 2, 53), (25, 4, 8, 56)]:
        if simulation:
            if run.now < stamps[stop]:
                run = sim.advance(run, int((stamps[stop] - run.now).total_seconds()), "second")
            view = sim.research(run)
        else:
            view = research
        result = _compare(view, plan, as_of=None if simulation else stamps[stop])
        stats = result.stats
        assert stats["batched_windows"] == batched
        assert stats["scalar_windows"] == individual
        assert stats["new_alpha_outputs"] == batched + individual
        assert stats["reused_alpha_outputs"] == reused
        assert stats["replayed_alpha_outputs"] == 0 and not stats["fallbacks"]
        assert all(stats[key] >= 0 for key in ("alpha_seconds", "filter_seconds", "data_seconds"))
