"""Screen real local bars through public file definitions and the simulation clock."""

from datetime import UTC, datetime, timedelta
from textwrap import dedent

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.processing import ScalePrices
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research, ResearchError, load_screens
from research.simulation import Simulator


def _at(day, hour=0, minute=0):
    return datetime(2024, 1, day, hour, minute, tzinfo=UTC)


@pytest.fixture
def research(tmp_path):
    return Research(tmp_path / "data", tmp_path / "runs")


def _save(research, ticker, prices, *, stamps=None, timeframe="1d", provider="yahoo"):
    stamps = stamps or [_at(i) for i in range(2, 2 + len(prices))]
    frame = pl.DataFrame({"timestamp": stamps, "symbol": ticker, "volume": 100.,
                          **dict.fromkeys(("open", "high", "low", "close"), prices)})
    request = DataRequest(ticker, stamps[0], stamps[-1] + timedelta(days=1), timeframe, provider)
    return research.pipeline.ingest_frame(request, frame).raw


def _plan(tmp_path, filters, *, timeframe="1d", alphas=""):
    folder = tmp_path / "examples"
    folder.mkdir()
    (folder / "alphas.py").write_text(
        'from research import AlphaLibrary\nalphas = AlphaLibrary()\n'
        'alphas.add("daily", "close", "1d")\n' + dedent(alphas))
    (folder / "screens.py").write_text(
        'from research import Alpha, ScreenLibrary\nscreens = ScreenLibrary()\n'
        f's = screens.create("sample", timeframe="{timeframe}")\n' + dedent(filters))
    return load_screens("examples/alphas.py", "examples/screens.py", project_dir=tmp_path).resolve("sample")


def test_default_screen_uses_latest_local_regular_close(research, tmp_path):
    _save(research, "ABC", [10, 12, 900], timeframe="15m",
          stamps=[_at(4, 20, 30), _at(4, 20, 45), _at(4, 21)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("price") < 20)
        s.show("price")
    """, timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    result = research.screen(plan, tickers=["ABC"])
    assert result.closed_at == _at(4, 21)
    assert result.frame.select("matched", "price").row(0) == (True, 12.)


@pytest.mark.parametrize("oldest,matched", [(10, True), (8, False)])
def test_derived_alpha_shared_between_cross_filter_and_output_sees_only_completed_bars(
        research, tmp_path, oldest, matched):
    _save(research, "ABC", [oldest, 10, 12, 900])
    plan = _plan(tmp_path, """
        s.filter(Alpha("spread").cross_above(0))
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("daily", "mean", "spread")
    """, alphas="""
        alphas.add("unused", "close", "1m")
        alphas.add("mean", "sma", "1d", 2)
        calls = 0

        @alphas.series("spread", "1d", warmup=1, depends_on=["daily", "mean"])
        def spread(bars, inputs):
            global calls
            calls += 1
            assert calls == 1
            assert bars["close"].max() == 12
            return inputs["daily"] - inputs["mean"]
    """)
    result = research.screen(plan, tickers=["ABC"], provider="yahoo", as_of=_at(4, 21))
    assert result.simulation_id is None and result.as_of == _at(4, 21)
    assert result.frame.select("ticker", "matched", "daily", "mean", "spread").rows() == [
        ("ABC", matched, 12., 11., 1.)]


def _mixed_feeds(research, tmp_path, *, intraday_scale=2):
    daily = _save(research, "ABC", [8, 10, 99])
    intraday = _save(research, "ABC", [5, 12, 500], timeframe="15m",
                     stamps=[_at(4, 14, 30), _at(4, 14, 45), _at(4, 15)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily").cross_above(18) & Alpha("price").cross_above(Alpha("daily")))
        s.show("daily", "price")
    """, timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    pipelines = {
        "1d": research.pipeline.process(daily.dataset_id, processors=[ScalePrices(2)]).pipeline_id,
        "15m": research.pipeline.process(intraday.dataset_id, processors=[ScalePrices(intraday_scale)]).pipeline_id,
    }
    return plan, pipelines


@pytest.mark.parametrize("simulation", [False, True])
def test_two_processed_clocks_use_only_the_latest_completed_bar_on_each_feed(research, tmp_path, simulation):
    plan, pipelines = _mixed_feeds(research, tmp_path)
    when = _at(4, 15, 5)
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=when, layer="processed", provider="yahoo", pipelines=pipelines)
        research = sim.research(run)
    result = research.screen(plan, tickers=["ABC"], provider="yahoo", layer="processed",
                             pipeline_ids=pipelines, as_of=when)
    # The daily crossing compares Jan 2 to Jan 3. Jan 4 closes several hours later.
    assert result.closed_at == _at(4, 15)
    assert result.feed_closes == {"1d": _at(3, 21), "15m": _at(4, 15)}
    assert result.frame.select("matched", "daily", "price").rows() == [(True, 20., 24.)]


def test_mixed_timeframes_cannot_compare_different_price_units(research, tmp_path):
    plan, pipelines = _mixed_feeds(research, tmp_path, intraday_scale=3)
    with pytest.raises(ResearchError, match="incompatible|transformations"):
        research.screen(plan, tickers=["ABC"], provider="yahoo", layer="processed",
                        pipeline_ids=pipelines, as_of=_at(4, 15, 5))


@pytest.mark.parametrize("ranking,winners", [
    ("top_n(1)", {"A"}),
    ('percentile(0.5, prefer="lower")', {"B", "C"}),
])
def test_rank_only_eligible_symbols_with_ready_history(research, tmp_path, ranking, winners):
    for ticker, prices in {"A": [10, 13], "B": [10, 12], "C": [10, 11],
                           "BLOCKED": [100, 90], "SHORT": [200]}.items():
        _save(research, ticker, prices, stamps=[_at(3)] if ticker == "SHORT" else None)
    plan = _plan(tmp_path, f"""
        value = Alpha("daily")
        gate = s.filter(value > value.lag(), id="rising")
        s.filter(value.{ranking}, requires=[gate])
        s.show("daily")
    """)
    result = research.screen(plan, tickers=["SHORT", "BLOCKED", "C", "A", "B"],
                             provider="yahoo", as_of=_at(3, 21))
    matches = dict(result.frame.select("ticker", "matched").rows())
    assert matches == {"A": "A" in winners, "B": "B" in winners, "C": "C" in winners,
                       "BLOCKED": False, "SHORT": None}


@pytest.mark.parametrize("callback", [False, True])
def test_missing_primary_bars_cannot_take_a_daily_ranking_slot(research, tmp_path, callback):
    _save(research, "ABSENT", [99])
    _save(research, "STALE", [90])
    _save(research, "STALE", [8], timeframe="15m", stamps=[_at(3, 14, 30)])
    _save(research, "READY", [20])
    _save(research, "READY", [10], timeframe="15m", stamps=[_at(3, 14, 45)])
    filters = """
        @s.filter(timeframe="1d", alphas=["daily"])
        def leader(ctx):
            return ctx.top_n("daily", 1)
    """ if callback else 's.filter(Alpha("daily").top_n(1))'
    plan = _plan(tmp_path, filters, timeframe="15m")
    frame = research.screen(plan, tickers=["ABSENT", "STALE", "READY"], as_of=_at(3, 15)).frame
    assert dict(frame.select("ticker", "matched").rows()) == {"ABSENT": None, "STALE": None, "READY": True}


def test_missing_stale_short_and_null_inputs_remain_unknown_under_negation(research, tmp_path):
    _save(research, "PASS", [10, 11, 12])
    _save(research, "FAIL", [10, 11, 9])
    _save(research, "STALE", [10, 11])
    _save(research, "SHORT", [20], stamps=[_at(4)])
    _save(research, "EMPTY", [10, 11, 13])
    plan = _plan(tmp_path, """
        s.filter(~(Alpha("valid") <= Alpha("valid").lag()))
        s.show("valid")
    """, alphas="""
        @alphas.custom("valid", "1d", 1)
        def valid(bars):
            price = bars["close"][-1]
            return None if price == 13 else price
    """)
    absent = {"MISSING", "STALE", "SHORT", "EMPTY"}
    frame = research.screen(plan, tickers=["PASS", "FAIL", *sorted(absent)],
                            provider="yahoo", as_of=_at(4, 21)).frame
    assert frame.schema["matched"] == pl.Boolean and frame.schema["reason"] == pl.String
    assert frame.height == 6
    assert dict(frame.select("ticker", "matched").rows()) == {"PASS": True, "FAIL": False, **dict.fromkeys(absent)}
    for row in frame.filter(pl.col("matched").is_null()).iter_rows(named=True):
        assert row["reason"].strip()


def test_callback_receives_native_histories_and_only_eligible_tickers(research, tmp_path):
    _save(research, "A", [10, 12])
    _save(research, "B", [10, 14])
    _save(research, "C", [25, 20])
    plan = _plan(tmp_path, """
        @s.filter(timeframe="1d", alphas=["daily"], history=2)
        def rising(ctx):
            return [t for t, row in ctx.universe.items() if row["daily"] > ctx.history(t, "daily", 2)[0]]

        @s.filter(timeframe="1d", alphas=["daily"], requires=[rising])
        def winner(ctx):
            assert set(ctx.universe) == {"A", "B"}
            return ctx.top_n("daily", 1)
    """)
    result = research.screen(plan, tickers=["A", "B", "C"], provider="yahoo", as_of=_at(3, 21))
    assert dict(result.frame.select("ticker", "matched").rows()) == {"A": False, "B": True, "C": False}


def test_early_close_completes_the_shortened_hour_at_the_exchange_bell(research, tmp_path):
    bell = datetime(2024, 7, 3, 17, tzinfo=UTC)
    _save(research, "ABC", [10, 12], timeframe="1h",
          stamps=[bell - timedelta(minutes=90), bell - timedelta(minutes=30)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("hourly") > 11)
        s.show("hourly")
    """, timeframe="1h", alphas='alphas.add("hourly", "close", "1h")')
    for when, expected in [(bell - timedelta(seconds=1), (False, 10.)), (bell, (True, 12.))]:
        result = research.screen(plan, tickers=["ABC"], provider="yahoo", as_of=when)
        assert result.frame.select("matched", "hourly").row(0) == expected


def test_simulation_uses_pinned_revisions_universe_and_clock(research, tmp_path):
    source = _save(research, "ABC", [10, 12, 99])
    _save(research, "OUTSIDE", [10, 30, 50])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 50)
        s.show("daily")
    """)
    sim = Simulator(research)
    run = sim.start(start=_at(4, 21) - timedelta(seconds=1), tickers=["ABC"], layer="raw", provider="yahoo")
    scoped = sim.research(run)
    original = research.pipeline.read_dataset(source.dataset_id)
    changed = original.with_columns(pl.col("open", "high", "low", "close") + 100)
    research.pipeline.store.replace_raw(source.dataset_id, changed, confirm=source.dataset_id)
    opts = dict(tickers=["ABC"], provider="yahoo")
    assert research.screen(plan, **opts, as_of=run.now).frame["daily"].item() == 112
    before = scoped.screen(plan, **opts)
    assert before.simulation_id == run.run_id and before.as_of == run.now
    assert before.frame.select("matched", "daily").row(0) == (False, 12.)
    with pytest.raises(ResearchError, match="simulation clock"):
        scoped.screen(plan, **opts, as_of=_at(4, 21))
    with pytest.raises(ResearchError, match="outside"):
        scoped.screen(plan, tickers=["OUTSIDE"], provider="yahoo")
    advanced = sim.research(sim.advance(run, 1, "second"))
    assert advanced.screen(plan, **opts).frame.select("matched", "daily").row(0) == (True, 99.)


def test_adjusted_simulation_removes_future_split_from_screen_prices(research, tmp_path):
    provider = "verified-import"
    raw = _save(research, "ABC", [100, 102, 104, 52], provider=provider)
    snapshot = ActionSnapshot(
        "test", _at(31).date(), _at(31),
        (ActionCoverage("ABC", _at(1).date(), _at(31).date(), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("later", "ABC", "forward_split", _at(5, 5), share_ratio=2., security_id="A"),))
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 80)
        s.show("daily")
    """)
    opts = dict(tickers=["ABC"], layer="processed", provider=provider, pipeline_ids={"1d": output.pipeline_id})
    sim = Simulator(research)
    run = sim.start(start=_at(4, 21), layer="processed", provider=provider)
    scoped = sim.research(run)
    strict = scoped.screen(plan, **opts)
    assert strict.frame["matched"].item() is None
    assert "Adjusted-price" in strict.frame["reason"].item()
    normal = research.screen(plan, **opts, as_of=run.now, research_mode="adjusted_price")
    replay = scoped.screen(plan, tickers=["ABC"], pipeline_ids=opts["pipeline_ids"], research_mode="adjusted_price")
    assert normal.frame.select("matched", "daily").row(0) == (False, 52.)
    assert replay.frame.select("matched", "daily").row(0) == (True, 104.)


def test_normal_cutoff_must_be_timezone_aware_and_not_in_the_future(research, tmp_path):
    _save(research, "ABC", [10])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    for invalid, message in [(datetime(2024, 1, 3), "timezone-aware"),
                             (datetime.now(UTC) + timedelta(days=1), "future")]:
        with pytest.raises(ResearchError, match=message):
            research.screen(plan, tickers=["ABC"], provider="yahoo", as_of=invalid)


def test_ready_again_only_after_new_consecutive_observations_and_display_only_inputs_do_not_gate(research, tmp_path):
    _save(research, "ABC", [10, 12, 14], stamps=[_at(2), _at(4), _at(5)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("mean", "longer")
    """, alphas="""
        alphas.add("mean", "sma", "1d", 2)
        alphas.add("longer", "sma", "1d", 3)
    """)
    opts = dict(tickers=["ABC"])
    before = research.screen(plan, **opts, as_of=_at(2, 20, 59))
    assert before.closed_at is None and before.frame["matched"].item() is None
    gap = research.screen(plan, **opts, as_of=_at(4, 21))
    assert gap.frame.select("matched", "mean").row(0) == (None, None)
    ready = research.screen(plan, **opts, as_of=_at(5, 21))
    assert ready.frame.select("matched", "mean", "longer").row(0) == (True, 13., None)


def test_refresh_validates_revisions_even_when_the_clock_and_screen_are_unchanged(research, tmp_path):
    source = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 15)
        s.show("daily")
    """)
    opts = dict(tickers=["ABC"], as_of=_at(3, 21))
    initial = research.screen(plan, **opts)
    assert initial.frame.equals(research.screen(plan, **opts).frame)
    assert initial.frame.select("matched", "daily").row(0) == (False, 12.)
    changed = research.pipeline.read_dataset(source.dataset_id).with_columns(pl.col("open", "high", "low", "close") * 2)
    research.pipeline.store.replace_raw(source.dataset_id, changed, confirm=source.dataset_id)
    assert research.screen(plan, **opts).frame.select("matched", "daily").row(0) == (True, 24.)


def test_non_nested_filters_align_at_each_consumer_close(research, tmp_path):
    _save(research, "ABC", [1, 1], stamps=[_at(4, 18, 30), _at(4, 18, 45)], timeframe="15m")
    _save(research, "ABC", [1, 1], stamps=[_at(4, 16), _at(4, 17, 30)], timeframe="90m")
    _save(research, "ABC", [30, 40], stamps=[_at(3, 18, 30), _at(4, 14, 30)], timeframe="4h")
    plan = _plan(tmp_path, """
        first = s.filter(Alpha("slow") > 0)
        second = s.filter(Alpha("middle") > 0, requires=[first])
        s.filter(Alpha("fast") > 0, requires=[second])
        s.show("slow")
    """, timeframe="15m", alphas="""
        alphas.add("slow", "close", "4h")
        alphas.add("middle", "close", "90m")
        alphas.add("fast", "close", "15m")
    """)
    # At 18:45 the 4h close can be displayed. It had not happened at the
    # last 90m close (17:30) and yesterday's 4h bar is from another session.
    early = research.screen(plan, tickers=["ABC"], as_of=_at(4, 18, 45))
    assert early.frame.select("matched", "slow").row(0) == (None, 40.)
    later = research.screen(plan, tickers=["ABC"], as_of=_at(4, 19))
    assert later.frame.select("matched", "slow").row(0) == (True, 40.)


def test_callback_cannot_add_symbols_to_the_eligible_universe(research, tmp_path):
    _save(research, "ABC", [10])
    plan = _plan(tmp_path, """
        @s.filter(alphas=["daily"])
        def invalid(ctx):
            return ["OUTSIDE"]
    """)
    with pytest.raises(ValueError, match="ineligible"):
        research.screen(plan, tickers=["ABC"])


def test_rank_and_progress_cover_the_entire_universe_across_batches(research, tmp_path, monkeypatch):
    from research.screening import feeds

    monkeypatch.setattr(feeds, "_BATCH_SIZE", 2)
    for symbol in ["Z", "C", "B", "A"]:
        _save(research, symbol, [10 if symbol in {"A", "B"} else 20])
    plan = _plan(tmp_path, 's.filter(Alpha("daily").top_n(1))')
    events = []
    result = research.screen(plan, tickers=["Z", "C", "B", "A"], progress=events.append)
    assert result.frame.filter("matched")["ticker"].to_list() == ["C"]
    assert events[0].completed == 0 and events[-1].completed == events[-1].total == 4
    assert all(e.stage == "screening" for e in events)
    assert all(a.completed <= b.completed for a, b in zip(events, events[1:]))

    events.clear()
    repeated = research.screen(plan, tickers=["Z", "C", "B", "A"], progress=events.append)
    assert repeated.frame.equals(result.frame)
    assert repeated.stats["loaded_bars"] == 0
    assert [e.completed for e in events] == [0, 2, 4]
