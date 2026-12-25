"""Causal multi-decision projections against independent point-in-time screens."""

from datetime import timedelta

import pytest

from data_pipeline.processing import ScalePrices
from research import Research, ResearchError
from research.screening.batch import run_batch
from research.screening.engine import evaluate_prepared, new_stats
from research.screening.replay import iter_history
from research.simulation import Simulator
from test_screen_incremental import _check
from test_screen_library import _catalog
from test_screening import _at, _save, research


def _parity(view, plan, stamp, actual, options):
    kwargs = dict(options)
    if "pipeline_ids" in kwargs:
        kwargs["pipeline_ids"] = {tf: kwargs["pipeline_ids"][tf] for tf in plan.lookbacks}
    expected = view.screen(plan, as_of=stamp, incremental=False, **kwargs)
    _check(actual, expected)
    assert actual.as_of == actual.closed_at == stamp
    for symbol in kwargs["tickers"]:
        assert actual.explain(symbol) == expected.explain(symbol)


@pytest.mark.parametrize("simulation", [False, True])
def test_replay_shared_primary_clocks_and_point_in_time_rankings(research, tmp_path, simulation):
    for symbol, values in (("ABC", [10, 15, 11]), ("XYZ", [12, 14, 18])):
        _save(research, symbol, values)
    _save(research, "ABC", [6, 8, 7], timeframe="15m",
          stamps=[_at(4, 20, m) for m in (0, 30, 45)])
    _save(research, "XYZ", [7, 5, 6, 10], timeframe="15m",
          stamps=[_at(4, 20, m) for m in (0, 15, 30, 45)])
    catalog = _catalog(tmp_path, """
        leader = s.filter(Alpha("daily").top_n(1), timeframe="1d")
        s.filter(Alpha("price") > Alpha("price").lag(), requires=[leader])
        s.show("price", "daily")
        d = screens.create("day")
        d.filter(Alpha("daily").top_n(1))
        d.show("daily")
    """)
    plans = [catalog.resolve("screen"), catalog.resolve("day")]
    start, end = _at(4, 20, 15), _at(4, 21)
    options = dict(tickers=["XYZ", "ABC"])
    view = research
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=start, layer="raw", provider="yahoo")
        view = sim.research(sim.advance(run, 45, "minute"))
        with pytest.raises(ResearchError, match="before the simulation"):
            list(iter_history(view, plans, start=_at(4, 20), end=end, **options))
        with pytest.raises(ResearchError, match="simulation clock"):
            list(iter_history(view, plans, start=start, end=_at(4, 22), **options))

    captured, stats = {}, {}

    def collect(stamp, plan, observations):
        assert stamp == observations.as_of == observations.closed_at
        assert all(t <= stamp for _, _, t in observations.histories)
        assert all(t <= stamp for series in observations.closes.values() for t in series)
        captured[stamp, plan.id] = observations

    records = list(iter_history(view, plans, start=start, end=end, stats=stats, inputs=collect, **options))
    assert [t for t, _ in records] == [start + timedelta(minutes=15 * i) for i in range(4)]
    assert stats["verified_files"] == 4 and stats["replay_chunks"] == 1
    assert stats["new_bars"] == 14 and stats["new_alpha_outputs"] == 13
    assert stats["proof_ends"] == {"1d": end, "15m": end}
    assert all(len(sources) == 1 for proof in stats["source_proof"].values() for sources in proof.values())
    for stamp, results in records:
        assert list(results) == (["screen", "day"] if stamp == end else ["screen"])
        for plan in plans:
            if plan.id not in results:
                continue
            actual = results[plan.id]
            assert actual.stats is stats
            _parity(view, plan, stamp, actual, options)
            replayed = evaluate_prepared(plan, captured[stamp, plan.id], None, new_stats(False))
            _check(replayed, actual)
            assert replayed.explain("XYZ") == actual.explain("XYZ")
    observed = run_batch(view, plans, as_of=end, inputs=collect, provider=None, layer=None,
                         pipeline_ids=None, research_mode="strict", **options)
    assert observed["day"].stats["source_proof"] == stats["source_proof"]
    assert observed["day"].stats["loaded_bars"] == 0


def test_long_replay_ignores_future_live_checkpoint_and_resumes_from_disk(research, tmp_path):
    bars = [_at(day, 14, 30) + timedelta(minutes=15 * i) for day in (2, 3, 4, 5) for i in range(26)]
    _save(research, "ABC", [i % 7 + 10 for i in range(len(bars))], timeframe="15m", stamps=bars)
    plan = _catalog(tmp_path, """
        s.filter(Alpha("mean") > Alpha("mean").lag(3))
        s.show("mean", "price")
    """, 'alphas.add("mean", "sma", "15m", 3)').resolve("screen")
    options = dict(tickers=["ABC"])
    closes = [t + timedelta(minutes=15) for t in bars]
    research.screen(plan, as_of=closes[-1], **options)
    stats = {}
    records = list(iter_history(research, [plan], start=closes[0], end=closes[75], stats=stats, **options))
    assert [t for t, _ in records] == closes[:76]
    assert stats["new_bars"] == 76 and stats["restored_feeds"] == 0
    for index in (0, 2, 5, 12, 60, 75):
        _parity(research, plan, closes[index], records[index][1][plan.id], options)
    restored = Research(tmp_path / "data", tmp_path / "runs")
    tail = list(iter_history(restored, [plan], start=closes[76], end=closes[-1], stats=stats, **options))
    assert [t for t, _ in tail] == closes[76:]
    assert stats["new_bars"] == stats["loaded_bars"] == 28 and stats["restored_feeds"] == 1
    assert stats["new_alpha_outputs"] == 56
    for index in (0, 1, 25, 27):
        _parity(restored, plan, tail[index][0], tail[index][1][plan.id], options)


def test_opaque_series_never_sees_the_rest_of_the_requested_interval(research, tmp_path):
    _save(research, "ABC", [10, 11, 12, 13])
    plan = _catalog(tmp_path, """
        d = screens.create("daily")
        d.filter(Alpha("peek") > 10)
        d.show("peek")
    """, """
        import polars as pl
        @alphas.series("peek", "1d", warmup=1)
        def peek(bars):
            return pl.Series([bars["close"][-1]] * bars.height)
    """).resolve("daily")
    stats = {}
    steps = list(iter_history(research, [plan], start=_at(2, 21), end=_at(5, 21), stats=stats, tickers=["ABC"]))
    assert [r["daily"].frame["peek"].item() for t, r in steps] == [10, 11, 12, 13]
    assert stats["new_bars"] == 4 and stats["replay_chunks"] == 4
    assert stats["fallbacks"] == ["peek"]


def test_missing_sessions_late_peers_and_processed_lineage(research, tmp_path):
    options = dict(tickers=["A", "B"], layer="processed")
    for ticker, days, prices in (("A", [2, 4, 5], [10, 12, 11]), ("B", [4, 5], [15, 9])):
        item = _save(research, ticker, prices, stamps=[_at(i) for i in days])
        pipeline_id = research.pipeline.process(item.dataset_id, processors=[ScalePrices(2)]).pipeline_id
    options.update(pipeline_ids={"1d": pipeline_id})
    plan = _catalog(tmp_path, """
        d = screens.create("daily")
        d.filter(Alpha("daily").top_n(1))
        d.show("daily")
    """).resolve("daily")
    stats = {}
    steps = list(iter_history(research, [plan], start=_at(2, 21), end=_at(7), stats=stats, **options))
    assert [t for t, _ in steps] == [_at(i, 21) for i in (2, 3, 4, 5)]
    assert all(len(proof) == 2 for proof in stats["source_proof"]["1d"].values())
    for stamp, results in steps:
        _parity(research, plan, stamp, results[plan.id], options)
    assert not list(iter_history(research, [plan], start=_at(6), end=_at(7), **options))


def test_slow_feed_unavailable_until_first_close_and_lags_bridging_chunks(research, tmp_path):
    for day in (3, 4):
        labels = [_at(day, 14, 30) + timedelta(minutes=15 * i) for i in range(26)]
        for symbol in ("A", "B"):
            _save(research, symbol, [10 + i % 7 for i in range(26)], timeframe="15m", stamps=labels)
    _save(research, "A", [15, 20, 17], timeframe="1h",
          stamps=[_at(3, 20, 30), _at(4, 14, 30), _at(4, 15, 30)])
    plan = _catalog(tmp_path, """
        gate = s.filter(Alpha("hour").top_n(1), timeframe="1h")
        s.filter(Alpha("price") > Alpha("price").lag(3), requires=[gate])
        s.show("hour", "price")
    """, 'alphas.add("hour", "close", "1h")').resolve("screen")
    options = dict(tickers=["A", "B"])
    steps = list(iter_history(research, [plan], start=_at(3, 20, 45), end=_at(4, 16, 30), **options))
    for stamp, results in steps:
        _parity(research, plan, stamp, results[plan.id], options)
    assert steps[2][1][plan.id].feed_closes["1h"] is None


def test_missing_primary_feeds_participate_in_archive_revalidation(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    catalog = _catalog(tmp_path, """
        s.filter(Alpha("price") > 0)
        screens.create("day").filter(Alpha("daily") > 0)
    """)
    plans = [catalog.resolve("day"), catalog.resolve("screen")]
    stats = {}
    steps = list(iter_history(research, plans, start=_at(4, 20, 45), end=_at(4, 21),
                              tickers=["ABC"], stats=stats))
    assert [(t, list(batch)) for t, batch in steps] == [(_at(4, 21), ["day"])]
    assert stats["source_proof"]["15m"] == {"ABC": frozenset()}
    assert stats["proof_ends"] == {"15m": _at(4, 21), "1d": _at(4, 21)}
