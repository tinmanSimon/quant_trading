"""Verify market reads as well as screening decisions on warm refreshes."""

from datetime import timedelta
import os

import polars as pl
import pytest

from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research.simulation import Simulator
from test_mtf_research import _at as _march
from test_resampled_stretches import _market
from test_screen_incremental import _check, _compare
from test_screening import _at, _plan, _save, research


def _views(research, simulation, times, *, layer="raw", provider="yahoo"):
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=next(iter(times)), layer=layer, provider=provider)
    for when in times:
        if simulation:
            if when > run.now:
                run = sim.advance(run, int((when - run.now).total_seconds()), "second")
            yield when, sim.research(run), None
        else:
            yield when, research, when


def _refresh(research, monkeypatch, view, plan, warm, **options):
    """Only cold revisions may use the full reader. Leave the reference unpatched."""
    if not warm:
        return _compare(view, plan, **options)
    store = research.pipeline.store
    read = store._read_verified

    def checked(item):
        if item.dataset_id in warm:
            pytest.fail(f"Reread all prices for {item.request.symbol}")
        return read(item)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_read_verified", checked)
        result = view.screen(plan, **options)
    _check(result, view.screen(plan, incremental=False, **options))
    return result


@pytest.mark.parametrize("simulation", [False, True])
def test_missing_close_then_overnight_recovery_and_late_ticker(research, tmp_path, monkeypatch, simulation):
    # ABC misses the session's last quarter. XYZ starts after the next open.
    abc = _save(research, "ABC", [10, 12, 14, 16, 18, 200], timeframe="15m",
                stamps=[_at(3, 20, 15), _at(3, 20, 30), _at(4, 14, 30),
                        _at(4, 14, 45), _at(4, 15), _at(4, 15, 15)])
    xyz = _save(research, "XYZ", [26, 28, 30], timeframe="15m",
                stamps=[_at(4, 14, 45), _at(4, 15), _at(4, 15, 15)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("mean").top_n(1))
        s.show("price", "mean")
    """, timeframe="15m", alphas="""
        alphas.add("price", "close", "15m")
        alphas.add("mean", "sma", "15m", 2)
    """)
    # Market rows, calendar slots (including gaps), decisions.
    steps = {
        _at(3, 20, 45): (2, 2, [True, None]),
        _at(3, 20, 50): (0, 0, [True, None]),
        _at(3, 21): (0, 1, [None, None]),
        _at(4, 14, 45): (1, 1, [None, None]),
        _at(4, 15, 15): (4, 4, [False, True]),
        _at(4, 15, 30): (2, 2, [True, False]),
    }
    warm = set()
    for when, view, cutoff in _views(research, simulation, steps):
        loaded, prepared, matches = steps[when]
        result = _refresh(research, monkeypatch, view, plan, warm, tickers=["ABC", "XYZ"], as_of=cutoff)
        assert result.as_of == when
        assert result.frame["matched"].to_list() == matches
        assert result.stats["loaded_bars"] == loaded
        assert result.stats["prepared_bars"] == prepared
        if when >= _at(4, 15):
            warm.add(xyz.dataset_id)
        warm.add(abc.dataset_id)


def test_disjoint_ingestion_skips_old_prices_but_correction_rebuilds_history(research, tmp_path, monkeypatch):
    first = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("mean")
    """, alphas='alphas.add("mean", "sma", "1d", 3)')
    _compare(research, plan)
    _save(research, "ABC", [14], stamps=[_at(4)])
    appended = _refresh(research, monkeypatch, research, plan, {first.dataset_id}, tickers=["ABC"])
    assert appended.frame.select("matched", "mean").row(0) == (True, 12.)
    assert appended.stats["loaded_bars"] == appended.stats["prepared_bars"] == 1

    frame = research.pipeline.read_dataset(first.dataset_id)
    corrected = frame.with_columns(pl.col("open", "high", "low", "close") + 30)
    research.pipeline.store.replace_raw(first.dataset_id, corrected, confirm=first.dataset_id)
    revised = _compare(research, plan)
    assert revised.frame.select("matched", "mean").row(0) == (False, 32.)


@pytest.mark.parametrize("simulation", [False, True])
def test_adjusted_delta_preserves_price_units_across_split(research, tmp_path, monkeypatch, simulation):
    provider = "verified-import"
    raw = _save(research, "ABC", [100, 102, 104, 53], provider=provider)
    snapshot = ActionSnapshot(
        "test", _at(31).date(), _at(31),
        (ActionCoverage("ABC", _at(1).date(), _at(31).date(), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("later", "ABC", "forward_split", _at(5, 5), share_ratio=2., security_id="A"),))
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("daily", "mean")
    """, alphas='alphas.add("mean", "sma", "1d", 2)')
    source = dict(layer="processed", provider=provider)
    options = dict(tickers=["ABC"], pipeline_ids={"1d": output.pipeline_id}, research_mode="adjusted_price")
    # The simulation holds starting units. Normal research uses the adjusted prices.
    scale = 2 if simulation else 1
    expected = {_at(3, 21): 51., _at(4, 21): 52., _at(5, 21): 53.}
    warm = set()
    for when, view, cutoff in _views(research, simulation, expected, **source):
        result = _refresh(research, monkeypatch, view, plan, warm, as_of=cutoff, **options, **source)
        price = expected[when] * scale
        assert result.frame.select("daily", "mean").row(0) == (price, price - .5 * scale)
        if warm:
            assert result.stats["loaded_bars"] == result.stats["prepared_bars"] == 1
            assert result.stats["parent_rows"] == 1
        warm = {raw.dataset_id, output.dataset_id}


@pytest.mark.parametrize("simulation", [False, True])
def test_stale_resampled_hour_contributes_to_next_window_only_once(tmp_path, monkeypatch, simulation):
    # Monday opens an hour earlier in UTC after DST. Its first hour lacks the final quarter.
    research, market = _market(tmp_path, [_march(11, 14, 15)])
    plan = _plan(tmp_path, 's.filter(Alpha("mean") > 0)', timeframe="1h",
                 alphas='alphas.add("mean", "sma", "1h", 2)')
    source = dict(layer="processed", provider="massive")
    options = dict(tickers=["A"], pipeline_ids={"1h": market["pipeline_ids"]["1h"]},
                   research_mode="adjusted_price", **source)
    store = research.pipeline.store
    read = store._read_verified_window

    def capture(items, start, end, *, timestamps_only=False, sessions=None):
        batch = read(items, start, end, timestamps_only=timestamps_only, sessions=sessions)
        for frame in batch.values():
            if timestamps_only:
                assert frame.columns == ["timestamp"]
                parents.extend(frame["timestamp"])
            else:
                prices.extend(frame["timestamp"])
        return batch

    times = [_march(8, 21), _march(11, 14, 30), _march(11, 15, 30)]
    views = _views(research, simulation, times, **source)
    _, first, start = next(views)
    assert _compare(first, plan, as_of=start, **options).frame["matched"].item()
    for when, view, cutoff in views:
        prices, parents = [], []
        with monkeypatch.context() as patch:
            patch.setattr(store, "_read_verified", lambda *_: pytest.fail("Full price read"))
            patch.setattr(store, "_read_verified_window", capture)
            result = view.screen(plan, as_of=cutoff, **options)
        _check(result, view.screen(plan, as_of=cutoff, incremental=False, **options))
        stale = when == times[1]
        assert result.frame["matched"].item() is (None if stale else True)
        label = when - timedelta(hours=1)
        assert prices == [label]
        assert parents == [label + timedelta(minutes=15 * n) for n in range(3 if stale else 4)]
        assert result.stats["parent_rows"] == len(parents)


@pytest.mark.parametrize("simulation", [False, True])
def test_jump_reads_only_new_regular_bars_across_files(research, tmp_path, monkeypatch, simulation):
    a = _save(research, "ABC", [10, 11, 999], timeframe="15m",
              stamps=[_at(3, 20, 30), _at(3, 20, 45), _at(3, 21)])
    b = _save(research, "ABC", [888, 12, 777], timeframe="15m",
              stamps=[_at(4, 14), _at(4, 14, 30), _at(4, 14, 45)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("mean") > 0)
        s.show("mean")
    """, timeframe="15m", alphas='alphas.add("mean", "sma", "15m", 3)')
    views = _views(research, simulation, [_at(3, 20, 45), _at(4, 14, 48)])
    _, first, start = next(views)
    _compare(first, plan, as_of=start)
    _, advanced, end = next(views)
    result = _refresh(research, monkeypatch, advanced, plan, {a.dataset_id, b.dataset_id},
                      as_of=end, tickers=["ABC"])
    assert result.frame["mean"].item() == 11.
    assert result.stats["full_feeds"] == 0
    assert result.stats["loaded_bars"] == result.stats["prepared_bars"] == 2


@pytest.mark.parametrize("simulation", [False, True])
def test_advance_rejects_rewritten_bytes_with_same_size_and_mtime(research, tmp_path, simulation):
    raw = _save(research, "ABC", [10, 12])
    _save(research, "ABC", [14], stamps=[_at(4)])
    _save(research, "DEF", [8, 10, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    views = _views(research, simulation, [_at(3, 21), _at(4, 21)])
    _, first, start = next(views)
    tickers = ["ABC", "DEF"]
    assert _compare(first, plan, as_of=start, tickers=tickers).frame["matched"].to_list() == [True, True]
    _, advanced, end = next(views)
    # Damage only the old file. The new bar lives in a separate, valid file.
    path = research.pipeline.store.data_dir / raw.relative_path
    stat = path.stat()
    data = bytearray(path.read_bytes())
    data[50] ^= 1
    path.write_bytes(data)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    result = _compare(advanced, plan, as_of=end, tickers=tickers)
    assert result.frame["matched"].to_list() == [None, True]
    assert "Checksum mismatch" in result.frame["reason"][0]
    assert result.stats["full_feeds"] == 1
    assert result.stats["loaded_bars"] == result.stats["prepared_bars"] == 1
