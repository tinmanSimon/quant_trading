"""Recovery through the public Research and Simulator APIs with empty RAM."""

from contextlib import closing
import sqlite3

import polars as pl
import pytest

from data_pipeline import DataRequest, FetchResult
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.exceptions import DataIntegrityError
from data_pipeline.processing import ProcessorRegistry, ScalePrices
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research
from research.simulation import Simulator
from test_screen_incremental import _check, _compare
from test_screen_verification import _damage
from test_screening import _at, _plan, _save, research


def _reopen(base, **options):
    return Research(base.pipeline.store.data_dir, base.runs_dir, **options)


@pytest.mark.parametrize("simulation", [False, True])
def test_one_adjustment_recipe_for_two_clocks_with_separate_coverage(research, tmp_path, simulation, monkeypatch):
    provider = "verified-import"
    daily = _save(research, "ABC", [10, 11, 12], provider=provider)
    fast = _save(research, "ABC", [11, 12], provider=provider, timeframe="15m",
                 stamps=[_at(4, 20, 30), _at(4, 20, 45)])
    coverage = ActionCoverage("ABC", _at(1).date(), _at(5).date(), source_basis="unadjusted", security_id="A")
    processor = AdjustCorporateActions(ActionSnapshot("test", _at(5).date(), _at(6), (coverage,), ()))
    ids = {tf: research.pipeline.process(item.dataset_id, processors=[processor]).pipeline_id
           for tf, item in (("1d", daily), ("15m", fast))}
    assert ids["1d"] == ids["15m"]
    plan = _plan(tmp_path, """
        s.filter(Alpha("price") >= Alpha("daily"))
        s.show("price", "daily")
    """, timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    options = dict(tickers=["ABC"], provider=provider, layer="processed", research_mode="adjusted_price",
                   pipeline_ids=ids)
    if simulation:
        sim = Simulator(research)
        run = sim.start(start=_at(4, 20, 45), provider=provider, layer="processed", pipelines=ids)
        view = sim.research(run)
    else:
        view = research
        options["as_of"] = _at(4, 20, 45)
    calls = []
    load = ProcessorRegistry.load

    def observe(self, text):
        calls.append(text)
        return load(self, text)

    with monkeypatch.context() as patch:
        patch.setattr(ProcessorRegistry, "load", observe)
        first = view.screen(plan, **options)
    assert len(calls) == 1
    assert first.frame.select("price", "daily").row(0) == (11., 11.)
    if simulation:
        view = sim.research(sim.advance(run, 15, "minute"))
    else:
        options["as_of"] = _at(4, 21)
    latest = _compare(view, plan, **options)
    assert latest.frame.select("price", "daily").row(0) == (12., 12.)
    assert latest.stats["new_bars"] == latest.stats["parent_rows"] == 2


@pytest.mark.parametrize("simulation", [False, True])
def test_restart_checks_adjustment_recipe_without_reconstructing_events(research, tmp_path, simulation, monkeypatch):
    provider = "verified-import"
    raw = _save(research, "ABC", [100, 102, 104, 53], provider=provider)
    snapshot = ActionSnapshot(
        "test", _at(31).date(), _at(31),
        (ActionCoverage("ABC", _at(1).date(), _at(31).date(), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("split", "ABC", "forward_split", _at(5, 5), share_ratio=2., security_id="A"),))
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)\ns.show("daily")')
    options = dict(tickers=["ABC"], provider=provider, layer="processed", research_mode="adjusted_price",
                   pipeline_ids={"1d": output.pipeline_id})
    if simulation:
        Simulator(research).start(start=_at(3, 21), layer="processed", provider=provider)

    def reopen(day):
        app = _reopen(research)
        if simulation:
            sim = Simulator(app)
            run = sim.active()
            if run.now < _at(day, 21):
                run = sim.advance(run, 1, "day")
            return sim.research(run)
        options["as_of"] = _at(day, 21)
        return app

    reopen(3).screen(plan, **options)
    for day, expected in [(3, 51.), (4, 52.), (5, 53.)]:
        view = reopen(day)
        with monkeypatch.context() as patch:
            patch.setattr(ProcessorRegistry, "load", lambda *_: pytest.fail("Rebuilt the full action snapshot"))
            current = view.screen(plan, **options)
        _check(current, view.screen(plan, incremental=False, **options))
        assert current.frame["daily"].item() == expected * (2 if simulation else 1)
        assert current.stats["restored_feeds"] == 1
        assert current.stats["parent_rows"] == int(day > 3)
    _damage(research.pipeline.store.data_dir / "metadata" / "pipelines" / f"{output.pipeline_id}.json")
    with pytest.raises(DataIntegrityError, match="recipe checksum mismatch"):
        reopen(5).screen(plan, **options)


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("processed", [False, True])
def test_restore_same_close_advance_and_detect_corrupt_raw_parent(research, tmp_path, simulation, processed):
    raw = _save(research, "ABC", [10, 11, 12, 14])
    options = dict(layer="processed" if processed else "raw")
    if processed:
        pipeline = research.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
        options["pipeline_ids"] = {"1d": pipeline.pipeline_id}
    plan = _plan(tmp_path, """
        s.filter(Alpha("mean") > Alpha("mean").lag())
        s.show("daily", "mean")
    """, alphas='alphas.add("mean", "sma", "1d", 2)')
    if simulation:
        Simulator(research).start(start=_at(4, 21), layer=options["layer"], provider="yahoo")

    def refresh(day):
        app = _reopen(research)
        if simulation:
            sim = Simulator(app)
            run = sim.active()
            if run.now < _at(day, 21):
                run = sim.advance(run, 1, "day")
            app = sim.research(run)
        return _compare(app, plan, as_of=None if simulation else _at(day, 21), **options)

    first = refresh(4)
    assert first.stats["cache_bytes_written"] > 0
    repeat = refresh(4)
    _check(first, repeat)
    assert repeat.stats["restored_feeds"] == 1 and repeat.stats["restored_alphas"] == 2
    assert repeat.stats["loaded_bars"] == repeat.stats["new_alpha_outputs"] == repeat.stats["cache_bytes_written"] == 0
    advanced = refresh(5)
    assert advanced.stats["restored_feeds"] == advanced.stats["loaded_bars"] == advanced.stats["new_bars"] == 1
    assert advanced.stats["parent_rows"] == int(processed)
    assert advanced.stats["new_alpha_outputs"] == 2
    assert advanced.stats["verified_files"] == 1 + processed
    _damage(research.pipeline.store.data_dir / raw.relative_path)
    damaged = refresh(5)
    assert damaged.frame["matched"].item() is None
    assert "Checksum mismatch" in damaged.explain("ABC")[0]["reason"]


def test_restored_segment_checks_detect_a_correction_after_merge(research, tmp_path):
    first = _save(research, "ABC", [10, 11, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > Alpha("mean"))
        s.show("mean")
    """, alphas='alphas.add("mean", "sma", "1d", 5)')
    _compare(research, plan)
    second = _save(research, "ABC", [13], stamps=[_at(5)])
    appended = _compare(_reopen(research), plan)
    assert appended.stats["new_bars"] == appended.stats["restored_feeds"] == 1
    extra = pl.DataFrame({"timestamp": [_at(8)], "symbol": "ABC", "volume": 100.,
                          **dict.fromkeys(("open", "high", "low", "close"), [14.])})
    store = research.pipeline.store
    merged = store.merge_raw(DataRequest("ABC", _at(2), _at(9), "1d", "yahoo"),
                             [(DataRequest("ABC", _at(8), _at(9), "1d", "yahoo"), FetchResult(extra))],
                             supersedes=[first.dataset_id, second.dataset_id])
    kept = _compare(_reopen(research), plan)
    assert kept.stats["new_bars"] == 1 and kept.stats["reused_bars"] == 4
    assert kept.frame.select("matched", "mean").row(0) == (True, 12.)
    previous = research.pipeline.read_dataset(merged.dataset_id)
    changed = previous.with_columns(
        pl.when(pl.col("timestamp") == _at(5)).then(33.).otherwise(pl.col(c)).alias(c)
        for c in ("open", "high", "low", "close"))
    store.replace_raw(merged.dataset_id, changed, confirm=merged.dataset_id)
    rebuilt = _compare(_reopen(research), plan)
    assert rebuilt.stats["restored_feeds"] == 0 and rebuilt.stats["new_bars"] == 5
    assert rebuilt.frame.select("matched", "mean").row(0) == (False, 16.)


def test_one_bad_record_rebuilds_only_its_ticker_and_repairs_it(research, tmp_path):
    for ticker, prices in (("ABC", [10, 11]), ("DEF", [9, 15])):
        _save(research, ticker, prices)
    plan = _plan(tmp_path, 's.filter(Alpha("daily").top_n(1))')
    tickers = ["ABC", "DEF"]
    _compare(research, plan, tickers=tickers)
    with closing(sqlite3.connect(research.screen_cache_info()["path"])) as db, db:
        damaged = db.execute("UPDATE entries SET payload=zeroblob(length(payload)) WHERE name LIKE '%:ABC'")
        assert damaged.rowcount == 1
    repaired = _compare(_reopen(research), plan, tickers=tickers)
    assert repaired.stats["restored_feeds"] == 1
    assert repaired.stats["new_bars"] == 2 and repaired.stats["new_alpha_outputs"] == 2
    assert "checksum mismatch" in str(repaired.stats["cache_reasons"])
    healthy = _compare(_reopen(research), plan, tickers=tickers)
    assert healthy.stats["restored_feeds"] == 2 and not healthy.stats["cache_reasons"]


def test_failed_rule_and_rewind_never_load_or_publish_later_decisions(research, tmp_path):
    _save(research, "ABC", [11, 12, 13, 14])
    plan = _plan(tmp_path, """
        @s.filter(alphas=["daily"])
        def run(ctx):
            if ctx.universe["ABC"]["daily"] == 13:
                raise ValueError("rule failed")
            return list(ctx.universe)
        s.show("daily")
    """)
    _compare(research, plan, as_of=_at(3, 21))
    with pytest.raises(ValueError, match="rule failed"):
        _reopen(research).screen(plan, tickers=["ABC"], as_of=_at(4, 21))
    later = _compare(_reopen(research), plan, as_of=_at(5, 21))
    assert later.stats["new_bars"] == 2 and later.stats["restored_feeds"] == 1
    previous = _compare(_reopen(research), plan, as_of=_at(3, 21))
    assert previous.stats["restored_feeds"] == 1 and previous.stats["new_bars"] == 0
    earliest = _compare(_reopen(research), plan, as_of=_at(2, 21))
    assert earliest.stats["restored_feeds"] == 0 and earliest.frame["daily"].item() == 11.


def test_disk_disabled_clear_and_simulation_isolation(research, tmp_path):
    _save(research, "ABC", [11, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    with pytest.raises(ValueError, match="screen_cache_bytes"):
        _reopen(research, screen_cache_bytes=-1)
    disabled = _reopen(research, screen_cache_bytes=0)
    assert _compare(disabled, plan).stats["cache_status"] == "disabled"
    assert _compare(disabled, plan).stats["new_bars"] == 0
    assert not (research.runs_dir / "screening" / "cache.sqlite").exists()
    assert _compare(research, plan).stats["new_bars"] == 2
    for _ in range(2):
        sim = Simulator(_reopen(research))
        run = sim.start(start=_at(3, 21), layer="raw", provider="yahoo")
        assert _compare(sim.research(run), plan).stats["restored_feeds"] == 0
    assert research.clear_screen_cache()
    assert research.screen_cache_info()["entries"] == 0
    assert _compare(research, plan).stats["new_bars"] == 2
    sim = Simulator(_reopen(research))
    assert _compare(sim.research(sim.active()), plan).stats["restored_feeds"] == 1
