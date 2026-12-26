"""Screen checkpoints must detect changes even when no new bars are due."""

from dataclasses import replace
from datetime import timedelta
import mmap
import os

import duckdb
import polars as pl
import pytest

from data_pipeline import LocalDataStore
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.exceptions import DataIntegrityError
from data_pipeline.processing import ScalePrices
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.storage import store as storage
from research import load_screens
from research.screening import track
from research.simulation import Simulator
from test_screen_incremental import _check, _compare
from test_screen_market_delta import _views
from test_screening import _at, _plan, _save, research


def _damage(path):
    stat = path.stat()
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(payload)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_batch_verifies_each_revision_once_and_rejects_damaged_price_or_parent(
        research, tmp_path, monkeypatch, simulation, layer):
    raw = [_save(research, "ABC", [10, 12]), _save(research, "DEF", [9, 11])]
    files = raw.copy()
    options = dict(tickers=["ABC", "DEF"], layer=layer)
    if layer == "processed":
        files.extend(research.pipeline.process(item.dataset_id, processors=[ScalePrices(2)]) for item in raw)
        options["pipeline_ids"] = {"1d": files[-1].pipeline_id}
    _plan(tmp_path, """
        s.filter(Alpha("daily").top_n(1))
        s.show("daily")
        t = screens.create("positive")
        t.filter(Alpha("daily") > 0)
        t.show("daily")
    """)
    catalog = load_screens("examples/alphas.py", "examples/screens.py", project_dir=tmp_path)
    plans = [catalog.resolve(name) for name in catalog.screens]
    _, view, options["as_of"] = next(_views(research, simulation, [_at(3, 21)], layer=layer))
    initial = view.screen_many(plans, **options)
    assert initial["sample"].frame["matched"].to_list() == [True, False]

    checksum = storage._checksum
    checked = []

    def observe(path):
        checked.append(path)
        return checksum(path)

    root = research.pipeline.store.data_dir
    with monkeypatch.context() as patch:
        patch.setattr(storage, "_checksum", observe)
        warm = view.screen_many(plans, **options)
    assert sorted(checked) == sorted(root / item.relative_path for item in files)
    assert warm["sample"].stats["new_bars"] == warm["sample"].stats["new_alpha_outputs"] == 0

    path = root / raw[0].relative_path
    original = path.read_bytes()
    _damage(path)
    damaged = view.screen_many(plans, **options)
    for plan in plans:
        current = damaged[plan.id]
        _check(current, view.screen(plan, incremental=False, **options))
        assert current.frame["matched"].to_list() == [None, True]
        assert "Checksum mismatch" in current.explain("ABC")[0]["reason"]
        snapshot = track(track(None, initial[plan.id]), current)
        assert snapshot.revised
        assert snapshot.changes["change"].to_list() == ["unavailable", "baseline"]
    path.write_bytes(original)
    repaired = view.screen_many(plans, **options)
    for plan in plans:
        _check(repaired[plan.id], initial[plan.id])


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_warm_verification_reuses_schemas_but_hashes_all_visible_inputs(
        research, tmp_path, monkeypatch, simulation, layer):
    raw = [
        _save(research, "ABC", [8, 10, 12]),
        _save(research, "ABC", [11, 12, 13], timeframe="15m",
              stamps=[_at(4, 20, minute) for minute in (15, 30, 45)]),
    ]
    options = dict(tickers=["ABC"], layer=layer)
    revisions = raw
    if layer == "processed":
        outputs = [research.pipeline.process(item.dataset_id, processors=[ScalePrices(2)]) for item in raw]
        revisions = raw + outputs
        options["pipeline_ids"] = {item.request.timeframe: item.pipeline_id for item in outputs}
    expected = sorted(research.pipeline.store.data_dir / item.relative_path for item in revisions)
    plan = _plan(tmp_path, 's.filter(Alpha("price") > Alpha("daily"))',
                 timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    times = [_at(4, 20, 30), _at(4, 20, 31), _at(4, 20, 45), _at(4, 21)]
    views = _views(research, simulation, times, layer=layer)
    _, first, start = next(views)
    cold = _compare(first, plan, as_of=start, **options)
    assert cold.stats["verified_files"] == len(expected)
    assert cold.stats["reused_schemas"] == 0

    checksum = storage._checksum
    checked = []

    def observe(path):
        checked.append(path)
        return checksum(path)

    for (_, view, cutoff), count in zip(views, (0, 1, 2), strict=True):
        checked.clear()
        with monkeypatch.context() as patch:
            patch.setattr(storage, "_checksum", observe)
            patch.setattr(pl, "read_parquet_schema", lambda *_: pytest.fail("Redundant schema check"))
            current = view.screen(plan, as_of=cutoff, **options)
        assert sorted(checked) == expected
        assert current.stats["verified_files"] == current.stats["reused_schemas"] == len(expected)
        assert current.stats["new_bars"] == count
        _check(current, view.screen(plan, as_of=cutoff, incremental=False, **options))


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("damage, reason", [
    ("bytes", "Checksum mismatch"),
    ("missing", "missing"),
    ("redirect", "escapes data root"),
    ("catalog", "Checksum mismatch"),
])
def test_same_close_rechecks_sources_and_reranks_healthy_peer(research, tmp_path, simulation, damage, reason):
    raw = _save(research, "ABC", [10, 12])
    _save(research, "DEF", [9, 11])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily").top_n(1))
        s.show("daily")
    """)
    _, view, cutoff = next(_views(research, simulation, [_at(3, 21)]))
    options = dict(tickers=["ABC", "DEF"], as_of=cutoff)
    assert _compare(view, plan, **options).frame["matched"].to_list() == [True, False]
    assert view.screen(plan, **options).stats["new_bars"] == 0

    store = research.pipeline.store
    path = store.data_dir / raw.relative_path
    if damage == "bytes":
        _damage(path)
    elif damage == "missing":
        path.rename(tmp_path / "removed.parquet")
    elif damage == "redirect":
        # Moving the directory leaves even the file's inode and ctime intact.
        outside = path.parent.rename(tmp_path / "outside")
        path.parent.symlink_to(outside, target_is_directory=True)
    else:
        # The file didn't change. Its expected checksum in the catalog did.
        with duckdb.connect(str(store.catalog_path)) as db:
            db.execute("UPDATE datasets SET metadata_json=? WHERE dataset_id=?",
                       [replace(raw, checksum_sha256="0" * 64).to_json(), raw.dataset_id])

    result = _compare(view, plan, **options)
    assert result.frame.select("matched", "daily").rows() == [(None, None), (True, 11.)]
    assert reason in result.frame["reason"][0]


@pytest.mark.parametrize("simulation", [False, True])
def test_repeat_rechecks_bytes_changed_through_an_open_mapping(research, tmp_path, simulation):
    raw = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    _, view, cutoff = next(_views(research, simulation, [_at(3, 21)]))
    path = research.pipeline.store.data_dir / raw.relative_path
    with path.open("r+b") as handle, mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_WRITE) as data:
        # Dirty the page without changing its contents. A later write on the
        # same page can leave even ctime unchanged on a local filesystem.
        index = len(data) // 2
        data[index] = data[index]
        assert _compare(view, plan, as_of=cutoff).frame["matched"].item()
        data[index] ^= 1
        result = _compare(view, plan, as_of=cutoff)
        assert result.frame["matched"].item() is None
        assert "Checksum mismatch" in result.frame["reason"].item()


@pytest.mark.parametrize("simulation", [False, True])
def test_intraday_advance_rechecks_unchanged_daily_file_and_recovers(research, tmp_path, simulation):
    daily = _save(research, "ABC", [10, 11, 900])
    _save(research, "ABC", [12, 13, 14], timeframe="15m",
          stamps=[_at(4, 14, 30), _at(4, 14, 45), _at(4, 15)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("price") > Alpha("daily"))
        s.show("daily", "price")
    """, timeframe="15m", alphas='alphas.add("price", "close", "15m")')
    views = _views(research, simulation, [_at(4, 14, 45), _at(4, 15)])
    _, first, start = next(views)
    assert _compare(first, plan, as_of=start).frame["matched"].item()
    _, advanced, end = next(views)
    path = research.pipeline.store.data_dir / daily.relative_path
    original = path.read_bytes()
    _damage(path)
    damaged = _compare(advanced, plan, as_of=end)
    assert damaged.frame.select("matched", "daily", "price").row(0) == (None, None, 13.)
    assert "Checksum mismatch" in damaged.frame["reason"].item()
    path.write_bytes(original)
    fixed = _compare(advanced, plan, as_of=end)
    assert fixed.frame.select("matched", "daily", "price").row(0) == (True, 11., 13.)


@pytest.mark.parametrize("simulation", [False, True])
@pytest.mark.parametrize("damage", ["parent", "output", "recipe"])
def test_adjusted_repeat_rechecks_every_input(research, tmp_path, simulation, damage):
    provider = "verified-import"
    raw = _save(research, "ABC", [10, 12, 14], provider=provider)
    coverage = ActionCoverage("ABC", _at(1).date(), _at(5).date(), source_basis="unadjusted", security_id="A")
    actions = ActionSnapshot("test", _at(5).date(), _at(6), (coverage,), ())
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(actions)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    source = dict(layer="processed", provider=provider)
    views = _views(research, simulation, [_at(3, 21), _at(3, 21)], **source)
    _, first, start = next(views)
    options = dict(tickers=["ABC"], research_mode="adjusted_price", pipeline_ids={"1d": output.pipeline_id},
                   as_of=start, **source)
    assert _compare(first, plan, **options).frame["matched"].item()
    _, again, _ = next(views)
    root = research.pipeline.store.data_dir
    if damage == "recipe":
        _damage(root / "metadata" / "pipelines" / f"{output.pipeline_id}.json")
        for incremental in (True, False):
            with pytest.raises(DataIntegrityError, match="recipe checksum mismatch"):
                again.screen(plan, incremental=incremental, **options)
    else:
        _damage(root / (raw if damage == "parent" else output).relative_path)
        result = _compare(again, plan, **options)
        assert result.frame["matched"].item() is None
        assert "Checksum mismatch" in result.frame["reason"].item()


def test_replacement_does_not_hide_damage_to_retired_simulation_pin(research, tmp_path):
    raw = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 11)
        s.show("daily")
    """)
    stamp = _at(3, 21)
    sim = Simulator(research)
    run = sim.start(start=stamp, layer="raw", provider="yahoo")
    assert _compare(research, plan, as_of=stamp).frame["daily"].item() == 12.
    assert _compare(sim.research(run), plan).frame["daily"].item() == 12.
    corrected = research.pipeline.read_dataset(raw.dataset_id).with_columns(
        pl.col("open", "high", "low", "close") - 5)
    store = research.pipeline.store
    store.replace_raw(raw.dataset_id, corrected, confirm=raw.dataset_id)
    assert _compare(research, plan, as_of=stamp).frame["daily"].item() == 7.
    assert _compare(sim.research(run), plan).frame["daily"].item() == 12.
    _damage(store.data_dir / raw.relative_path)
    result = _compare(sim.research(run), plan)
    assert result.frame["matched"].item() is None
    assert "Checksum mismatch" in result.frame["reason"].item()
    assert _compare(research, plan, as_of=stamp).frame["daily"].item() == 7.


def test_simulation_without_catalog_prefetch_still_checks_pinned_bytes(research, tmp_path):
    class CustomStore(LocalDataStore):
        pass

    store = research.pipeline.store = CustomStore(tmp_path / "data")
    raw = _save(research, "ABC", [10, 12])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    _, view, _ = next(_views(research, True, [_at(3, 21)]))
    assert _compare(view, plan).frame["matched"].item()
    _damage(store.data_dir / raw.relative_path)
    assert "Checksum mismatch" in _compare(view, plan).frame["reason"].item()


def test_pinned_step_batches_follow_completed_bars_and_still_verify_each_file(research, tmp_path, monkeypatch):
    from research.screening import feeds

    monkeypatch.setattr(feeds, "_BATCH_SIZE", 2)
    tickers = tuple(f"T{i}" for i in range(9))
    start = _at(3, 14, 30)
    stamps = [start + timedelta(minutes=15 * i) for i in range(26)]
    for symbol in tickers:
        _save(research, symbol, list(range(10, 36)), stamps=stamps, timeframe="15m")
    plan = _plan(tmp_path, 's.filter(Alpha("price") > 0)', timeframe="15m",
                 alphas='alphas.add("price", "close", "15m")')
    views = _views(research, True, [_at(3, 15), _at(3, 15, 14), _at(3, 15, 15), _at(3, 16), _at(3, 21)])
    _, first, _ = next(views)
    initial = first.screen(plan, tickers=tickers)
    for (_, view, _), added in zip(views, (0, 1, 3, 20), strict=True):
        sizes, events = [], []
        sources = view.pipeline._screen_sources

        def observe(query, symbols, **kwargs):
            sizes.append(len(symbols))
            return sources(query, symbols, **kwargs)

        monkeypatch.setattr(view.pipeline, "_screen_sources", observe)
        result = view.screen(plan, tickers=tickers, progress=events.append)
        assert sizes == ([8, 1] if added == 20 else [9])
        assert result.stats["verified_files"] == len(tickers)
        assert [event.completed for event in events] == [0, 2, 4, 6, 8, 9]
        assert result.stats["loaded_bars"] == added * len(tickers)
        if not added:
            _check(result, initial)


@pytest.mark.parametrize("simulation", [False, True])
def test_batched_verification_isolates_a_missing_file_and_restores_it(research, tmp_path, monkeypatch, simulation):
    from research.screening import feeds

    # Exercise multiple market batches in one verification group and a
    # final partial group without building a large test catalog.
    monkeypatch.setattr(feeds, "_BATCH_SIZE", 2)
    tickers = tuple(f"T{i}" for i in range(9))
    raw = [_save(research, s, [10, 11, 12]) for s in tickers]
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 0)')
    views = _views(research, simulation, [_at(3, 21), _at(4, 21), _at(4, 21)])
    _, first, start = next(views)
    _compare(first, plan, tickers=tickers, as_of=start)
    _, advanced, end = next(views)
    path = research.pipeline.store.data_dir / raw[3].relative_path
    original = path.rename(tmp_path / "saved.parquet")
    path.symlink_to(path.with_name("missing.parquet"))
    damaged = _compare(advanced, plan, tickers=tickers, as_of=end)
    assert damaged.frame["matched"].to_list() == [True] * 3 + [None] + [True] * 5
    assert "missing" in damaged.frame["reason"][3]
    assert damaged.stats["verified_files"] == damaged.stats["reused_schemas"] == 8
    assert damaged.stats["full_feeds"] == 1
    original.replace(path)
    _, restored, cutoff = next(views)
    healthy = _compare(restored, plan, tickers=tickers, as_of=cutoff)
    assert healthy.frame["matched"].to_list() == [True] * 9
    assert healthy.stats["verified_files"] == 9
    assert healthy.stats["reused_schemas"] == 8
