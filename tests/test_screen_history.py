"""Public historical screening and opt-in recording across cutoffs and restarts."""

from datetime import timedelta

import polars as pl
import pytest

from research import Research, ResearchError, ScreenHistory, load_screens
from research.screening.history import prepare_recording
from research.simulation import Simulator
from test_screen_incremental import _check
from test_screen_verification import _damage
from test_screening import _at, _plan, _save, research


def _example(research, tmp_path):
    raw = _save(research, "ABC", [10, 12, 13, 9])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 11, id="price")
        s.show("daily")
    """)
    return raw, plan


@pytest.mark.parametrize("simulation", [False, True])
def test_recording_catches_up_after_restart_and_keeps_intermediate_changes(research, tmp_path, simulation):
    _, plan = _example(research, tmp_path)
    sim = Simulator(research)
    start, end = _at(2, 21), _at(5, 21)
    first = sim.research(sim.start(start=start, layer="raw", provider="yahoo")) if simulation else research
    options = dict(tickers=["ABC"], record_history=True)
    observed = first.screen(plan, as_of=start, **options)
    key = observed.stats["history_id"]
    assert observed.stats["history_written"] == 1
    restarted = Research(tmp_path / "data", tmp_path / "runs")
    sim = Simulator(restarted)
    app = sim.research(sim.advance(sim.active(), 3, "day")) if simulation else restarted
    current = app.screen(plan, as_of=end, **options)
    assert current.stats["history_id"] == key
    assert current.stats["history_written"] == 3
    assert current.stats["loaded_bars"] == current.stats["new_bars"] == 3
    assert app.screen(plan, as_of=end, **options).stats["history_written"] == 0
    history = app.load_screen_history(key)
    assert isinstance(history, ScreenHistory)
    assert history.decisions["origin"].to_list() == ["observed", "replay", "replay", "observed"]
    assert history.events["change"].to_list() == ["baseline", "entered", "still_matched", "exited"]
    with pytest.raises(ResearchError, match="backwards"):
        app.screen(plan, as_of=start, **options)
    app.clear_screen_cache()
    assert app.list_screen_histories() == [history.info()]
    if simulation:
        assert not restarted.list_screen_histories()
        assert first.load_screen_history(key).info()["decisions"] == 1
    for day in range(2, 6):
        stamp = _at(day, 21)
        expected = app.screen(plan, as_of=stamp, tickers=["ABC"], incremental=False)
        saved = history.result("sample", stamp)
        _check(saved, expected)
        assert saved.explain("ABC") == expected.explain("ABC")
    assert app.delete_screen_history(key)
    assert not app.list_screen_histories()


@pytest.mark.parametrize("simulation", [False, True])
def test_history_verified_reopen_then_suffix_only_and_earlier_end(research, tmp_path, simulation):
    _, plan = _example(research, tmp_path)
    sim = Simulator(research)
    start = _at(2, 21)
    app = research
    if simulation:
        run = sim.start(start=start, provider="yahoo", layer="raw")
        app = sim.research(sim.advance(run, 3, "day"))
    options = dict(start=start, tickers=["ABC"])
    first = app.screen_history([plan], end=_at(3, 21), **options)
    assert first.info()["decisions"] == 2
    reopened = app.screen_history(plan, end=_at(3, 21), **options)
    assert reopened.history_id == first.history_id
    assert reopened.stats["reused_decisions"] == 2 and reopened.stats["verified_files"] > 0
    assert reopened.stats["history_written"] == reopened.stats["loaded_bars"] == 0
    extended = app.screen_history([plan], end=_at(5, 21), **options)
    assert extended.history_id == first.history_id
    assert extended.stats["loaded_bars"] == extended.stats["history_written"] == 2
    assert extended.revisions.height == 4
    limited = app.screen_history(plan, end=_at(3, 21), **options)
    assert limited.info()["decisions"] == 2
    assert limited.history_id != extended.history_id
    assert extended.info()["decisions"] == 4
    if simulation:
        with pytest.raises(ResearchError, match="clock"):
            app.screen_history([plan], end=_at(6, 21), **options)
        with pytest.raises(ResearchError, match="before"):
            app.screen_history([plan], start=start - timedelta(days=1), end=start, tickers=["ABC"])


def test_threshold_edit_uses_saved_inputs_without_recalculating_alphas(research, tmp_path):
    _, plan = _example(research, tmp_path)
    options = dict(start=_at(2, 21), end=_at(5, 21), tickers=["ABC"])
    first = research.screen_history(plan, **options)
    path = tmp_path / "examples/screens.py"
    path.write_text(path.read_text().replace("> 11", "> 12"))
    changed = load_screens("examples/alphas.py", "examples/screens.py", project_dir=tmp_path).resolve("sample")
    research.clear_screen_cache()
    second = research.screen_history(changed, **options)
    assert first.history_id != second.history_id
    assert first.decisions["matched"].to_list() == [0, 1, 1, 0]
    assert second.decisions["matched"].to_list() == [0, 0, 1, 0]
    assert second.stats["reused_decisions"] == second.stats["history_written"] == 4
    assert second.stats["loaded_bars"] == second.stats["new_alpha_outputs"] == 0
    for day in range(2, 6):
        stamp = _at(day, 21)
        expected = research.screen(changed, tickers=["ABC"], as_of=stamp, incremental=False)
        assert second.result("sample", stamp).explain("ABC") == expected.explain("ABC")


def test_study_checks_source_integrity_and_preserves_old_decisions_after_correction(research, tmp_path):
    raw, plan = _example(research, tmp_path)
    options = dict(start=_at(2, 21), end=_at(5, 21), tickers=["ABC"])
    first = research.screen_history(plan, **options)
    info = first.info()
    store = research.pipeline.store
    path = store.data_dir / raw.relative_path
    original = path.read_bytes()
    _damage(path)
    with pytest.raises(ResearchError, match="verify"):
        research.screen_history(plan, **options)
    assert first.info() == info
    path.write_bytes(original)
    corrected = research.pipeline.read_dataset(raw.dataset_id).with_columns(pl.col("open", "high", "low", "close") - 5)
    store.replace_raw(raw.dataset_id, corrected, confirm=raw.dataset_id)
    current = research.screen_history(plan, **options)
    assert current.history_id == first.history_id
    assert current.result("sample", _at(3, 21), revision=1).frame["matched"].item()
    assert not current.result("sample", _at(3, 21)).frame["matched"].item()
    assert current.revisions.height == 8
    assert research.screen_history(plan, **options).stats["history_written"] == 0


def test_rejected_dashboard_jobs_do_not_publish_jumps_and_stale_writers_cannot_overwrite(research, tmp_path):
    _, plan = _example(research, tmp_path)
    options = dict(tickers=["ABC"], record_history=True)
    first = research.screen(plan, as_of=_at(2, 21), **options)
    history = research.load_screen_history(first.stats["history_id"])
    _, pending = prepare_recording(research, [plan], tickers=["ABC"], as_of=_at(5, 21))
    assert history.info()["decisions"] == 1
    research.screen(plan, as_of=_at(3, 21), **options)
    with pytest.raises(ResearchError, match="another session"):
        pending.commit()
    assert history.info()["decisions"] == 2


def test_latest_local_recording_and_study_pick_up_only_new_files(research, tmp_path):
    _save(research, "ABC", [10])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 11)')
    options = dict(tickers=["ABC"])
    first = research.screen(plan, record_history=True, **options)
    study = research.screen_history(plan, start=_at(2, 21), end=_at(2, 21), **options)
    _save(research, "ABC", [12, 13, 9], stamps=[_at(3), _at(4), _at(5)])
    latest = research.screen(plan, record_history=True, **options)
    assert latest.stats["history_id"] == first.stats["history_id"]
    assert latest.stats["history_written"] == latest.stats["loaded_bars"] == 3
    extended = research.screen_history(plan, start=_at(2, 21), end=_at(5, 21), **options)
    assert extended.history_id == study.history_id
    assert extended.stats["reused_decisions"] == 1
    assert extended.stats["history_written"] == 3
    assert research.load_screen_history(first.stats["history_id"]).events["change"].to_list() == [
        "baseline", "entered", "still_matched", "exited"]


def test_rebuild_refuses_to_certify_decisions_from_a_deleted_pipeline(research, tmp_path):
    from data_pipeline.processing import ScalePrices

    raw, plan = _example(research, tmp_path)
    processed = research.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    options = dict(tickers=["ABC"], start=_at(2, 21), end=_at(5, 21), layer="processed",
                   pipeline_ids={"1d": processed.pipeline_id})
    study = research.screen_history(plan, **options)
    original = study.info()
    deletion = research.pipeline.plan_delete_processed(provider="yahoo", pipeline_ids=[processed.pipeline_id])
    research.pipeline.delete(deletion, confirm=deletion.operation_id)
    with pytest.raises(ResearchError, match="no longer covers"):
        research.screen_history(plan, **options)
    assert study.info() == original


def test_changed_prefix_during_extension_never_publishes_a_mixed_study(research, tmp_path, monkeypatch):
    from research.screening import history

    raw, plan = _example(research, tmp_path)
    options = dict(tickers=["ABC"], start=_at(2, 21))
    study = research.screen_history(plan, end=_at(3, 21), **options)
    original = study.info()
    verify = history._verify

    def change_after_check(*args):
        assert verify(*args)
        revised = research.pipeline.read_dataset(raw.dataset_id).with_columns(pl.col("volume") * 2)
        research.pipeline.store.replace_raw(raw.dataset_id, revised, confirm=raw.dataset_id)
        return True

    monkeypatch.setattr(history, "_verify", change_after_check)
    with pytest.raises(ResearchError, match="while extending"):
        research.screen_history(plan, end=_at(5, 21), **options)
    assert study.info() == original
