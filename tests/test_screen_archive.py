"""Archived decisions remain inspectable without importing their Python definitions."""

from contextlib import closing
from dataclasses import replace
import sqlite3

import polars as pl
import pytest

from research import Research, ResearchError
from research.screening.archive import ScreenHistory, delete_history, list_histories
from research.simulation import Simulator
from test_screening import _at, _plan, _save, research


def _results(app, tmp_path):
    _save(app, "ABC", [8, 11, 12, 9])
    _save(app, "XYZ", [20, 19, 16], stamps=[_at(2), _at(3), _at(5)])
    plan = _plan(tmp_path, """
        s.filter(Alpha("daily") > 10, id="gate")
        s.show("daily")
    """)
    return [(_at(i, 21), {plan.id: app.screen(plan, tickers=["ABC", "XYZ"], as_of=_at(i, 21))})
            for i in [2, 3, 4, 5]]


def test_history_roundtrip_without_code_keeps_evidence_and_events(research, tmp_path):
    rows = _results(research, tmp_path)
    history = ScreenHistory(research, "daily", metadata={"label": "Daily"})
    assert history.info()["generation"] == 0
    inputs = {"sample": {"x": (1., 2.), "clock": rows[1][0]}}
    assert history.append([rows[0], (*rows[1], "observed", inputs), *rows[2:]]) == 4
    first = history.info()
    assert history.append(rows) == 0
    assert history.info() == first
    assert history.inputs("sample", rows[1][0]) == inputs["sample"]
    assert history.inputs("sample", rows[0][0]) is None
    (tmp_path / "examples/screens.py").write_text("raise Exception('never execute me')")
    assert research.clear_screen_cache()
    restarted = Research(tmp_path / "data", tmp_path / "runs")
    restored = ScreenHistory(restarted, "daily")
    recovered = restored.result("sample", rows[1][0])
    assert recovered.frame.equals(rows[1][1]["sample"].frame)
    assert recovered.explain("ABC") == rows[1][1]["sample"].explain("ABC")
    assert restored.decisions["origin"].to_list() == ["replay", "observed", "replay", "replay"]
    assert restored.events.filter(pl.col("ticker") == "ABC")["change"].to_list() == [
        "baseline", "entered", "still_matched", "exited"]
    assert restored.events.filter(pl.col("ticker") == "XYZ")["change"].to_list() == [
        "baseline", "still_matched", "unavailable", "newly_evaluable"]
    assert restored.episodes.select("ticker", "observations", "status").rows() == [
        ("XYZ", 2, "unavailable"), ("ABC", 2, "exited"), ("XYZ", 1, "open")]
    assert list_histories(restarted) == [first]
    assert delete_history(restarted, "daily")
    assert list_histories(restarted) == []


def test_corrections_preserve_original_and_rebuild_transitions(research, tmp_path):
    rows = _results(research, tmp_path)
    history = ScreenHistory(research, "daily")
    history.append(rows)
    stamp, batch = rows[1]
    result = batch["sample"]
    later = replace(result, as_of=_at(3, 22))
    assert history.append([(later.as_of, {"sample": later})]) == 0
    correction = replace(later, frame=later.frame.with_columns(pl.lit(False).alias("matched")))
    assert history.append([(later.as_of, {"sample": correction})]) == 1
    assert history.result("sample", stamp, revision=1).frame.equals(result.frame)
    assert history.result("sample", stamp).frame.equals(correction.frame)
    assert history.revisions.height == 5 and history.decisions.height == 4
    assert history.events.filter(pl.col("ticker") == "ABC")["change"].to_list() == [
        "baseline", "still_unmatched", "entered", "exited"]


def test_interrupted_chunk_missing_metadata_and_competing_writers(research, tmp_path):
    rows = _results(research, tmp_path)
    history = ScreenHistory(research, "daily")
    metadata = {"label": "before"}

    def changes():
        yield rows[0]
        metadata["label"] = "after"

    def interrupted():
        yield rows[1]
        raise RuntimeError("interrupted")

    history.append(changes(), metadata=metadata, expected_generation=0)
    assert history.metadata == {"label": "after"}
    first = history.info()
    with pytest.raises(RuntimeError, match="interrupted"):
        history.append(interrupted())
    assert history.info() == first
    history.append([], metadata={"label": "new"}, expected_generation=first["generation"])
    assert history.metadata == {"label": "new"}
    with pytest.raises(ResearchError, match="another session"):
        history.append(rows, expected_generation=first["generation"])
    history.delete()
    with pytest.raises(ResearchError, match="another session"):
        history.append(rows, expected_generation=first["generation"])


def test_archive_rejects_damaged_evidence(research, tmp_path):
    rows = _results(research, tmp_path)
    history = ScreenHistory(research, "daily")
    history.append(rows)
    with closing(sqlite3.connect(history.path)) as db, db:
        db.execute("UPDATE decisions SET result=zeroblob(4)")
    with pytest.raises(ResearchError, match="checksum"):
        history.result("sample", rows[0][0])


def test_simulation_views_cannot_see_or_change_later_history(research, tmp_path):
    _save(research, "ABC", [8, 11])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 10)')
    sim = Simulator(research)
    run = sim.start(start=_at(2, 21), layer="raw", provider="yahoo")
    early = sim.research(run)
    later = sim.research(sim.advance(run, 1, "day"))
    first = ScreenHistory(early, "sample")
    first.append([(_at(2, 21), {"sample": early.screen(plan, tickers=["ABC"])})])
    batch = {"sample": later.screen(plan, tickers=["ABC"])}
    ScreenHistory(later, "sample").append([(_at(3, 21), batch)])
    assert first.info()["decisions"] == 1 and first.decisions.height == 1
    assert list_histories(research) == []
    with pytest.raises(ResearchError, match="clock"):
        first.result("sample", _at(3, 21))
    with pytest.raises(ResearchError, match="clock"):
        first.append([(_at(3, 21), batch)])
    with pytest.raises(ResearchError, match="older"):
        first.delete()
