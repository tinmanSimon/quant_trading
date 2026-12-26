"""Verify that extending a reviewed snapshot cannot silently replace earlier evidence."""

from dataclasses import replace
from datetime import UTC, date, datetime
import json
from pathlib import Path
import runpy

import pytest

from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.corporate_actions.providers.massive import NY


script = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "combine_massive_actions.py"))
combine = script["combine"]


def snapshot(end, starts, *events):
    coverage = tuple(ActionCoverage(symbol, date(2026, 12, day), date(2026, 12, end),
                                    source_basis="unadjusted", security_id=f"massive:{symbol}",
                                    other_events_status="unknown") for symbol, day in starts.items())
    return ActionSnapshot("massive", date(2026, 12, end), datetime(2026, 12, 25, tzinfo=UTC), coverage, events)


def dividend(symbol, day):
    return CorporateAction(f"dividends:{day}", symbol, "cash_dividend", datetime(2026, 12, day, tzinfo=NY),
                           security_id=f"massive:{symbol}", price_factor=.99, cash_amount=1.)


def test_combined_snapshot_is_replayable_and_preserves_reviewed_non_cash_event(tmp_path):
    terms = '{"split_from": 4.0, "split_to": 5.0}'
    corrected = CorporateAction("splits:1", "OLD", "warrant_distribution", datetime(2026, 12, 10, tzinfo=NY),
                                security_id="massive:OLD",
                                details=f"Original Massive record stock_dividend with terms {terms}. Report only.")
    vendor = replace(corrected, event_type="stock_dividend", share_ratio=1.25, price_factor=.8, details=terms)
    reviewed = snapshot(22, {"OLD": 5, "PREV": 1}, corrected, dividend("OLD", 22))
    extension = snapshot(24, {"PREV": 23, "OLD": 23}, dividend("OLD", 23))
    new = snapshot(24, {"OLD": 1, "NEW": 7}, dividend("NEW", 9), dividend("OLD", 3), vendor,
                   replace(dividend("OLD", 22), details="Later metadata"), dividend("OLD", 23))
    evidence = SnapshotStore(tmp_path / "source")
    output = tmp_path / "result"
    args = ["--reviewed", str(evidence.save(reviewed)), "--extension", str(evidence.save(extension)),
            "--new", str(evidence.save(new)), "--output-dir", str(output)]
    for _ in range(2):
        assert script["main"](args) == 0
    summary = json.loads((output / "combined_summary.json").read_text())
    assert summary["counts"] == {"requested": 3, "included": 3, "failed": 0, "events": 5, "report_only_events": 1}
    loaded = SnapshotStore.load(summary["snapshot_path"])
    assert loaded.checksum == summary["snapshot_checksum"]
    assert loaded.reference_date == extension.reference_date
    assert loaded.coverage_for("OLD").start == date(2026, 12, 1)
    assert loaded.coverage_for("PREV").end == date(2026, 12, 24)
    assert loaded.events_for("OLD") == (dividend("OLD", 3), corrected, dividend("OLD", 22), dividend("OLD", 23))
    assert loaded.events_for("NEW") == (dividend("NEW", 9),)
    assert SnapshotStore.load(args[1]) == reviewed
    revision = replace(vendor, share_ratio=2., price_factor=.5, details='{"split_from": 4.0, "split_to": 8.0}')
    changed = replace(new, events=tuple(revision if e == vendor else e for e in new.events))
    _, checked = combine(reviewed, extension, changed)
    assert "Conflicting terms" in checked["failures"]["OLD"]


def test_missing_failed_or_gapped_evidence_does_not_create_coverage():
    reviewed = snapshot(22, {"MISSING": 1, "GAP": 1, "FAILED": 1}, dividend("GAP", 21))
    extension = snapshot(24, {"GAP": 24, "FAILED": 23, "ORPHAN": 23})
    failed = replace(extension.coverage_for("FAILED"), status="error", details="Download failed")
    extension = replace(extension, coverage=tuple(failed if c.symbol == "FAILED" else c for c in extension.coverage))
    result, summary = combine(reviewed, extension, snapshot(24, {"GOOD": 1}))
    assert [r.symbol for r in result.coverage] == ["GOOD"]
    assert not result.events
    failures = summary["failures"]
    assert "gap" in failures["GAP"]
    assert "Download failed" in failures["FAILED"]
    assert "No evidence" in failures["MISSING"]
    assert "no underlying history" in failures["ORPHAN"]


@pytest.mark.parametrize("incoming", [
    (), (replace(dividend("A", 18), price_factor=.95),), (replace(dividend("A", 18), status="pending"),),
    (replace(dividend("A", 18), security_id="massive:X"),), (dividend("A", 25),),
    (dividend("A", 18), replace(dividend("A", 18), event_id="second")),
])
def test_conflicting_or_unverified_overlaps_are_quarantined(incoming):
    reviewed = snapshot(22, {"A": 5}, dividend("A", 18))
    result, summary = combine(reviewed, snapshot(24, {}), snapshot(24, {"A": 1}, *incoming))
    assert not result.coverage and not result.events
    assert set(summary["failures"]) == {"A"}


def test_invalid_snapshot_inputs_fail_before_combining():
    reviewed = snapshot(22, {"A": 3})
    extension = snapshot(24, {"A": 23})
    with pytest.raises(ValueError, match="reference date"):
        combine(reviewed, extension, snapshot(23, {"NEW": 1}))
    with pytest.raises(ValueError, match="Massive"):
        combine(replace(reviewed, source="other"), extension, snapshot(24, {}))
    with pytest.raises(ValueError, match="without coverage"):
        combine(reviewed, extension, snapshot(24, {}, dividend("B", 2)))
