"""Verify that two issuers using a ticker cannot adjust each other's bars."""

from dataclasses import replace
from datetime import UTC, date, datetime
import json
from pathlib import Path
import runpy

import pytest

from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.corporate_actions.providers.massive import NY
from data_pipeline.processing import DataContract
from data_pipeline.processing.processors.price_adjustment.validation import validate_symbol


script = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "segment_massive_actions.py"))
segment = script["segment"]
header = "ticker,local_symbol,start,end,delisted_on,otc_start,classification,include,notes\n"
reference = date(2026, 12, 24)


def _snapshot():
    coverage = tuple(ActionCoverage(s, date(2026, 12, 1), reference, source_basis="unadjusted",
                                    security_id=f"massive:{s}", other_events_status="unknown")
                     for s in ("ABC", "UNCHANGED"))
    events = tuple(CorporateAction(f"dividends:{day}", "ABC", "cash_dividend",
                                   datetime(2026, 12, day, tzinfo=NY), security_id="massive:ABC",
                                   cash_amount=1., price_factor=.99)
                   for day in (4, 8, 11, 14, 24))
    reviewed = CorporateAction("splits:1", "ABC", "warrant_distribution", datetime(2026, 12, 5, tzinfo=NY),
                               security_id="massive:ABC", details="Reviewed.", source_ref="Issuer terms")
    other = replace(events[0], symbol="UNCHANGED", security_id="massive:UNCHANGED")
    return ActionSnapshot("massive", reference, datetime(2026, 12, 25, tzinfo=UTC), coverage,
                          (*events, reviewed, other))


def test_isolated_histories_retain_otc_events_and_ignore_later_issuers(tmp_path):
    source = _snapshot()
    path = SnapshotStore(tmp_path / "source").save(source)
    windows = tmp_path / "windows.csv"
    windows.write_text(header +
                       "ABC,ABC_NEW,2026-12-14,,,,reused,1,second\n"
                       "ABC,ABC_OLD,,2026-12-08,2026-12-05,2026-12-06,OTC,1,first\n")
    target = tmp_path / "out"
    assert script["main"](["--snapshot", str(path), "--windows", str(windows), "--output-dir", str(target)]) == 0
    report = json.loads((target / "segmented_summary.json").read_text())
    result = SnapshotStore.load(report["snapshot_path"])
    assert report["snapshot_checksum"] == result.checksum and report["source_checksum"] == source.checksum
    assert not result.coverage_for("ABC") and not result.events_for("ABC")
    assert result.coverage_for("UNCHANGED") == source.coverage_for("UNCHANGED")
    assert result.events_for("UNCHANGED") == source.events_for("UNCHANGED")
    old, new = (result.coverage_for(symbol) for symbol in ("ABC_OLD", "ABC_NEW"))
    assert old.end == new.end == result.reference_date == reference
    assert old.start == date(2026, 12, 1) and new.start == date(2026, 12, 14)
    assert "2026-12-08" in old.details
    assert old.security_id != new.security_id
    assert result.events_for("ABC_OLD") == tuple(replace(e, symbol=old.symbol, security_id=old.security_id)
                                                  for e in source.events_for("ABC")[:3])
    assert report["counts"]["report_only_events"] == 1
    assert [e["event_id"] for e in report["skipped_events"]] == ["dividends:11"]
    assert report["unassigned_ranges"] == [{"ticker": "ABC", "start": "2026-12-09", "end": "2026-12-13"}]
    later = validate_symbol(result, new.symbol, datetime(2026, 12, 14, tzinfo=UTC),
                            datetime(2026, 12, 24, tzinfo=UTC), DataContract("1d"))
    assert [e.event_id for e in later] == ["dividends:24"]
    assert SnapshotStore.load(path) == source


def test_unbounded_identity_unchanged_and_missing_symbol_is_flagged():
    source = _snapshot()
    result, report = segment(source, (header + "ABC,ABC,,,2026-12-05,2026-12-06,OTC,1,\n"
                                      "NONE,NONE,,,,,missing,1,\n").encode())
    assert result == source
    assert set(report["failures"]) == {"NONE"}


def test_explicit_exclusion_and_window_outside_evidence():
    source = _snapshot()
    result, report = segment(source, (header + "ABC,ABC_EARLY,,2026-11-30,,,old,1,\n"
                                      "ABC,,2026-12-01,2026-12-13,,,uncertain,0,\n"
                                      "ABC,ABC_NEW,2026-12-14,,,,new,1,\n").encode())
    assert not result.coverage_for("ABC_EARLY")
    assert result.coverage_for("ABC_NEW")
    assert len(report["skipped_events"]) == 4 and not report["unassigned_ranges"]
    assert report["windows_without_coverage"][0]["local_symbol"] == "ABC_EARLY"
    assert report["excluded_windows"][0]["classification"] == "uncertain"


@pytest.mark.parametrize("rows", [
    "ABC,ABC_OLD,,2026-12-14,,,old,1,\nABC,ABC_NEW,2026-12-14,,,,new,1,\n",
    "ABC,UNCHANGED,,,,,collision,1,\n",
    "ABC,ABC_OLD,,2026-12-08,,,old,1,\nABC,ABC_OLD,2026-12-10,,,,new,1,\n",
    "ABC,ABC,2026-12-09,,,,unsafe,1,\n",
    "ABC,ABC_NEW,2026-12-09,2026-12-02,,,reversed,1,\n",
    "ABC,ABCw,,,,,case,1,\n",
])
def test_invalid_windows_drop_unsegmented_series_and_report_all_skipped_events(rows):
    source = _snapshot()
    result, report = segment(source, (header + rows).encode())
    assert [c.symbol for c in result.coverage] == ["UNCHANGED"]
    assert set(report["failures"]) == {"ABC"}
    assert len(report["skipped_events"]) == len(source.events_for("ABC"))
