"""Extend a reviewed Massive snapshot and combine it with new ticker histories.

All three inputs are checksum-verified SnapshotStore files. The extension covers
the days after the review. The new file covers each added ticker from its first
required day and can also add earlier history to a reviewed ticker.
"""

import argparse
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path

from data_pipeline.corporate_actions import (
    ActionSnapshot, CASH_DIVIDEND_TYPES, SPLIT_TYPES, SUPPORTED_TYPES, SnapshotStore,
)
from data_pipeline.corporate_actions.providers.massive import HISTORY_START, NY
from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing.processors.price_adjustment.factors import build_schedule


def _day(event):
    return event.effective_at.astimezone(NY).date()


def _checked_part(snapshot, symbol, reviewed):
    record = snapshot.coverage_for(symbol)
    if record.status != "complete":
        raise ValueError(f"{record.status} coverage. {record.details}")
    if (record.source_basis != "unadjusted" or record.security_id != f"massive:{symbol}"
            or record.end != snapshot.reference_date or record.start < HISTORY_START):
        raise ValueError("Invalid source basis, identity or coverage bounds.")
    events = snapshot.events_for(symbol)
    seen = set()
    for event in events:
        day = _day(event)
        if (event.status != "apply" or event.security_id != record.security_id
                or not record.start <= day <= record.end):
            raise ValueError(f"Unverified event {event.event_id}.")
        if event.event_type not in SUPPORTED_TYPES:
            if not reviewed or event.price_factor is not None or event.share_ratio is not None:
                raise ValueError(f"Unreviewed classification for {event.event_id}.")
            continue
        key = day, event.event_type in SPLIT_TYPES
        if (key in seen or event.price_factor is None
                or event.event_type in CASH_DIVIDEND_TYPES and event.cash_amount is None):
            raise ValueError(f"Duplicate or incomplete event on {day}.")
        seen.add(key)
    return record, events


def _same_terms(prior, incoming):
    # A reviewed noncash distribution can retain Massive's split ID. Keep
    # that classification only if its recorded original terms still match.
    if (prior.event_type not in SUPPORTED_TYPES and incoming.event_type in SPLIT_TYPES
            and prior.effective_at == incoming.effective_at):
        terms = f"Original Massive record {incoming.event_type} with terms {incoming.details}. Report only."
        return bool(incoming.details) and prior.details.endswith(terms)
    return prior == replace(incoming, details=prior.details, source_ref=prior.source_ref)


def _join(record, events, incoming, additions):
    first, last = max(record.start, incoming.start), min(record.end, incoming.end)
    if first > last + timedelta(days=1):
        raise ValueError(f"Coverage gap after {last}.")
    previous = {e.event_id: e for e in events if first <= _day(e) <= last}
    overlap = {e.event_id: e for e in additions if first <= _day(e) <= last}
    if previous.keys() != overlap.keys():
        raise ValueError(f"Event IDs disagree in the overlap from {first} to {last}.")
    for key, event in previous.items():
        if not _same_terms(event, overlap[key]):
            raise ValueError(f"Conflicting terms for {key} on {_day(event)}.")
    combined = events + tuple(e for e in additions if e.event_id not in overlap)
    if len({event.event_id for event in combined}) != len(combined):
        raise ValueError("Event ID reused across separate date ranges.")
    return replace(record, start=min(record.start, incoming.start), end=max(record.end, incoming.end),
                   other_events_status="unknown"), combined


def combine(reviewed, extension, new):
    """Return one adjustment snapshot plus an audit of included and rejected symbols."""
    inputs = {"reviewed": reviewed, "extension": extension, "new": new}
    reference = extension.reference_date
    if new.reference_date != reference or reference <= reviewed.reference_date:
        raise ValueError("Extension and new evidence need the same later reference date.")
    for name, snapshot in inputs.items():
        if snapshot.source != "massive" or snapshot.methodology_version != "1":
            raise ValueError(f"{name} must be a Massive v1 snapshot.")
        if snapshot.fetched_at.astimezone(NY).date() < snapshot.reference_date:
            raise ValueError(f"{name} claims coverage after retrieval.")
        if any(snapshot.coverage_for(event.symbol) is None for event in snapshot.events):
            raise ValueError(f"{name} contains events without coverage records.")

    symbols = {record.symbol for snapshot in inputs.values() for record in snapshot.coverage}
    records, events, failures = [], [], {}
    for symbol in sorted(symbols):
        try:
            if not reviewed.coverage_for(symbol) and not new.coverage_for(symbol):
                raise ValueError("Extension has no underlying history.")
            record = None
            for snapshot in (reviewed, new, extension):
                if snapshot.coverage_for(symbol) is None:
                    continue
                part, additions = _checked_part(snapshot, symbol, snapshot is reviewed)
                if record is None:
                    record, merged = part, additions
                else:
                    # Check even events that will be superseded by a prior review.
                    build_schedule(additions, "bar_start")
                    record, merged = _join(record, merged, part, additions)
            if record.end != reference:
                raise ValueError(f"No evidence through {reference}.")
            build_schedule(merged, "bar_start")
        except (ValueError, ProcessingError) as error:
            failures[symbol] = str(error)
            continue
        records.append(record)
        events.extend(merged)

    result = ActionSnapshot("massive", reference, max(s.fetched_at for s in inputs.values()),
                            tuple(records), tuple(events))
    summary = {
        "reference_date": reference.isoformat(),
        "input_checksums": {name: snapshot.checksum for name, snapshot in inputs.items()},
        "counts": {"requested": len(symbols), "included": len(records), "failed": len(failures),
                   "events": len(events),
                   "report_only_events": sum(e.event_type not in SUPPORTED_TYPES for e in events)},
        "failures": failures,
    }
    return result, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("reviewed", "extension", "new", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    result, summary = combine(*(SnapshotStore.load(path) for path in (args.reviewed, args.extension, args.new)))
    args.output_dir.mkdir(parents=True, exist_ok=True)
    if result.coverage:
        path = SnapshotStore(args.output_dir).save(result)
        if SnapshotStore.load(path).checksum != result.checksum:
            raise ValueError("Saved snapshot differs from the merged evidence.")
        summary.update(snapshot_path=str(path), snapshot_checksum=result.checksum)
    report = args.output_dir / "combined_summary.json"
    report.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({**summary["counts"], "snapshot_path": summary.get("snapshot_path"), "report": str(report)}))
    return 0 if result.coverage else 1


if __name__ == "__main__":
    raise SystemExit(main())
