"""Assign verified Massive actions to disjoint local histories of reused tickers.

The CSV window bounds are inclusive New York dates. Blank bounds are open.
Delisting and OTC dates describe a window but do not cut it short. Only start,
end and include determine which actions apply. No vendor calls are made.
"""

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import asdict, replace
from datetime import date, timedelta
from hashlib import sha256
import io
import json
from pathlib import Path

from data_pipeline.corporate_actions import SnapshotStore, SUPPORTED_TYPES
from data_pipeline.corporate_actions.providers.massive import NY


FIELDS = {"ticker", "local_symbol", "start", "end", "delisted_on", "otc_start", "classification", "include", "notes"}
DAY = timedelta(days=1)


def _read_windows(payload):
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8-sig"), newline=""))
    if not reader.fieldnames or not FIELDS.issubset(reader.fieldnames):
        raise ValueError(f"Missing window columns: {sorted(FIELDS.difference(reader.fieldnames or []))}")
    groups = defaultdict(list)
    for row in reader:
        if None in row or any(row[field] is None for field in FIELDS):
            raise ValueError(f"Malformed window at line {reader.line_num}.")
        row = {field: row[field].strip() for field in FIELDS}
        if not row["ticker"]:
            raise ValueError(f"Missing source ticker at line {reader.line_num}.")
        groups[row["ticker"]].append(row)
    if not groups:
        raise ValueError("No identity windows supplied.")
    return groups


def _validate_windows(ticker, rows, aliases, reserved):
    windows = []
    for row in rows:
        if row["include"] not in ("0", "1"):
            raise ValueError("Include must be 0 or 1.")
        alias = row["local_symbol"]
        start = date.fromisoformat(row["start"]) if row["start"] else date.min
        end = date.fromisoformat(row["end"]) if row["end"] else date.max
        if start > end:
            raise ValueError(f"Reversed window for {alias}.")
        if row["include"] == "1":
            if not alias or alias != alias.upper() or "," in alias or any(c.isspace() for c in alias):
                raise ValueError(f"Invalid local symbol {alias!r}.")
            if aliases[alias] != 1 or alias != ticker and alias in reserved:
                raise ValueError(f"Local symbol collision for {alias}.")
            if alias == ticker and (len(rows) != 1 or row["start"] or row["end"]):
                raise ValueError("A limited history needs its own local symbol.")
        windows.append((start, end, row))
    windows.sort(key=lambda item: item[0])
    if any(right[0] <= left[1] for left, right in zip(windows, windows[1:])):
        raise ValueError("Overlapping inclusive identity windows.")
    return windows


def segment(snapshot, payload):
    if snapshot.source != "massive" or snapshot.methodology_version != "1":
        raise ValueError("Expected the combined Massive v1 snapshot.")
    if any(record.status != "complete" or record.end != snapshot.reference_date
           or record.source_basis != "unadjusted" or not record.security_id for record in snapshot.coverage):
        raise ValueError("Expected complete unadjusted evidence through the shared reference date.")
    groups = _read_windows(payload)
    aliases = Counter(row["local_symbol"] for rows in groups.values() for row in rows if row["include"] == "1")
    reserved = set(groups) | {c.symbol for c in snapshot.coverage}
    records = [c for c in snapshot.coverage if c.symbol not in groups]
    events = [e for e in snapshot.events if e.symbol not in groups]
    failures, assigned, skipped, gaps, no_coverage, excluded = {}, [], [], [], [], []
    for ticker, rows in sorted(groups.items()):
        record = snapshot.coverage_for(ticker)
        original = snapshot.events_for(ticker)
        retained = set()
        try:
            windows = _validate_windows(ticker, rows, aliases, reserved)
            if record is None:
                raise ValueError("No verified source action coverage.")
            if any(e.security_id != record.security_id or e.status != "apply"
                   or not record.start <= e.effective_at.astimezone(NY).date() <= record.end for e in original):
                raise ValueError("Source events do not match the verified identity and dates.")
        except ValueError as error:
            failures[ticker] = str(error)
        else:
            cursor = record.start
            for first, last, row in windows:
                start, end = max(record.start, first), min(record.end, last)
                if start > end:
                    no_coverage.append(row)
                    continue
                if cursor < start:
                    gaps.append(dict(ticker=ticker, start=str(cursor), end=str(start - DAY)))
                cursor = end + DAY
                if row["include"] == "0":
                    excluded.append(row)
                    continue
                alias = row["local_symbol"]
                mapped = record
                if alias != ticker:
                    # The vendor history was checked through the shared reference
                    # date. Later holders of this ticker cannot affect this alias.
                    details = (f"Local identity {alias} uses {ticker} actions from {start} through {end} "
                               f"inclusive in New York. Source checked through {record.end}. Actions outside "
                               f"this window do not apply to this identity. {record.details}")
                    mapped = replace(record, symbol=alias, start=start, details=details,
                                     security_id=f"massive:window:{ticker}:{alias}")
                records.append(mapped)
                selected = [e for e in original if start <= e.effective_at.astimezone(NY).date() <= end]
                events.extend(replace(e, symbol=alias, security_id=mapped.security_id) for e in selected)
                retained.update(e.event_id for e in selected)
                assigned.append(dict(ticker=ticker, local_symbol=alias, start=str(start), end=str(end),
                                     security_id=mapped.security_id, events=len(selected)))
            if cursor <= record.end:
                gaps.append(dict(ticker=ticker, start=str(cursor), end=str(record.end)))
        for event in original:
            if event.event_id not in retained:
                skipped.append(dict(**asdict(event), reason=failures.get(ticker, "Outside included windows")))

    if len(events) + len(skipped) != len(snapshot.events):
        raise ValueError("Action reconciliation failed.")
    result = replace(snapshot, coverage=tuple(records), events=tuple(events))
    summary = {
        "source_checksum": snapshot.checksum, "windows_sha256": sha256(payload).hexdigest(),
        "reference_date": str(result.reference_date),
        "counts": {"coverage": len(records), "events": len(events), "failed": len(failures),
                   "report_only_events": sum(e.event_type not in SUPPORTED_TYPES for e in events),
                   "skipped_events": len(skipped), "unassigned_ranges": len(gaps),
                   "windows_without_coverage": len(no_coverage), "excluded_windows": len(excluded)},
        "failures": failures, "windows_without_coverage": no_coverage, "excluded_windows": excluded,
        "assigned": assigned, "unassigned_ranges": gaps, "skipped_events": skipped,
    }
    return result, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("snapshot", "windows", "output-dir"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    snapshot = SnapshotStore.load(args.snapshot)
    result, summary = segment(snapshot, args.windows.read_bytes())
    args.output_dir.mkdir(parents=True, exist_ok=True)
    if result.coverage:
        path = SnapshotStore(args.output_dir).save(result)
        if SnapshotStore.load(path).checksum != result.checksum:
            raise ValueError("Saved snapshot differs from the segmented evidence.")
        summary.update(snapshot_path=str(path), snapshot_checksum=result.checksum)
    report = args.output_dir / "segmented_summary.json"
    report.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({**summary["counts"], "snapshot_path": summary.get("snapshot_path"), "report": str(report)}))
    return 0 if result.coverage else 1


if __name__ == "__main__":
    raise SystemExit(main())
