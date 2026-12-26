"""Reconcile immutable evidence for the 2026-12-24 Massive adjustment basis."""

from dataclasses import replace
from datetime import datetime, date
from hashlib import sha256
import csv
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from combine_massive_actions import combine
from segment_massive_actions import segment
from review_continuity import reconcile
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, SnapshotStore, SUPPORTED_TYPES
from data_pipeline.corporate_actions.providers.massive import _dividends, _split
from data_pipeline.processing.processors.price_adjustment.factors import build_schedule
from data_pipeline.processing.processors.price_adjustment.validation import EXCHANGE_ZONE

ROOT = Path(".local/massive-combined-2026-12-25")
OUT = Path(__file__).parent
REFERENCE = date(2026, 12, 24)
STORE = SnapshotStore(ROOT / "evidence")


def read(label):
    return STORE.load(json.loads((ROOT / f"{label}.json").read_text())["snapshot"])


def retry(label):
    main, recovered = read(label), read(label + "-retries")
    assert main.reference_date == recovered.reference_date == REFERENCE
    for part in recovered.coverage:
        before = main.coverage_for(part.symbol)
        assert before.status != "complete" and not main.events_for(part.symbol) and part.start == before.start
    return replace(main, coverage=tuple(recovered.coverage_for(c.symbol) or c for c in main.coverage),
                   events=main.events + recovered.events, fetched_at=max(main.fetched_at, recovered.fetched_at))


def append(main, other):
    assert main.reference_date == other.reference_date == REFERENCE
    assert not {c.symbol for c in main.coverage}.intersection(c.symbol for c in other.coverage)
    return replace(main, coverage=main.coverage + other.coverage, events=main.events + other.events,
                   fetched_at=max(main.fetched_at,other.fetched_at))


def recover_disjoint():
    """Only use the holder with unambiguous distributions on each side of the reuse."""
    payload = (ROOT / "exceptions.json").read_bytes()
    source = json.loads(payload)
    records, events, times = [], [], []
    for line in csv.DictReader((OUT / 'listing-status.csv').open()):
        local = line['local_symbol']
        if local not in ('ALPS_2025', 'OXLCM_2024'):
            continue
        sym = line['ticker']
        data = source[sym]
        first = date.fromisoformat(line['start'] or data['start'])
        last = date.fromisoformat(line['end'] or data['end'])
        assert data['start'] <= str(first) <= str(last) <= data['end'] == str(REFERENCE)
        times.append(datetime.fromisoformat(data['fetched_at']))
        key = f"massive:window:{sym}:{local}"
        assert all(r['ticker']==sym for name in ('splits','dividends') for r in data[name])
        splits = [(date.fromisoformat(r['execution_date']),r) for r in data['splits']]
        dividends = [(date.fromisoformat(r['ex_dividend_date']),r) for r in data['dividends']]
        selected = [(day,r) for day,r in dividends if first <= day <= last]
        if local == 'ALPS_2025':
            assert not selected and len(splits)==1 and first<=splits[0][0]<=last
            events.append(_split(local,key,*splits[0]))
            note = 'One verified reverse split. The disputed 2023 dividends belong to a prior holder.'
        else:
            assert not splits and len(selected)==30 and len(set(d for d,_ in selected))==30
            # Divide out all subsequent distributions. The lowest cumulative value for
            # the first later group precedes both later payments. Do not book either.
            following = [(d,r) for d,r in dividends if d>last]
            next_day = min(d for d,r in following)
            boundary = min((r for d,r in following if d==next_day), key=lambda r:r['historical_adjustment_factor'])
            assert next_day == date(2026,4,16) and boundary['historical_adjustment_factor']==0.928058
            terms = list(_dividends(local,key,selected+[(next_day,boundary)],last,set(),None))
            assert len(terms)==30 and all(t.cash_amount==0.140625 for t in terms)
            assert abs(max(terms, key=lambda e: e.effective_at).price_factor-(1-0.140625/25.0499))<1e-6
            events.extend(terms)
            note = '30 distinct monthly dividends. Last factor matched prior close $25.0499. No 2026 payments applied.'
        records.append(ActionCoverage(local, first, REFERENCE, source_basis='unadjusted', security_id=key,
            other_events_status='unknown',details=f"{sym} through {REFERENCE}, restricted to {first} through {last}. {note} Evidence {sha256(payload).hexdigest()}"))
    assert len(records)==2
    return ActionSnapshot("massive", REFERENCE, max(times), tuple(records), tuple(events))


def main():
    old = STORE.load(next(Path("data/corporate_actions").glob("9179bec7f445*.json")))
    extension = retry("extension")
    new = append(retry("new"), read("mixed"))
    merged, audit = combine(old, extension, new)
    manual = read("exceptions-reviewed")
    assert all(c.symbol in audit['failures'] for c in manual.coverage)
    merged = append(merged, manual)
    inputs = [old, extension, new, manual, merged]
    for part in inputs:
        STORE.save(part)
    audit['reviewed_recoveries'] = [c.symbol for c in manual.coverage]
    (OUT / "combination.json").write_text(json.dumps(audit,indent=2,default=str)+"\n")
    split, details = segment(merged, (OUT / "action-windows.csv").read_bytes())
    assert all(problem=='No verified source action coverage.' for problem in details['failures'].values())
    scoped = recover_disjoint()
    STORE.save(scoped)
    provisional = append(split, scoped)
    final = reconcile(provisional, OUT)
    details.update(provisional=provisional.checksum,
                   final_report_only=sum(e.event_type not in SUPPORTED_TYPES for e in final.events))
    assert all(c.status=='complete' and c.end==REFERENCE for c in final.coverage)
    for c in final.coverage:
        events=final.events_for(c.symbol)
        assert all(e.security_id==c.security_id and c.start<=e.effective_at.astimezone(EXCHANGE_ZONE).date()<=REFERENCE for e in events)
        build_schedule(events, 'bar_start')
    previous = [e for e in old.events if e.event_type not in SUPPORTED_TYPES]
    assert len(previous)==17 and all(e in final.events_for(e.symbol) for e in previous)
    path=STORE.save(final)
    assert STORE.load(path).checksum==final.checksum
    metadata = Path("data/metadata/listing_status")
    metadata.mkdir(parents=True, exist_ok=True)
    for name, ext in [("listing-status.csv", ".csv"), ("aliases/aliases-published.csv", ".aliases.csv")]:
        target = metadata / (final.checksum + ext)
        content = (OUT / name).read_bytes()
        if not target.exists():
            with target.open("xb") as file:
                file.write(content)
        assert target.read_bytes() == content
    details.update(final_snapshot=str(path), snapshot_checksum=final.checksum, manual_checksum=manual.checksum,
                   scoped_checksum=scoped.checksum, total_instruments=len(final.coverage),
                   total_events=len(final.events), previous_corrections=len(previous))
    print(path,details["counts"],len(final.coverage),len(final.events),flush=True)
    (OUT / 'segmentation.json').write_text(json.dumps(details,indent=2,default=str)+'\n')
    (ROOT / 'ready.json').write_text(json.dumps(dict(snapshot=str(path),checksum=final.checksum),indent=2))
    names={c.symbol for c in final.coverage}
    for tf in ('15m','1d'):
        targets=(OUT/'aliases'/f'{tf}-planned.txt').read_text().strip().split(', ')
        failed=set(targets)-names
        print(tf,'attempt',len(targets),'covered',len(targets)-len(failed), 'uncovered',sorted(failed))
    print('events outside windows',[(r['symbol'],r['event_type']) for r in details['skipped_events']])


if __name__ == '__main__':
    main()
