"""Compile the reviewed Massive histories without changing any vendor revision.

First run without --publish. The plan reserves IDs and a reproducible snapshot
timestamp locally, verifies every input file and assembles every history in
memory. --publish repeats this against the exact plan, saving only new records.
On an updated audit, supply --previous with the preceding master checksum.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import asdict
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
import hashlib
import io
import json
import math
import os
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

if __name__ == "__main__":
    os.environ.setdefault("POLARS_MAX_THREADS", "2")

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.corporate_actions.models import IN_KIND_DISTRIBUTION
from data_pipeline.quality import FetchQuality
from data_pipeline.security_history import HistorySource, assemble
from data_pipeline.security_master import (
    HISTORY_METHOD, HISTORY_PREFIX, Listing, SecurityMaster, allocate_ids, load_master,
)

DAY = date.fromisoformat
NY = ZoneInfo("America/New_York")
FEEDS = {"1d": "daily_days", "15m": "bars"}


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def freeze(path, payload):
    """Atomic and write-once. A retry must reproduce the original bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".histories-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temp, path)
        except FileExistsError:
            if path.read_bytes() != payload:
                raise ValueError(f"{path} already exists with different contents.")
    finally:
        os.unlink(temp)


def encode(value):
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode()


def save_table(path, records):
    out = io.StringIO(newline="")
    writer = None
    for row in records:
        if writer is None:
            writer = csv.DictWriter(out, fieldnames=row)
            writer.writeheader()
        writer.writerow(row)
    if writer is None:
        raise ValueError(f"No records to publish in {path}.")
    freeze(path, out.getvalue().encode())


def evidence(review, raw):
    audit = review / "audit-summary.json"
    baseline = review / "preservation-before.json"
    summary = json.loads(audit.read_text())
    for name, checksum in summary["sha256"].items():
        if Path(name).name != name or digest(review / name) != checksum:
            raise ValueError(f"The audited evidence has changed at {name}.")
    if digest(raw / "before.csv") != json.loads(baseline.read_text())["baseline_sha256"]:
        raise ValueError("The vendor catalog does not match the pre-review fingerprint.")
    fingerprint = hashlib.sha256(encode({p.name: digest(p) for p in (audit, baseline)})).hexdigest()
    return summary, fingerprint


def reserve(args, histories, fingerprint):
    local = args.output_dir / "allocation.json"
    ledgers = args.data_dir / "metadata" / "security_masters" / "allocations"
    canonical = ledgers / f"{fingerprint}.json"
    previous = load_master(args.data_dir, args.previous) if args.previous else None
    successions = {}
    corrections = args.review / "id-corrections.csv"
    if corrections.exists():
        checksums = json.loads((args.review / "audit-summary.json").read_text())["sha256"]
        if checksums.get(corrections.name) != digest(corrections):
            raise ValueError("The audit does not authenticate the proposed ID corrections.")
        for event in rows(corrections):
            key = event["audit"]
            if (not event["basis"].strip() or not event["source"].startswith("https://")
                    or key in successions or key not in histories):
                raise ValueError(f"Missing or ambiguous evidence for ID correction at {key}.")
            chain = histories[key]
            if not any(a["part"] == event["predecessor"] and b["part"] == event["successor"]
                       and b["source"] == event["source"] for a, b in zip(chain, chain[1:])):
                raise ValueError(f"ID correction is inconsistent with the timeline at {key}.")
            successions[key] = (event["keep"], event["retire"])
    saved = local if local.exists() else canonical
    if saved.is_file():
        record = json.loads(saved.read_text())
        if (record["evidence"] != fingerprint or record["previous"] != args.previous
                or set(record["ids"]) != set(histories)):
            raise ValueError("This allocation belongs to a different evidence set or parent.")
    else:
        if args.publish:
            raise ValueError("Run a plan first.")
        if previous is None and any(ledgers.glob("*.json")):
            raise ValueError("Choose --previous before allocating another generation of IDs.")
        record = {"evidence": fingerprint, "previous": args.previous, "ids": {},
                  "reviewed_at": datetime.now(UTC).isoformat()}
    spans = {k: [(r["ticker"], DAY(r["first"]), DAY(r["last"])) for r in v] for k, v in histories.items()}
    record["ids"] = allocate_ids(spans, previous=previous, assignments=record["ids"],
                                reviewed_successions=successions)
    if successions:
        record["retired_ids"] = {retire: keep for keep, retire in successions.values()}
    freeze(local, encode(record))
    if args.publish:
        freeze(canonical, encode(record))
    return record["ids"], datetime.fromisoformat(record["reviewed_at"])


def compile_master(review, ids, fingerprint, histories, audit):
    periods = []
    legs = {(key, row["n"]): row for key, chain in histories.items() for row in chain}
    for market in rows(review / "markets.csv"):
        key = market["audit"]
        leg = legs[key, market["pos"]]
        terminal = audit[key]["final_reported_end"] if market["end_date"] == audit[key]["last"] else ""
        if market["ticker"] != leg["ticker"] or not (
            leg["first"] <= market["start_date"] <= market["end_date"] <= leg["last"]
        ):
            raise ValueError(f"Inconsistent security window for {key}.")
        exit_date = market["effective"] if market["move"] == "listed_to_otc" else ""
        periods.append(Listing(
            ids[key], leg["ticker"], DAY(market["start_date"]), DAY(market["end_date"]),
            market["venue"], leg["local"], leg["first_name"], DAY(exit_date) if exit_date else None,
            market["evidence"] == "reported", leg["source"], DAY(terminal) if terminal else None,
        ))
    master = SecurityMaster(tuple(periods), fingerprint)
    if set(master.by_id) != set(ids.values()):
        raise ValueError("Master and audit have different security IDs.")
    return master


def benefits(row, sid, components):
    """One net share change and one total gross entitlement per security and ex-date."""
    shares, prior, cash, cash_factor = (Decimal(row[k]) for k in ("shares", "prior", "cash_usd", "cash_factor"))
    in_kind = Decimal(row.get("distribution_usd") or "0")
    residual = Decimal(row["residual_value"]) if row.get("residual_value") else None
    if row["disposition"] != "adjust" or shares <= 0 or prior <= 0 or cash < 0 or in_kind < 0:
        raise ValueError(f"Unverified terms at {row['audit']} {row['ex_date']}.")
    if residual is not None:
        if (residual <= 0 or cash <= 0 or in_kind or row["day"] != row["ex_date"]
                or not any(c.get("type") == "liquidation" for c in components)):
            raise ValueError(f"Unverified liquidation at {row['audit']} {row['ex_date']}.")
        # A trust distribution can exceed the last thinly traded price.
        # Reinvestment at the ex-close preserves the actual gross return.
        expected = residual / (residual + cash)
    else:
        expected = 1 - cash / prior
    if (expected <= in_kind / prior
            or not math.isclose(expected, cash_factor, rel_tol=1e-14)
            or not math.isclose((expected - in_kind / prior) / shares,
                                Decimal(row["price_factor"]), rel_tol=1e-14)
            or not row["prior_date"] < row["ex_date"] <= row["day"]):
        raise ValueError(f"Unverified terms at {row['audit']} {row['ex_date']}.")
    day = DAY(row["ex_date"])
    terms = dict(symbol=sid, security_id=sid, effective_at=datetime.combine(day, time.min, NY),
                 source_ref=row["sources"], details=f"{row['codes']} {row['ids']} {row['notes']}".strip())
    if shares != 1:
        kind = "reverse_split" if shares < 1 else "forward_split"
        if shares > 1 and any(x["type"] == "stock_dividend" for x in components):
            kind = "stock_dividend"
        yield CorporateAction(f"{day}-shares", event_type=kind, share_ratio=float(shares),
                              price_factor=float(1/shares), **terms)
    if cash > 0:
        special = residual is not None or any(x["reported_type"] == "special" for x in components)
        kind = "special_cash_dividend" if special else "cash_dividend"
        yield CorporateAction(f"{day}-cash", event_type=kind, cash_amount=float(cash),
                              reference_close=float(prior), price_factor=float(cash_factor),
                              residual_value=float(residual) if residual is not None else None, **terms)
    if in_kind:
        # Sequential factors avoid a cross-term with the cash adjustment.
        basis = prior - cash
        marks = [i for i in components if i.get("distribution_usd")]
        if not marks or not math.isclose(sum(Decimal(i["distribution_usd"]) for i in marks), in_kind,
                                         rel_tol=1e-14):
            raise ValueError(f"Unverified distribution value at {row['audit']} {day}.")
        yield CorporateAction(f"{day}-distribution", event_type=IN_KIND_DISTRIBUTION,
                              reference_close=float(basis), price_factor=float(1 - in_kind / basis), **terms)


def compile_snapshot(review, ids, master, reviewed_at, summary):
    first = min(p.start for p in master.listings)
    last = max(p.end for p in master.listings)
    events = []
    groups = defaultdict(list)
    for row in rows(review / "audited-events.csv"):
        if row["disposition"] == "disclose":
            sid = ids[row["audit"]]
            events.append(CorporateAction(
                event_id="reported-" + row["id"], symbol=sid, security_id=sid,
                effective_at=datetime.combine(DAY(row["ex_date"]), time.min, NY),
                event_type="reported_" + row["type"], source_ref=row["source"],
                details=f"{row['symbol']} {row['notes']}".strip(),
            ))
        elif row["disposition"] in ("adjust", "grouped"):
            groups[row["audit"], row["ex_date"]].append(row)
    for row in rows(review / "actions.csv"):
        components = groups[row["audit"], row["ex_date"]]
        if not components:
            raise ValueError(f"Action missing source records at {row['audit']} {row['ex_date']}.")
        events.extend(benefits(row, ids[row["audit"]], components))
    counts = Counter("shares" if e.share_ratio else "cash" if e.cash_amount else
                     "in_kind" if e.event_type == IN_KIND_DISTRIBUTION else "disclose" for e in events)
    if counts != Counter(shares=summary["shares"], cash=summary["cash"],
                         in_kind=summary.get("in_kind", 0), disclose=summary["records"]["disclose"]):
        raise ValueError(f"Action counts disagree with the review. {counts}")
    coverage = tuple(ActionCoverage(s, first, last, source_basis="unadjusted", security_id=s,
                                    other_events_status="partial") for s in ids.values())
    return ActionSnapshot("massive", last, reviewed_at, coverage, tuple(events), HISTORY_METHOD, master.checksum)


def listing_rows(ids, audit, master):
    for key, sid in sorted(ids.items()):
        r = audit[key]
        moves = [p for p in master.by_id[sid] if p.left_exchange]
        # The compact legacy columns describe the first move to OTC. Keep
        # subsequent exits and relistings in the full venue timeline too.
        exit_date = moves[0].left_exchange if moves else r["final_reported_end"] if r["last_market"] == "stocks" else ""
        evidence = ("reported" if moves[0].reported else "observed") if moves else "reported" if exit_date else ""
        yield dict(local_symbol=sid, include=1, delisted_on=exit_date, otc_start=r["first_otc"],
                   evidence=evidence, audit=key, path=r["path"], exits=r["left_exchange"],
                   resumed=r["listed_after_otc"], terminal=r["final_reported_end"], last_market=r["last_market"])


def export(args, master, ids, audit, snapshot):
    root = args.output_dir
    save_table(root / "security-master.csv", (dict(audit=k, **asdict(p)) for k, s in sorted(ids.items())
                                               for p in master.by_id[s]))
    save_table(root / "histories.csv", (dict(security_id=ids[k], **v) for k, v in sorted(audit.items())))
    save_table(root / "listing-status.csv", listing_rows(ids, audit, master))
    save_table(root / "tickers-2940-with-ids.csv",
               (dict(ticker=row["ticker"], security_ids=" | ".join(ids[k] for k in row["audit"].split(" | ")),
                     **{k: v for k, v in row.items() if k != "ticker"})
                for row in rows(args.review / "tickers-2940.csv")))
    if args.publish:
        master.save(args.data_dir)
        SnapshotStore(args.data_dir / "corporate_actions").save(snapshot)
        path = args.data_dir / "metadata" / "listing_status" / f"{snapshot.checksum}.csv"
        freeze(path, (root / "listing-status.csv").read_bytes())
        if load_master(args.data_dir, master.checksum) != master:
            raise ValueError("Security histories changed on readback.")


def source_index(app, args, ids):
    source, existing = {}, {}
    admitted = set(ids.values())
    for item in app.list_datasets(DataQuery(layer="raw", provider="massive")):
        if item.request.timeframe not in FEEDS:
            continue
        key = item.request.symbol, item.request.timeframe
        if key[0] in admitted:
            if key in existing:
                raise ValueError(f"Multiple current ID inputs for {key}.")
            existing[key] = item
        else:
            source[item.dataset_id] = item
    primary = {}
    for r in rows(args.raw / "before.csv"):
        if (r["layer"] != "raw" or r["provider"] != "massive" or r["timeframe"] not in FEEDS
                or r["active"] != "true"):
            continue
        key = r["symbol"], r["timeframe"]
        item = source[r["dataset_id"]]
        if (key in primary or key != (item.request.symbol, item.request.timeframe)
                or item.relative_path != r["relative_path"] or item.checksum_sha256 != r["sha256"]
                or item.request.price_adjustment != "unadjusted"):
            raise ValueError(f"Vendor revision changed or ambiguous for {key}.")
        primary[key] = item
    extras = defaultdict(list)
    for r in rows(args.review / "native.csv"):
        if Path(r["file"]).name != r["file"]:
            raise ValueError("Invalid supplemental file name.")
        if r["tf"] in FEEDS:
            extras[r["ticker"], r["tf"]].append(r)
    return primary, extras, existing


def sources_for(history, tf, args, primary, extras):
    for leg in history:
        ticker, local = leg["ticker"], leg["local"]
        start, end = DAY(leg["first"]), DAY(leg["last"])
        # IPXX changed issuer. The 2026 interval only exists on the original vendor tape.
        if local == "IPXX_2026" and (local, tf) not in primary:
            local = "IPXX"
        if local and (item := primary.get((local, tf))):
            yield HistorySource(args.data_dir / item.relative_path, item.checksum_sha256,
                                local, ticker, start, end, item.dataset_id, item.quality.omitted_bars)
        for file in extras[ticker, tf]:
            if file["first"] <= leg["last"] and leg["first"] <= file["last"]:
                yield HistorySource(args.raw / "native-evidence" / file["file"], file["sha256"],
                                    ticker, ticker, start, end)


def frame_hash(frame):
    sha = hashlib.sha256()
    for col in ("timestamp", "open", "high", "low", "close", "volume"):
        sha.update(frame[col].to_numpy().tobytes())
    return sha.hexdigest()


def publish_one(app, sid, tf, master, assembled, existing):
    frame = assembled.frame
    request = DataRequest(symbol=sid, provider="massive", timeframe=tf, start=frame["timestamp"][0],
                          end=frame["timestamp"][-1] + timedelta(milliseconds=1))
    quality = FetchQuality(status="reported", skip_missing_ohlc=True, skip_invalid_bars=True,
                           provider_version=HISTORY_PREFIX + master.checksum,
                           omitted_bars=assembled.omissions)
    item = existing.get((sid, tf))
    if item is None:
        item = app.store.write_raw(request, frame, quality=quality)
    if (item.quality != quality or item.request != request or not item.active
            or not app.read_dataset(item.dataset_id).equals(frame)):
        raise ValueError(f"Conflicting ID revision at {sid} {tf}. Existing data retained.")
    return dict(raw_id=item.dataset_id, raw_sha256=item.checksum_sha256, path=item.relative_path)


def build_inputs(app, args, master, snapshot, ids, histories, audit, summary):
    from data_pipeline.schemas import validate_ohlcv

    primary, extras, existing = source_index(app, args, ids)
    root = args.output_dir
    totals, inputs, mapping, pending = Counter(), [], [], []
    expected = {}
    if args.publish:
        expected = {(r["security_id"], r["tf"]): r for r in rows(root / "plan.csv")}
    published = []
    tickers = defaultdict(list)

    def commit():
        with app.store._processing_session():
            for record, assembled in pending:
                identity = publish_one(app, record["security_id"], record["tf"], master, assembled, existing)
                published.append(dict(**record, **identity))
        pending.clear()

    for i, key in enumerate(sorted(ids), 1):
        sid = ids[key]
        for tf, field in FEEDS.items():
            n = int(audit[key][field])
            missing = int(audit[key]["invalid_minutes"]) if tf == "15m" else 0
            if not n and not missing:
                continue
            sources = list(sources_for(histories[key], tf, args, primary, extras))
            for s in sources:
                mapping.append(dict(security_id=sid, audit=key, tf=tf, ticker=s.ticker,
                                    start=s.start, end=s.end, source_symbol=s.symbol, dataset_id=s.dataset_id,
                                    file=s.path.name, sha256=s.checksum))
            assembled = assemble(master, sid, tf, sources)
            frame = assembled.frame
            if frame.height != n or assembled.invalid != missing:
                raise ValueError(f"{key} {tf} expected {n} bars and {missing} invalid, "
                                 f"got {frame.height} and {assembled.invalid}.")
            totals["invalid_minutes"] += assembled.invalid
            if not n:
                # Invalid-only feeds stay in the quarantine, never in the
                # catalog as an empty or manufactured intraday history.
                totals["invalid_without_history"] += assembled.invalid
                continue
            validate_ohlcv(frame)
            tickers[tf].append(sid)
            totals[field] += frame.height
            totals["identical_overlaps"] += assembled.duplicates
            rec = dict(security_id=sid, audit=key, tf=tf, rows=str(frame.height),
                       invalid=str(assembled.invalid), duplicates=str(assembled.duplicates),
                       first=frame["timestamp"][0].isoformat(), last=frame["timestamp"][-1].isoformat(),
                       ohlcv_sha256=frame_hash(frame))
            inputs.append(rec)
            if args.publish:
                if expected[sid, tf] != rec:
                    raise ValueError(f"Input differs from preflight for {key} {tf}.")
                pending.append((rec, assembled))
                if len(pending) >= 24:
                    commit()
        if i % 250 == 0:
            print(f"{i}/{len(ids)} verified, {len(published)} inputs published", flush=True)
    if pending:
        commit()
    for field in ("invalid_minutes", "daily_days", "bars"):
        if totals[field] != summary[field]:
            raise ValueError(f"Incorrect {field} total. Expected {summary[field]}, got {totals[field]}.")
    if totals["identical_overlaps"] != sum(int(float(r["n"])) for r in rows(args.review / "overlaps.csv")
                                            if r["priority"] == "1"):
        raise ValueError("The number of identical overlaps does not match the audit.")
    save_table(root / "plan.csv", inputs)
    save_table(root / "source-windows.csv", mapping)
    for tf, names in tickers.items():
        freeze(root / f"{tf}.txt", (", ".join(names) + "\n").encode())
    if args.publish:
        save_table(root / "inputs.csv", published)
    info = dict(master=master.checksum, snapshot=snapshot.checksum, evidence=master.evidence_hash,
                totals=totals, counts={k: len(v) for k, v in tickers.items()}, events=len(snapshot.events),
                sha256={name: digest(root / name) for name in ("allocation.json", "plan.csv", "source-windows.csv",
                                                               "security-master.csv", "listing-status.csv")})
    freeze(root / "plan.json", encode(info))
    if args.publish:
        freeze(root / "published.json", encode(dict(**info, inputs_sha256=digest(root / "inputs.csv"))))
    print(json.dumps(info, indent=2), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--review", type=Path, required=True)
    parser.add_argument("--raw", type=Path, required=True, help="Pre-review catalog and native-evidence folder.")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--previous", help="Preceding security master checksum for updates.")
    args = parser.parse_args(argv)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    summary, fingerprint = evidence(args.review, args.raw)
    histories = defaultdict(list)
    for row in rows(args.review / "timeline.csv"):
        histories[row["audit"]].append(row)
    audit = {r["audit"]: r for r in rows(args.review / "history-audit.csv")}
    if set(histories) != set(audit) or len(histories) != summary["all_paths"]:
        raise ValueError("The review does not cover every security.")
    if args.publish:
        plan = json.loads((args.output_dir / "plan.json").read_text())
        if plan["evidence"] != fingerprint or any(digest(args.output_dir / name) != checksum
                                                 for name, checksum in plan["sha256"].items()):
            raise ValueError("Preflight files changed.")
    ids, reviewed_at = reserve(args, histories, fingerprint)
    master = compile_master(args.review, ids, fingerprint, histories, audit)
    snapshot = compile_snapshot(args.review, ids, master, reviewed_at, summary)
    if args.publish and (plan["master"] != master.checksum or plan["snapshot"] != snapshot.checksum):
        raise ValueError("Master or snapshot does not match preflight.")
    print("Master", master.checksum, "snapshot", snapshot.checksum, flush=True)
    export(args, master, ids, audit, snapshot)
    build_inputs(DataPipeline(args.data_dir), args, master, snapshot, ids, histories, audit, summary)


if __name__ == "__main__":
    main()
