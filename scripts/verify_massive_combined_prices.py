"""Recompute the rebuilt OHLCV prices independently, from the pinned input files.

Read summary.json and the verified CSVs produced by rebuild_massive_combined.py.
Every row is checked. A run with --feeds 1h or 4h also verifies its 15m inputs.
No processing code or provider requests are used to calculate expected values.
"""

from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
import json
from pathlib import Path
from time import monotonic
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from data_pipeline import DataPipeline, DataQuery
from data_pipeline.corporate_actions import CASH_DIVIDEND_TYPES, SPLIT_TYPES, SnapshotStore
from data_pipeline.corporate_actions.models import IN_KIND_DISTRIBUTION
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.security_master import HISTORY_METHOD, load_master, raw_master_id
from data_pipeline.storage.layout import contained_path
from data_pipeline.storage.recipes import recipe_session


NY = ZoneInfo("America/New_York")
FIELDS = ("open", "high", "low", "close", "volume")
HOURS = {"1h": 1, "4h": 4}
FEEDS = ("1d", "15m", *HOURS)


def _calendar():
    schedule = xcals.get_calendar("XNYS", start="2021-12-24", end="2026-12-31").schedule
    schedule = schedule.loc["2021-12-31":"2026-12-24"]
    sessions = [dict(label=label.date().isoformat(), open=row.open.isoformat(), close=row.close.isoformat())
                for label, row in schedule.iterrows()]
    boundaries = tuple(schedule[key].to_numpy(dtype="datetime64[ms]").view("int64") for key in ("open", "close"))
    return sessions, boundaries


def _recipes(snapshot, sessions, suspension_filter=None, *, filtered_hours=()):
    steps = [dict(name="adjust_corporate_actions", version="1", config={"snapshot": snapshot.to_dict()})]

    def fingerprint(identities):
        return sha256(json.dumps(identities, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()

    ids = dict.fromkeys(("1d", "15m"), fingerprint(steps))
    intraday = steps
    if suspension_filter is not None:
        if not snapshot.security_master or suspension_filter["security_master"] != snapshot.security_master:
            raise ValueError("The suspension filter has an incompatible security master.")
        intraday = [*steps, dict(name="exclude_trading_suspensions", version="1", config=suspension_filter)]
        ids["15m"] = fingerprint(intraday)
    for tf in HOURS:
        step = dict(name=f"resample_regular_hours_{tf}", version="1",
                    config=dict(incomplete="aggregate_available", sessions=sessions))
        ids[tf] = fingerprint([*(intraday if tf in filtered_hours else steps), step])
    return ids


def _inputs(app, out, summary, tf, fingerprint, parents):
    record = summary["feeds"][tf]
    if record["pipeline_id"] != fingerprint or record["invalid"]:
        raise ValueError(f"{tf} recipe or integrity report does not match the combined rebuild.")
    query = DataQuery(layer="processed", provider="massive", timeframe=tf, pipeline_id=fingerprint)
    active = {item.dataset_id: item for item in app.list_datasets(query)}
    selected = {}
    with (out / f"{tf}-verified.csv").open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            symbol = row["symbol"]
            item = active[row["dataset_id"]]
            basis = json.loads(item.adjustment_json)
            if (symbol in selected or symbol != item.request.symbol or item.request.timeframe != tf
                    or item.checksum_sha256 != row["sha256"] or item.row_count != int(row["rows"])
                    or item.parent_ids != tuple(row["parent_ids"].split()) or not item.parent_ids
                    or basis["snapshot_checksum"] != summary["snapshot"]
                    or basis["reference_date"] != summary["reference_date"]
                    or basis["basis"] != "split_and_cash_dividend_adjusted"):
                raise ValueError(f"{tf} {symbol}: output identity, lineage or price basis mismatch.")
            if item.parent_ids != tuple(p.dataset_id for p in parents.get(symbol, ())):
                raise ValueError(f"{tf} {symbol}: active raw data differs from the rebuild.")
            selected[symbol] = item
    if (not selected or len(selected) != record["verified"] or len(selected) + record["failed"] != record["requested"]
            or sum(i.row_count for i in selected.values()) != record["rows"]):
        raise ValueError(f"{tf} verified CSV count differs from the rebuild summary.")
    return selected


def _read(root, item):
    # Hash the exact bytes being checked, including all raw data in a multi-batch selection.
    blob = contained_path(root, item.relative_path).read_bytes()
    if sha256(blob).hexdigest() != item.checksum_sha256:
        raise ValueError(f"Checksum mismatch: {item.dataset_id}")
    table = pq.ParquetFile(pa.BufferReader(blob)).read(use_threads=False)
    if (table.num_rows != item.row_count or any(c.null_count for c in table.columns)
            or table["timestamp"].type != pa.timestamp("ms", "UTC")
            or not pc.all(pc.equal(table["symbol"], item.request.symbol)).as_py()):
        raise ValueError(f"Incorrect ticker, row count or schema: {item.dataset_id}")
    stamps = table["timestamp"].cast(pa.int64()).to_numpy()
    values = np.stack([table[k].to_numpy() for k in FIELDS])
    if (np.any(stamps[1:] <= stamps[:-1]) or not np.isfinite(values).all()
            or stamps[0] != round(item.first_timestamp.timestamp() * 1000)
            or stamps[-1] != round(item.last_timestamp.timestamp() * 1000)):
        raise ValueError(f"Invalid timestamps or nonfinite values: {item.dataset_id}")
    return stamps, values


def _native(root, snapshot, symbol, tf, parents):
    coverage = snapshot.coverage_for(symbol)
    zone = UTC if tf == "1d" else NY
    overnight = bool(snapshot.security_master) and tf == "15m"

    def day_of(timestamp):
        local = timestamp.astimezone(zone)
        if overnight and local >= datetime(2026, 12, 6, 21, tzinfo=NY):
            local += timedelta(hours=3)
        return local.date()

    if any(raw_master_id(p) != snapshot.security_master for p in parents):
        raise ValueError("The raw sources belong to a different history review.")
    if (not coverage or coverage.status != "complete" or coverage.source_basis != "unadjusted"
            or not coverage.security_id
            or coverage.start > day_of(parents[0].first_timestamp)
            or coverage.end < snapshot.reference_date
            or snapshot.reference_date < day_of(parents[-1].last_timestamp)):
        raise ValueError("Incomplete action coverage")
    parts = [_read(root, p) for p in parents]
    stamps = np.concatenate([t for t, _ in parts])
    values = np.concatenate([v for _, v in parts], axis=1)
    # Apply each event directly to all strictly earlier bars. Daily keys are UTC
    # labels. Intraday keys identify actual instants, including extended hours.
    for event in snapshot.events_for(symbol):
        day = event.effective_at.astimezone(NY).date()
        if event.status == "cancelled" or day > snapshot.reference_date:
            continue
        if event.event_type not in SPLIT_TYPES | CASH_DIVIDEND_TYPES | {IN_KIND_DISTRIBUTION}:
            continue
        if event.security_id != coverage.security_id or event.status != "apply":
            raise ValueError(f"Unverified event {event.event_id}")
        boundary = datetime.combine(day, time.min, tzinfo=zone)
        if overnight and day >= date(2026, 12, 7):
            boundary -= timedelta(hours=3)
        stop = np.searchsorted(stamps, round(boundary.timestamp() * 1000))
        if event.event_type in SPLIT_TYPES:
            values[:4, :stop] /= event.share_ratio
            values[4, :stop] *= event.share_ratio
        elif event.event_type == IN_KIND_DISTRIBUTION:
            if not snapshot.security_master or event.share_ratio is not None or event.cash_amount is not None:
                raise ValueError(f"Incorrect distribution terms for {event.event_id}")
            values[:4, :stop] *= event.price_factor
        elif snapshot.security_master:
            if event.residual_value is not None:
                cash = 1 / (1 + event.cash_amount / event.residual_value)
            else:
                cash = (event.reference_close - event.cash_amount) / event.reference_close
            if not np.isclose(cash, event.price_factor, rtol=1e-12, atol=1e-15):
                raise ValueError(f"Incorrect cash terms for {event.event_id}")
            values[:4, :stop] *= cash
        else:
            values[:4, :stop] *= event.price_factor
    return stamps, values


def _aggregate(native, grid, hours):
    stamps, values = native
    opens, closes = grid
    days = np.searchsorted(opens, stamps, side="right") - 1
    regular = (days >= 0) & (stamps < closes[days])
    if not regular.any():
        raise ValueError("No 15m bars during regular sessions.")
    width = hours * 3_600_000
    labels = stamps[regular] - (stamps[regular] - opens[days[regular]]) % width
    starts = np.r_[0, np.flatnonzero(np.diff(labels)) + 1]
    ends = np.r_[starts[1:] - 1, len(labels) - 1]
    op, high, low, close, volume = values[:, regular]
    return labels[starts], np.stack([op[starts], np.maximum.reduceat(high, starts),
                                    np.minimum.reduceat(low, starts), close[ends], np.add.reduceat(volume, starts)])


def _compare(actual, expected):
    stamps, values = actual
    keys, computed = expected
    if not np.array_equal(stamps, keys):
        raise ValueError(f"Timestamp mismatch ({len(stamps)} saved, {len(keys)} expected).")
    match = np.isclose(values, computed, rtol=1e-12, atol=1e-12)
    if not match.all():
        column, row = np.argwhere(~match)[0]
        stamp = datetime.fromtimestamp(stamps[row] / 1000, UTC)
        raise ValueError(f"{FIELDS[column]} at {stamp}: {values[column, row]} saved, {computed[column, row]} expected.")


def _verify(args, selected):
    root = args.data_dir.resolve()
    out = args.output_dir
    summary = json.loads((out / "summary.json").read_text())
    path = contained_path(root, f"corporate_actions/{summary['snapshot']}.json")
    snap = SnapshotStore.load(path)
    if (snap.checksum != summary["snapshot"] or snap.reference_date.isoformat() != summary["reference_date"]
            or snap.source != "massive" or snap.methodology_version not in ("1", HISTORY_METHOD)):
        raise ValueError("Snapshot identity mismatch.")
    if snap.security_master:
        master = load_master(root, snap.security_master)
        if set(master.by_id) != {c.security_id for c in snap.coverage}:
            raise ValueError("The action snapshot and master differ.")
    sessions, grid = _calendar()
    suspension_filter = summary["feeds"].get("15m", {}).get("suspension_filter")
    filtered_hours = [tf for tf in HOURS if "suspension_filter" in summary["feeds"].get(tf, {})]
    if any(summary["feeds"][tf]["suspension_filter"] != suspension_filter for tf in filtered_hours):
        raise ValueError("Intraday suspension filters differ.")
    ids = _recipes(snap, sessions, suspension_filter, filtered_hours=filtered_hours)
    excluded = {}
    if suspension_filter:
        for order in suspension_filter["orders"]:
            lower, upper = [round(datetime.fromisoformat(order[k]).timestamp() * 1000) for k in ("start", "end")]
            if not lower < upper or not snap.coverage_for(order["security_id"]):
                raise ValueError("Invalid suspension filter.")
            excluded.setdefault(order["security_id"], []).append((lower, upper))
    app = DataPipeline(root)
    # A different feed may still be committing batches. Wait for the normal
    # catalog lock and release it before checking the individual Parquet files.
    app.store.lock_timeout = 120
    totals = {tf: dict(pipeline_id=ids[tf], tickers=0, rows=0, not_saved=summary["feeds"][tf]["failed"])
              for tf in FEEDS if tf in selected}
    errors = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool, recipe_session():
        for source in ("1d", "15m"):
            if source not in selected:
                continue
            parents = {}
            for item in app.list_datasets(DataQuery(provider="massive", timeframe=source)):
                parents.setdefault(item.request.symbol, []).append(item)
            feeds = (source,) if source == "1d" else (source, *HOURS)
            groups = {tf: _inputs(app, out, summary, tf, ids[tf], parents) for tf in feeds if tf in selected}
            for tf, group in groups.items():
                if group.keys() - groups[source].keys():
                    raise ValueError(f"{tf} outputs lack verified {source} inputs.")

            def check(symbol):
                actual = None
                failures = {}
                for tf, group in groups.items():
                    if symbol not in group:
                        continue
                    try:
                        bars = _read(root, group[symbol])
                        if tf == source:
                            expected = _native(root, snap, symbol, source, parents[symbol])
                            if source == "15m" and symbol in excluded:
                                stamps, values = expected
                                keep = np.ones(len(stamps), dtype=bool)
                                for lower, upper in excluded[symbol]:
                                    keep &= (stamps < lower) | (stamps >= upper)
                                expected = stamps[keep], values[:, keep]
                            _compare(bars, expected)
                            actual = bars
                        elif actual is None:
                            raise ValueError(f"{source} verification failed.")
                        else:
                            _compare(bars, _aggregate(actual, grid, HOURS[tf]))
                    except (ValueError, TypeError, DataPipelineError, OSError, pa.ArrowException) as error:
                        failures[tf] = str(error)
                return symbol, failures

            for index, (symbol, failures) in enumerate(pool.map(check, groups[source]), start=1):
                for tf, group in groups.items():
                    if tf in failures:
                        errors[f"{tf} {symbol}"] = failures[tf]
                    elif symbol in group:
                        totals[tf]["tickers"] += 1
                        totals[tf]["rows"] += group[symbol].row_count
                if index % 500 == 0 or index == len(groups[source]):
                    print(f"{source} verified {index}/{len(groups[source])} · {len(errors)} failures", flush=True)
    return dict(snapshot=snap.checksum, reference_date=snap.reference_date.isoformat(),
                sessions=len(sessions), feeds=totals, failures=errors)


def main(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--feeds", nargs="+", choices=FEEDS, default=FEEDS)
    parser.add_argument("--workers", type=int, default=4, choices=range(1, 9))
    args = parser.parse_args(argv)
    selected = set(args.feeds)
    if selected.intersection(HOURS):
        selected.add("15m")
    started = monotonic()
    try:
        result = _verify(args, selected)
    except (ValueError, KeyError, TypeError, DataPipelineError, OSError) as error:
        result = dict(failures={"integrity": str(error)})
    result["seconds"] = round(monotonic() - started, 2)
    result["passed"] = not result["failures"]
    target = args.output_dir / "price-validation.json"
    temp = target.with_suffix(".tmp")
    temp.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    temp.replace(target)
    print(json.dumps({**result, "failures": len(result["failures"]), "report": str(target)}))
    return int(not result["passed"])


if __name__ == "__main__":
    raise SystemExit(main())
