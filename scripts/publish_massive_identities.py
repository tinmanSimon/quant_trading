"""Publish local, per-security raw slices without changing vendor revisions.

Input is an audited mapping of case-sensitive Massive symbols to disjoint local
names. Bounds are inclusive exchange dates (daily labels already name the day).
The source ID is embedded in the fetch provenance and in the output manifest.
"""
import argparse
from collections import defaultdict
import csv
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
import os

if __name__ == "__main__":
    os.environ.setdefault("POLARS_MAX_THREADS", "2")

import polars as pl
from data_pipeline import DataPipeline, DataQuery
from data_pipeline.massive_identities import LOCAL_IDENTITY_PREFIX as PREFIX, original_revision


def load_map(path):
    windows = defaultdict(list)
    targets = set()
    with path.open(encoding="utf-8-sig", newline="") as src:
        for row in csv.DictReader(src):
            symbol = row["ticker"]
            local = row["local_symbol"]
            start = date.fromisoformat(row["start"]) if row["start"] else date.min
            end = date.fromisoformat(row["end"]) if row["end"] else date.max
            if row["include"] not in {"0", "1"} or start > end or not symbol:
                raise ValueError(f"Invalid mapping for {symbol}.")
            if row["include"] == "1":
                if not local or local != local.upper() or local in targets:
                    raise ValueError(f"Missing, mixed-case or duplicate output: {local!r}")
                targets.add(local)
                if local == symbol and (row["start"] or row["end"]):
                    raise ValueError(f"Windowed symbols need a distinct local alias: {symbol}.")
            windows[symbol].append((start, end, local, row["include"] == "1"))
    for symbol, spans in windows.items():
        spans.sort()
        if any(b[0] <= a[1] for a, b in zip(spans, spans[1:])):
            raise ValueError(f"Overlapping identities for {symbol}.")
        if any(local in windows and local != symbol for _, _, local, keep in spans if keep):
            raise ValueError(f"Alias collides with another source for {symbol}.")
    return windows


def partitions(frame, timeframe, spans):
    stamp = pl.col("timestamp").dt.convert_time_zone("UTC" if timeframe == "1d" else "America/New_York")
    day = stamp.dt.date()
    for start, end, alias, include in spans:
        rows = frame.filter(day.is_between(start, end))
        if not rows.is_empty():
            yield alias, include, rows


def publish(app, windows, output, *, commit=False):
    originals = {}
    aliases = {}
    for item in app.list_datasets(DataQuery(layer="raw", provider="massive")):
        if item.request.timeframe not in {"1d", "15m"}:
            continue
        key = (item.request.symbol, item.request.timeframe)
        table = aliases if original_revision(item) is not None else originals
        if key in table:
            raise ValueError(f"Multiple current raw revisions for {key}. Select explicit parents.")
        table[key] = item
    reserved = {s for s, _ in originals}
    for symbol, spans in windows.items():
        if any(keep and local != symbol and local in reserved for _, _, local, keep in spans):
            raise ValueError(f"Alias conflicts with vendor data for {symbol}.")
    output.mkdir(exist_ok=True, parents=True)
    label = "published" if commit else "planned"
    manifest = output / f"aliases-{label}.csv"
    selected = {"1d": set(), "15m": set()}
    missing = []
    with manifest.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["ticker", "local_symbol", "timeframe", "source_id", "source_sha256",
                         "alias_id", "alias_sha256", "first_utc", "last_utc", "rows", "status"])
        for (symbol, tf), item in sorted(originals.items()):
            spans = windows.get(symbol, [])
            if not spans or (len(spans) == 1 and spans[0][2:] == (symbol, True)):
                selected[tf].add(symbol)
                continue
            with app.store._processing_session() if commit else app.read_session():
                frame = app.read_dataset(item.dataset_id)
                count = 0
                for local, keep, rows in partitions(frame, tf, spans):
                    count += rows.height
                    first, last = rows["timestamp"][0], rows["timestamp"][-1]
                    alias = None
                    if keep:
                        selected[tf].add(local)
                        if commit:
                            quality = replace(item.quality, provider_version=PREFIX + item.dataset_id)
                            renamed = rows.with_columns(pl.lit(local).alias("symbol"))
                            alias = aliases.get((local, tf))
                            if alias is None:
                                request = replace(item.request, symbol=local, start=first,
                                                  end=last + timedelta(milliseconds=1))
                                alias = app.store.write_raw(request, renamed, quality=quality)
                            if (alias.quality != quality or not app.read_dataset(alias.dataset_id).equals(renamed)):
                                raise ValueError(f"Conflicting local revision for {local} {tf}")
                    writer.writerow([symbol, local, tf, item.dataset_id, item.checksum_sha256,
                                     alias.dataset_id if alias else "", alias.checksum_sha256 if alias else "",
                                     first.isoformat(), last.isoformat(), rows.height, label if keep else "excluded"])
                    file.flush()
                if count != frame.height:
                    missing.append((symbol, tf, frame.height-count))
    if missing:
        raise ValueError(f"Unassigned input bars: {missing}")
    for tf, symbols in selected.items():
        print(label, tf, len(symbols), flush=True)
        (output / f"{tf}-{label}.txt").write_text(", ".join(sorted(symbols)) + "\n", encoding="utf-8")
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--windows", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--commit", action="store_true", help="Publish new raw aliases after a successful dry run.")
    args = parser.parse_args()
    windows = load_map(args.windows)
    app = DataPipeline(args.data_dir)
    publish(app, windows, args.output_dir)
    if args.commit:
        publish(app, windows, args.output_dir, commit=True)


if __name__ == "__main__":
    main()
