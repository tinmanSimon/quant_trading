"""Read-only proof of original dataset preservation and Massive identity partitions.

Run with the writer stopped. The default opens DuckDB read-only, verifies every
original dataset including inactive history, and checks every published raw alias.
--files-only skips DuckDB entirely for a preliminary check during a rebuild.
JSON goes to stdout. Any failed check exits nonzero. No files are modified.
"""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import UTC, date, datetime, time, timedelta
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys
from urllib.parse import quote
from zoneinfo import ZoneInfo

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
BEFORE = PROJECT / '.local/massive-combined-2026-12-25/before.csv'
MAPPING = HERE / 'listing-status.csv'  # Exact vendor spellings, including lower-case w.
ALIASES = HERE / 'aliases' / 'aliases-published.csv'
BASELINE_HASH = '54eed2c8cae9458e247dc232898bcb9042ca4397c6d4f474339e2ec28a72d885'
BASE_FIELDS = ('dataset_id', 'active', 'layer', 'provider', 'symbol', 'timeframe',
               'pipeline_id', 'relative_path', 'sha256')
PREFIX = 'massive-local-identity-v1:'
NY = ZoneInfo('America/New_York')
PRICES = ['open', 'high', 'low', 'close', 'volume']


def check(ok, message):
    if not ok:
        raise ValueError(message)


def table(path):
    with path.open(newline='', encoding='utf-8-sig') as file:
        rows = list(csv.DictReader(file))
    check(rows and all(None not in row and None not in row.values() for row in rows), f'Malformed {path}')
    return rows


def indexed(rows, fields):
    result = {}
    for row in rows:
        key = tuple(row[field] for field in fields)
        check(key not in result, f'Duplicate key {key}')
        result[key] = row
    return result


def file_hash(path):
    with path.open('rb') as file:
        return file_digest(file, 'sha256').hexdigest()


def verify_files(root, originals, workers):
    def verify(row):
        # Paths were pinned before the rebuild, including both active and historical revisions.
        path = root / row['relative_path']
        check(file_hash(path) == row['sha256'], f"Original file changed: {row['dataset_id']} {path}")
        return path.stat().st_size

    # Limit outstanding tasks even with tens of thousands of small Parquet files.
    total = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for i in range(0, len(originals), 1024):
            total += sum(pool.map(verify, originals[i:i + 1024]))
    return total


def alias_path(row):
    name = quote(row['local_symbol'], safe='')
    return (f"raw/dataset=ohlcv/provider=massive/symbol={name}/timeframe={row['timeframe']}/"
            f"year={row['first_utc'][:4]}/{row['alias_id']}.parquet")


def verify_catalog(connection, original, manifest):
    """Compare every field recorded in before.csv and independently check alias provenance."""
    ids = {r['alias_id']: r for r in manifest if r['status'] == 'published'}
    check(len(ids) == sum(r['status'] == 'published' for r in manifest), 'Duplicate alias ID')
    check(not (set(ids) & original.keys()), 'Published alias reused a baseline dataset ID')
    sources = {r['source_id'] for r in manifest}
    metadata = {}
    found = set()
    added_raw = set()
    results = connection.execute("""
        SELECT dataset_id,active,layer,provider,symbol,timeframe,pipeline_id,relative_path,
               json_extract_string(metadata_json, '$.checksum_sha256'),
               first_timestamp,last_timestamp,
               CASE WHEN layer = 'raw' AND provider = 'massive' THEN metadata_json END
        FROM datasets
    """)
    while batch := results.fetchmany(2048):
        for row in batch:
            key, active, layer, provider, symbol, tf, pipeline, path, digest, first, last, text = row
            if key in original:
                prior = original[key]
                actual = (key, str(active), layer, provider, symbol, tf, pipeline, path, digest)
                for field, value in zip(BASE_FIELDS, actual):
                    check(value == prior[field], f'Original catalog field changed: {key} {field}')
                found.add(key)
            elif layer == 'raw' and provider == 'massive' and tf in ('1d', '15m'):
                added_raw.add(key)
            if key not in sources and key not in ids:
                continue
            check(active and layer == 'raw' and provider == 'massive' and not pipeline, f'Invalid raw catalog row {key}')
            meta = json.loads(text)
            request = meta['request']
            check((meta['dataset_id'], meta['layer'], meta['relative_path'], meta['checksum_sha256'],
                   request['symbol'], request['timeframe'], request['provider']) ==
                  (key, 'raw', path, digest, symbol, tf, provider), f'Raw metadata mismatch {key}')
            check(datetime.fromisoformat(meta['first_timestamp']) == first and
                  datetime.fromisoformat(meta['last_timestamp']) == last, f'Date index mismatch {key}')
            metadata[key] = meta
            if key in ids:
                record = ids[key]
                check((symbol, tf, path, digest) == (record['local_symbol'], record['timeframe'],
                      alias_path(record), record['alias_sha256']), f'Alias catalog mismatch {key}')
                check(meta['quality']['provider_version'] == PREFIX + record['source_id'],
                      f'Alias source ID mismatch {key}')
                check(request['price_adjustment'] == 'unadjusted' and
                      datetime.fromisoformat(request['start']) == first and
                      datetime.fromisoformat(request['end']) == last + timedelta(milliseconds=1),
                      f'Alias request bounds or price basis mismatch {key}')
    check(found == original.keys(), f'Missing baseline IDs: {sorted(original.keys() - found)[:5]}')
    check(added_raw == ids.keys(), f'Unexpected or missing new Massive raw IDs: {sorted(added_raw ^ ids.keys())[:5]}')
    check(metadata.keys() == sources | ids.keys(), 'Some raw source or alias metadata is missing')
    return metadata


def read_bars(root, path, digest, symbol, key, catalog):
    payload = (root / path).read_bytes()
    check(sha256(payload).hexdigest() == digest, f'File checksum mismatch {key}')
    frame = pq.ParquetFile(pa.BufferReader(payload)).read(use_threads=False)
    check(frame.column_names == ['timestamp', 'symbol', *PRICES] and frame.num_rows and
          frame['timestamp'].type == pa.timestamp('ms', 'UTC') and
          all(frame[k].type == pa.float64() for k in PRICES) and
          not any(c.null_count for c in frame.columns), f'Invalid OHLCV schema or null in {key}')
    check(pc.all(pc.equal(frame['symbol'], symbol)).as_py(), f'Incorrect symbol in {key}')
    ts = frame['timestamp'].cast(pa.int64()).to_numpy()
    check(np.all(ts[1:] > ts[:-1]), f'Unsorted or duplicate timestamps in {key}')
    if catalog is not None:
        meta = catalog[key]
        check(meta['row_count'] == len(ts) and
              datetime.fromisoformat(meta['first_timestamp']) == frame['timestamp'][0].as_py() and
              datetime.fromisoformat(meta['last_timestamp']) == frame['timestamp'][-1].as_py(),
              f'Catalog and raw file disagree on row count or timestamps {key}')
    return frame, ts


def intervals(mapping):
    windows = defaultdict(list)
    for row in mapping:
        symbol, alias = row['ticker'], row['local_symbol']
        first = date.fromisoformat(row['start']) if row['start'] else date.min
        last = date.fromisoformat(row['end']) if row['end'] else date.max
        check(symbol and alias and first <= last and row['include'] in ('0', '1'), f'Bad interval for {symbol}')
        windows[symbol].append((first, last, alias, row['include'] == '1'))
    changed = {}
    for symbol, group in windows.items():
        group.sort()
        check(all(left[1] < right[0] for left, right in zip(group, group[1:])), f'Overlapping dates: {symbol}')
        if group != [(date.min, date.max, symbol, True)]:
            check(all(alias != symbol for _, _, alias, keep in group if keep), f'Alias same as source: {symbol}')
            changed[symbol] = group
    return changed


def midnight_ms(day, zone):
    return round(datetime.combine(day, time.min, tzinfo=zone).timestamp() * 1000)


def verify_partitions(root, baseline, mapping, manifest, catalog):
    # Derive the source set from the mapping and the old catalog, independent of the
    # publisher's manifest. Partition by UTC instants of local midnight, including DST.
    windows = intervals(mapping)
    raw = indexed((r for r in baseline if r['active'] == 'True' and r['layer'] == 'raw'
                   and r['provider'] == 'massive' and r['timeframe'] in ('15m', '1d')), ('symbol', 'timeframe'))
    check(set(windows) <= {s for s, _ in raw}, 'Mapping names unknown source tickers')
    pending = indexed(manifest, ('source_id', 'local_symbol'))
    stats = defaultdict(Counter)
    held = []
    for (symbol, tf), old in raw.items():
        if symbol not in windows:
            continue
        key = old['dataset_id']
        source, ts = read_bars(root, old['relative_path'], old['sha256'], symbol, key, catalog)
        zone = UTC if tf == '1d' else NY
        stats[tf]['source_files'] += 1
        stats[tf]['source_rows'] += len(ts)
        cursor = 0
        for first, last, alias, keep in windows[symbol]:
            lo = 0 if first == date.min else int(ts.searchsorted(midnight_ms(first, zone)))
            hi = len(ts) if last == date.max else int(ts.searchsorted(midnight_ms(last + timedelta(days=1), zone)))
            check(cursor == lo, f'Unassigned or multiply assigned source rows {key} at {cursor}')
            cursor = hi
            if hi == lo:
                continue
            row = pending.pop((key, alias), None)
            check(row is not None, f'Missing alias or holdout record {key} {alias}')
            piece = source.slice(lo, hi - lo)
            check((row['ticker'], row['timeframe'], row['source_sha256'], int(row['rows'])) ==
                  (symbol, tf, old['sha256'], hi - lo), f'Source or length mismatch {key} {alias}')
            check(datetime.fromisoformat(row['first_utc']) == piece['timestamp'][0].as_py() and
                  datetime.fromisoformat(row['last_utc']) == piece['timestamp'][-1].as_py(),
                  f'Manifest date mismatch {key} {alias}')
            if not keep:
                check(row['status'] == 'excluded' and not row['alias_id'] and not row['alias_sha256'],
                      f'Holdout incorrectly published {alias}')
                held.append(row)
                stats[tf]['held_out_rows'] += hi - lo
                continue
            check(row['status'] == 'published' and row['alias_id'] and row['alias_sha256'],
                  f'Alias missing publication information {alias}')
            target, actual = read_bars(root, alias_path(row), row['alias_sha256'], alias, row['alias_id'], catalog)
            check(piece.schema == target.schema and np.array_equal(ts[lo:hi], actual),
                  f'Alias schema, timestamps or order changed {key} {alias}')
            for field in PRICES:
                # Compare IEEE 754 bit patterns independently of the publisher's Polars comparison.
                check(piece[field].to_numpy().tobytes() == target[field].to_numpy().tobytes(),
                      f'Alias {field} values changed {key} {alias}')
            stats[tf]['published_files'] += 1
            stats[tf]['published_rows'] += hi - lo
        check(cursor == len(ts), f'Unassigned trailing source rows {key}')
    check(not pending, f'Unexpected alias/holdout records: {list(pending)[:5]}')
    for tf, counts in stats.items():
        check(counts['source_rows'] == counts['published_rows'] + counts['held_out_rows'],
              f'{tf} row totals do not reconcile')
    return dict(vendor_tickers=len(windows), by_timeframe=dict(stats), held_out=held)


def audit(root, workers, files_only):
    check(file_hash(BEFORE) == BASELINE_HASH, 'The pre-publication manifest has changed')
    baseline = table(BEFORE)
    check(tuple(baseline[0]) == BASE_FIELDS, 'Unexpected baseline columns')
    original = {r['dataset_id']: r for r in baseline}
    check(len(original) == len(baseline) == len({r['relative_path'] for r in baseline}), 'Duplicate baseline IDs or paths')
    mapping, manifest = table(MAPPING), table(ALIASES)
    catalog = None
    if not files_only:
        with duckdb.connect(str(root / 'metadata/catalog.duckdb'), read_only=True) as db:
            catalog = verify_catalog(db, original, manifest)
    aliases = verify_partitions(root, baseline, mapping, manifest, catalog)
    size = verify_files(root, baseline, workers)
    return dict(
        status='files only' if files_only else 'passed', catalog_checked=not files_only,
        baseline_sha256=BASELINE_HASH, mapping_sha256=file_hash(MAPPING), aliases_sha256=file_hash(ALIASES),
        baseline=dict(files=len(original), bytes=size, by_layer=Counter(r['layer'] for r in baseline),
                      by_status=Counter('active' if r['active'] == 'True' else 'inactive' for r in baseline),
                      catalog_fields=[] if files_only else BASE_FIELDS),
        aliases=aliases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=PROJECT / 'data')
    parser.add_argument('--workers', type=int, default=4, help='Parallel baseline file readers.')
    parser.add_argument('--files-only', action='store_true', help='Skip catalog checks during a rebuild.')
    args = parser.parse_args()
    try:
        print(json.dumps(audit(args.data_dir.resolve(), args.workers, args.files_only), indent=2))
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        print(json.dumps({'status': 'failed', 'error': str(exc)}, indent=2))
        print(f'Preservation audit failed: {exc}', file=sys.stderr)
        raise SystemExit(1)


if __name__ == '__main__':
    main()
