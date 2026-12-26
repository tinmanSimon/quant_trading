"""Reproduce the reviewed Massive identity boundaries for the December 25 batch.

Run from the repository root with venv/bin/python. Checks the saved files by
default. Use --output-dir for fresh copies. The store is read only.
"""
from collections import Counter, defaultdict
import argparse
from hashlib import sha256
from io import StringIO
import csv
import json
from pathlib import Path

import polars as pl


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]
REPORT = HERE.parent
EXPORT = PROJECT / 'runs/exports/massive_delistings_2021-12-25_2026-12-25/combined/us_all.csv'
REFERENCES = PROJECT / '.local/massive-combined-2026-12-25/reference.jsonl'
SPECIAL = {
    'PBLA': 'The issuer name and CIK persist across a share FIGI update before delisting.',
    'NMHI': 'The issuer name and CIK persist across a share FIGI update before delisting.',
    'TBIO': 'Names and share FIGI agree despite conflicting CIK fields.',
    'OIG': 'The first listing has an inconsistent CIK but a stable share FIGI.',
    'MSPR': 'The same CIK and share FIGI reappear after a long gap.',
    'QTI': 'The same share FIGI and CIK reappear after a one-year gap.',
    'WYTC': 'Only later OTC bars exist. The delisted share class FIGI matches.',
    'LFLY': 'OTC name and share FIGI agree where the provider supplies an ID.',
    'OPI': 'The second class first appears in intraday data on June 18, before daily bars resume.',
    'MNTN': 'The February 18, 2025 observation still identifies Everest on OTC.',
    'IPXX': 'The resumed name differs and has no CIK or FIGI. The new one-day series is isolated.',
    'ALPS': 'ALPS Group appears on OTC on October 31, 2025 and then on exchange.',
    'CORZ': 'Same issuer CIK and a new share FIGI following a long absence.',
    'VRM': 'Same issuer CIK and a new share FIGI following a long absence.',
}
LOOSE = {'AXAC', 'KIII', 'ORIA', 'SCVX', 'SKYA'}


def read(path):
    with path.open(newline='', encoding='utf-8-sig') as file:
        return list(csv.DictReader(file))


def check_or_write(path, rows, output_dir):
    buffer = StringIO(newline='')
    writer = csv.DictWriter(buffer, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)
    content = buffer.getvalue().encode()
    if output_dir is None:
        if path.read_bytes() != content:
            raise ValueError(f'The rebuilt {path.name} differs from the checked file.')
        print('Verified', path.name, len(rows), 'rows')
    else:
        output_dir.mkdir(parents=True, exist_ok=True)
        (output_dir / path.name).write_bytes(content)


def join(values):
    return '|'.join(dict.fromkeys(str(x) for x in values if x))


def load_dates(targets):
    # Reuse the pre-publication manifest even when the live catalog has changed.
    bars = defaultdict(dict)
    for row in read(REFERENCES.with_name('before.csv')):
        symbol, tf = row['symbol'], row['timeframe']
        if (row['provider'] != 'massive' or row['layer'] != 'raw' or row['active'] != 'True'
                or tf not in ('1d', '15m') or symbol not in targets):
            continue
        path = PROJECT / 'data' / row['relative_path']
        content = path.read_bytes()
        if sha256(content).hexdigest() != row['sha256']:
            raise ValueError(f'Source checksum mismatch for {path}')
        frame = pl.read_parquet(content, columns=['timestamp', 'symbol'], hive_partitioning=False)
        if frame['symbol'].unique().to_list() != [symbol] or tf in bars[symbol]:
            raise ValueError(f'Unexpected raw symbol or duplicate source for {symbol} {tf}')
        stamp = pl.col('timestamp')
        # Daily UTC labels already name the session. Intraday starts need conversion.
        ts = stamp.dt.convert_time_zone('America/New_York') if tf == '15m' else stamp
        groups = frame.with_columns(ts.dt.date().alias('day')).group_by('day').agg(
            pl.len(), (stamp.dt.hour() == 0).sum().alias('midnight'))
        bars[symbol][tf] = {str(day): (n, m) for day, n, m in groups.iter_rows()}
    if set(bars) != targets:
        raise ValueError(f'Missing vendor inputs for {targets - set(bars)}')
    return bars


def references(targets):
    refs = defaultdict(dict)
    for line in REFERENCES.read_text().splitlines():
        lookup = json.loads(line)
        s, dt = lookup['ticker'], lookup['date']
        matches = [v for v in lookup.get('results', []) if v.get('ticker') == s and v.get('active')]
        if matches and s in targets:
            if len(matches) != 1 or refs[s].get(dt, matches[0]) != matches[0]:
                raise ValueError(f'Ambiguous reference for {s} on {dt}')
            refs[s][dt] = matches[0]
    return refs


def describe(s, obs, delisted, ids, reason, next_start, separated):
    notes = []
    if reason:
        notes.append(reason + '.')
    if next_start:
        notes.append('Next identity begins ' + next_start + '.')
    if s in SPECIAL and (s != 'IPXX' or reason):
        notes.append(SPECIAL[s])
    otc = [d for d, v in obs if v.get('market') == 'otc']
    stocks = [d for d, v in obs if v.get('market') == 'stocks']
    recent = [d for d in otc if not delisted or d >= delisted]
    otc_start = (recent or otc or [''])[0]
    if s in ('LUXH', 'LFLY'):
        otc_start = otc[0]
    if s in LOOSE and otc:
        notes.append('OTC name and timing agree. Independent OTC identifiers are unavailable.')
    if (otc and '|' in ids['composite_figi'] and '|' not in ids['share_class_figi']
            and ids['share_class_figi']):
        notes.append('The share class FIGI persists across composite FIGI changes.')
    if otc and any(d > otc_start for d in stocks):
        notes.append('Later exchange observations exist. OTC status varies over time.')
    classification = 'separated identity' if separated else 'same identity'
    if s in ('COR', 'ALPX', 'JUNS'):
        notes.append('All observed bars belong to the later issuer. No earlier issuer bars are available.')
        classification = 'later issuer only'
    if not notes:
        notes.append('Dated references support one identity across venues.' if otc else
                     'Dated references identify one security in this interval.')
    if otc:
        classification += ' with OTC'
    if s in LOOSE and otc:
        classification += ' by name'
    include = int(not (s == 'IPXX' and reason))
    if not include:
        classification = 'unresolved later issuer'
    return otc_start, classification, include, ' '.join(notes), join(otc), join(stocks)


def partition(s, raw, cuts, refs, delists):
    daily = raw.get('1d', {})
    minutes = raw.get('15m', {})
    dates = sorted(set(daily) | set(minutes))
    indices = [0] + [dates.index(t) for t in sorted(cuts)] + [len(dates)]
    used = Counter()
    for a, b in zip(indices, indices[1:]):
        days = dates[a:b]
        first, last = days[0], days[-1]
        obs = [(d, r) for d, r in sorted(refs.items()) if first <= d <= last]
        if not obs or (a and first not in refs) or (b < len(dates) and last not in refs):
            raise ValueError(f'Missing reference for {s} {first} through {last}')
        next_start = dates[b] if b < len(dates) else ''
        events = [d for d in sorted(delists) if (first <= d and (not next_start or d < next_start)) or s == 'WYTC']
        delisted = events[-1] if events else ''
        ids = {k: join(r.get(k) for _, r in obs) for k in
               ('share_class_figi', 'composite_figi', 'cik', 'type', 'market', 'primary_exchange')}
        reason = cuts.get(first)
        otc_date, label, include, notes, otc, stocks = describe(s, obs, delisted, ids, reason, next_start, bool(cuts))
        symbol = s
        if cuts:
            base = {'GEw': 'GE_WI', 'MDUw': 'MDU_WI'}.get(s, s)
            symbol = base + '_' + (delisted or first)[:4]
            used[symbol] += 1
            if used[symbol] > 1:
                symbol += '_' + str(used[symbol])
        window = dict(
            ticker=s, local_symbol=symbol, start=first if a else '', end=last if next_start else '',
            delisted_on=delisted, otc_start=otc_date, classification=label, include=include, notes=notes,
            first_bar=first, last_bar=last, first_name=obs[0][1]['name'], last_name=obs[-1][1]['name'],
            **ids, delisting_dates=join(events), first_reference=obs[0][0], last_reference=obs[-1][0],
            reference_count=len(obs), otc_observed=otc, listed_observed=stocks,
            daily_rows=sum(daily.get(d, (0, 0))[0] for d in days),
            intraday_rows=sum(minutes.get(d, (0, 0))[0] for d in days),
            intraday_utc_midnight_hour=sum(minutes.get(d, (0, 0))[1] for d in days),
            intraday_dates_without_daily=sum(d in minutes and d not in daily for d in days),
            daily_dates_without_intraday=sum(d in daily and d not in minutes for d in days))
        evidence = [dict(ticker=s, local_symbol=symbol, date=d, name=r['name'],
                         **{k: r.get(k, '') for k in ids}) for d, r in obs]
        yield window, evidence


def verify(s, group, bars):
    for tf, col in [('1d', 'daily_rows'), ('15m', 'intraday_rows')]:
        records = bars.get(tf, {})
        if sum(w[col] for w in group) != sum(n for n, _ in records.values()):
            raise ValueError(f'Row count mismatch for {s} {tf}')
        for d in records:
            matches = [w for w in group if (not w['start'] or w['start'] <= d) and (not w['end'] or w['end'] >= d)]
            if len(matches) != 1:
                raise ValueError(f'{len(matches)} assigned windows on {d} for {s} {tf}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, help='Write a separate copy instead of comparing saved outputs.')
    args = parser.parse_args()
    targets = {r['ticker'] for r in read(REPORT / 'identity-review.csv')} | {'ALTS', 'ACH'}
    if len(targets) != 509:
        raise ValueError('This review covers 509 symbols. Review changes before rebuilding.')
    cuts = defaultdict(dict)
    for row in read(HERE / 'reviewed_boundaries.csv'):
        cuts[row['ticker']][row['first_observed']] = row['basis']
    refs = references(targets)
    delists = defaultdict(dict)
    for row in read(EXPORT):
        delists[row['ticker']][row['delisted_utc'][:10]] = row
    bars = load_dates(targets)
    windows = []
    evidence = []
    for s in sorted(targets):
        group = []
        for window, details in partition(s, bars[s], cuts.get(s, {}), refs[s], delists[s]):
            group.append(window)
            evidence.extend(details)
        verify(s, group, bars[s])
        windows.extend(group)
    if len({w['local_symbol'] for w in windows}) != len(windows):
        raise ValueError('Local alias collision.')
    check_or_write(REPORT / 'identity_windows.csv', windows, args.output_dir)
    check_or_write(HERE / 'window_references.csv', evidence, args.output_dir)
    print(len(windows), 'windows,', len(cuts), 'split tickers.')
    print('Holdouts', [w['local_symbol'] for w in windows if not w['include']])


if __name__ == '__main__':
    main()
