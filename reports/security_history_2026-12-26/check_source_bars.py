"""Independent, exact raw-to-ID reconciliation in PyArrow and NumPy.

For each price and volume at its original timestamp, locate the exact matching
unadjusted ID bar. Then prove that no ID bar lacks a matching source. No rounding,
aggregation or adjustment is involved. Both sources must match in an overlap.
"""
from inventory import build_data, read_csv, root, work
import json
from hashlib import sha256
from pathlib import Path
from datetime import datetime, date, time, timedelta, UTC
from zoneinfo import ZoneInfo
from collections import defaultdict, Counter
from functools import lru_cache

import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
import numpy as np

pub=root/'published'
zone=ZoneInfo('America/New_York')
fields=('open','high','low','close','volume')

@lru_cache(maxsize=None)
def boundary(value,tf,after):
    day=date.fromisoformat(value)+timedelta(days=int(after))
    stamp=datetime.combine(day,time.min,UTC if tf=='1d' else zone)
    if tf=='15m' and day>=date(2026,12,7):
        stamp-=timedelta(hours=3)
    return int(stamp.timestamp()*1000)

def load(path,checksum,symbol):
    raw=Path(path).read_bytes()
    if sha256(raw).hexdigest()!=checksum:raise ValueError(f'File changed {path}')
    t=pq.ParquetFile(pa.BufferReader(raw)).read(use_threads=False)
    if len(t) and not pc.all(pc.equal(t['symbol'],symbol)).as_py():raise ValueError(f'Unexpected ticker {path}')
    assert t['timestamp'].type==pa.timestamp('ms','UTC')
    stamps=t['timestamp'].cast(pa.int64()).to_numpy()
    assert np.all(stamps[1:]>stamps[:-1])
    return stamps,t

def run():
    base={r['dataset_id']:r for r in read_csv(work/'before.csv') if r['layer']=='raw'}
    native={r['file']:r for r in read_csv(root/'native.csv')}
    refreshed={}
    if (pub/'refetched-bars.csv').is_file():
        refreshed={r['file']:r for r in read_csv(pub/'refetched-bars.csv') if int(r['different'])}
        assert len(refreshed)==329 and refreshed.keys().isdisjoint(native)
    root_data=build_data
    ids={(r['security_id'],r['tf']):r for r in read_csv(pub/'inputs.csv')}
    windows=defaultdict(list)
    for r in read_csv(pub/'source-windows.csv'):windows[r['security_id'],r['tf']].append(r)
    counts=Counter()
    verified=set()
    assert set(ids)<=set(windows)
    for j,(key,sources) in enumerate(windows.items(),1):
        sid,tf=key
        if key in ids:
            row=ids[key]
            stamps,output=load(root_data/row['path'],row['raw_sha256'],sid)
            assert len(stamps)==int(row['rows'])
        else:
            stamps=np.array([],dtype='int64')
            output=None
        seen=np.zeros(len(stamps),dtype='int16')
        for s in sources:
            sym=s['source_symbol']
            if s['dataset_id']:
                r=base[s['dataset_id']]
                path=root_data/r['relative_path']
                assert (sym,tf,s['sha256'])==(r['symbol'],r['timeframe'],r['sha256'])
            elif s['file'] in refreshed:
                r=refreshed[s['file']]
                path=work/'native-rechecks'/s['file']
                assert (sym,tf,s['sha256'])==(r['ticker'],r['tf'],r['sha256'])
                assert sid==r['security_id'] and s['start']==s['end']==r['date']
                verified.add(s['file'])
            else:
                r=native[s['file']]
                path=work/'native-evidence'/s['file']
                assert (sym,tf,s['sha256'])==(r['ticker'],r['tf'],r['sha256'])
                verified.add(s['file'])
            ts,source=load(path,s['sha256'],sym)
            valid=(ts>=boundary(s['start'],tf,False))&(ts<boundary(s['end'],tf,True))
            bad=valid&(source['low'].to_numpy()==0)
            if np.any(bad):
                assert tf=='15m' and not s['dataset_id']
                counts['quarantined']+=int(bad.sum())
            valid &= ~bad
            if not np.any(valid):continue
            expected=ts[valid]
            assert output is not None
            idx=np.searchsorted(stamps,expected)
            if np.any(idx>=len(stamps)) or not np.array_equal(stamps[idx],expected):
                raise ValueError(f'Missing timestamps {sid} {path}')
            for field in fields:
                left=source[field].to_numpy()[valid]
                right=output[field].to_numpy()[idx]
                if not np.array_equal(left,right):
                    raise ValueError(f'{sid} {sym} {field} {path}')
            seen[idx]+=1
        if np.any(seen==0):raise ValueError(f'Unexplained extra rows {key}')
        counts[tf]+=len(stamps)
        counts['overlap']+=int((seen-1).sum())
        if j%2000==0:print(j,counts,flush=True)
    for name in set(native)-verified:
        assert sha256((work/'native-evidence'/name).read_bytes()).hexdigest()==native[name]['sha256']
    stats=json.loads((pub/'published.json').read_text())['totals']
    target=dict(quarantined=stats['invalid_minutes'],overlap=stats['identical_overlaps'],
                **{'15m':stats['bars'],'1d':stats['daily_days']})
    assert dict(counts)==target
    assert set(refreshed)<=verified
    result=dict(counts=counts,fields=fields,checked_native_files=len(native),exact=True,
                individual_bar_tolerance=0,mismatches=0,revision_files=len(refreshed))
    print(result,flush=True)
    (root/'checked-source-bars.json').write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':run()
