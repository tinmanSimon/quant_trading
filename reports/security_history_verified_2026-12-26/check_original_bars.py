"""Trace pre-review Massive vendor ticks directly into the unadjusted SID revisions.

This reverses the check_source_bars direction. Include every original daily
and 15m ticker, even if a dated or supplemental slice was actually admitted.
Never apply a split, adjust cash or infer an entitlement in this test.
"""
from inventory import read_csv,root,build_data,before,work,save,Counter,defaultdict,json
from functools import lru_cache
from hashlib import sha256
from datetime import datetime, date, time, UTC, timedelta
from zoneinfo import ZoneInfo
import pyarrow.parquet as pq
import pyarrow as pa
import numpy as np


@lru_cache(maxsize=None)
def boundary(d,tf,after):
    day=date.fromisoformat(d)+timedelta(days=int(after))
    t=datetime.combine(day,time.min,UTC if tf=='1d' else ZoneInfo('America/New_York'))
    if tf=='15m' and day>=date(2026,12,7):
        t-=timedelta(hours=3)
    return int(t.timestamp()*1000)


cols=['open','high','low','close','volume']
def load(path,digest,ticker):
    data=path.read_bytes()
    assert sha256(data).hexdigest()==digest
    t=pq.ParquetFile(pa.BufferReader(data)).read(use_threads=False)
    assert t.column('symbol').unique().to_pylist()==[ticker]
    assert t.column('timestamp').type==pa.timestamp('ms','UTC')
    ts=t.column('timestamp').cast(pa.int64()).to_numpy()
    assert (np.diff(ts)>0).all()
    return ts,np.array([t.column(c).to_numpy() for c in cols])


def run():
    tfset={'1d','15m'}
    panel=read_csv(before/'downloads/massive-downloaded.csv')
    downloaded={x['ticker'] for x in panel}
    assert len(downloaded)==2940
    aliases={r['local_symbol'] for r in read_csv(before/'listing-status.csv') if r['local_symbol']!=r['ticker']}
    raw=[s for s in read_csv(work/'before.csv') if s['layer']=='raw' and s['active']=='true' and s['timeframe'] in tfset
         and s['provider']=='massive' and s['symbol'] not in aliases]
    assert len(raw)==16647
    assert {r['symbol'] for r in raw if r['symbol'] in downloaded and r['timeframe']=='1d'}==downloaded
    sid_files={(r['security_id'],r['tf']):r for r in read_csv(root/'published/inputs.csv')}
    groups=defaultdict(list)
    for r in read_csv(root/'published/security-master.csv'):
        groups[r['ticker']].append(r)
    issues=[]
    traces=[]
    totals=defaultdict(Counter)
    for idx,s in enumerate(raw):
        tf=s['timeframe']
        sym=s['symbol']
        ts,bars=load(build_data/s['relative_path'],s['sha256'],sym)
        assert len(ts)==int(s['rows'])
        seen=np.zeros(len(ts),np.int8)
        owned=np.zeros(len(ts),np.int8)
        expected={}
        for p in groups[sym]:
            sid=p['security_id']
            jj=np.flatnonzero((ts>=boundary(p['start'],tf,False))&(ts<boundary(p['end'],tf,True)))
            if len(jj)==0:continue
            owned[jj]+=1
            r=sid_files[(sid,tf)]
            out,values=load(build_data/r['path'],r['raw_sha256'],sid)
            ii=np.searchsorted(out,ts[jj])
            valid=ii<len(out)
            ii=ii[valid]
            jj=jj[valid]
            same=(ts[jj]==out[ii])
            jj,ii=jj[same],ii[same]
            good=(bars[:,jj]==values[:,ii]).all(axis=0)
            for x,y in zip(jj[~good],ii[~good]):expected[int(x)]=values[:,y]
            seen[jj[good]]+=1
        assert max(seen)<=1 and max(owned)<=1
        for j in np.flatnonzero(seen!=1):
            issues.append(dict(ticker=sym,tf=tf,
                timestamp=datetime.fromtimestamp(int(ts[j])/1000,UTC).isoformat(),
                downloaded=sym in downloaded,inside_window=bool(owned[j]),different_values=j in expected,
                **{c:v for c,v in zip(cols,bars[:,j])},**{'final_'+c:v for c,v in zip(cols,expected.get(j,['']*5))}))
        n=int(seen.sum())
        traces.append(dict(ticker=sym,tf=tf,downloaded=sym in downloaded,original_file=s['dataset_id'],
             bars=len(ts),exact=n,exceptions=len(ts)-n,inside_period=int(owned.sum())))
        for group in ('combined','downloaded') if sym in downloaded else ('combined',):
            totals[group+'_'+tf].update(files=1,bars=len(ts),exact=n,exceptions=len(ts)-n)
        if idx%4000==3999:print(idx+1,'files',len(issues),'differences',flush=True)
    save(root/'original-bar-trace.csv',sorted(traces,key=lambda v:(v['ticker'],v['tf'])))
    import ast
    refresh=root/'published/vendor-revisions.csv'
    revisions={(r['ticker'],r['tf'],r['timestamp']):r for r in read_csv(refresh)} if refresh.exists() else {}
    seen=set()
    exceptions=[]
    for row in issues:
        key=(row['ticker'],row['tf'],row['timestamp'])
        if key in revisions:
            assert key not in seen and row['inside_window'] and row['different_values']
            rev=revisions[key]
            assert tuple(row[k] for k in cols)==ast.literal_eval(rev['before'])
            assert tuple(row['final_'+k] for k in cols)==ast.literal_eval(rev['after'])
            seen.add(key)
            row['resolution']='refreshed'
            totals['combined_'+row['tf']]['refreshed']+=1
            if row['downloaded']:totals['downloaded_'+row['tf']]['refreshed']+=1
        else:
            row['resolution']='outside dated identity'
            exceptions.append(row)
    if issues:save(root/'original-bar-exceptions.csv',issues)
    assert len(exceptions)==2 and {row['tf'] for row in exceptions}==tfset
    assert all(row['ticker']=='CABR' and row['timestamp'][:10]=='2025-11-12'
               and not row['downloaded'] and not row['inside_window'] for row in exceptions)
    for tf,expected in [('1d',1524529),('15m',32199040)]:
        counts=totals['downloaded_'+tf]
        assert counts['bars']==counts['exact']+counts['refreshed']==expected
    (root/'original-bar-trace.json').write_text(json.dumps(totals,indent=2,sort_keys=True)+'\n')
    print(dict(totals),flush=True)

if __name__=='__main__':run()
