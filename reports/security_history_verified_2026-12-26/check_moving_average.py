"""Recalculate the first 2- and 20-bar averages at each rename on each verified feed.

This test uses actual observed bars including sparse periods. It does not impose
any strategy's separate requirements for a complete calendar or a liquid market.
"""
from inventory import build_data, root, read_csv, save, json, defaultdict, Counter
from research.factors.registry import FactorRegistry
from research.factors.models import FactorSpec
from research.screening.stream import _sma
from datetime import datetime, date, time, timedelta, UTC
from zoneinfo import ZoneInfo
from math import fsum, isfinite
from hashlib import sha256
import sys
import polars as pl
import numpy as np


def instant(day, tf):
    d=date.fromisoformat(day)
    if tf=='1d':
        t=datetime.combine(d,time.min,UTC)
    else:
        t=datetime.combine(d,time.min,ZoneInfo('America/New_York'))
        if day>='2026-12-07':
            t-=timedelta(hours=3)
    return int(t.timestamp()*1000)


def verify(tf):
    records=read_csv(root/f'rebuild/{tf}-verified.csv')
    refs={r["symbol"]:r for r in records}
    hist=read_csv(root/'published/histories.csv')
    legs=defaultdict(list)
    for r in read_csv(root/'published/security-master.csv'):
        sid=r['security_id']
        path=legs[sid]
        if not path or path[-1]['ticker']!=r['ticker']:
            path.append(dict(r))
        else:
            path[-1]['end']=r['end']
    registry=FactorRegistry()
    factors={n:registry.load(FactorSpec('sma',n)) for n in (2,20)}
    review=[]
    for h in hist:
        if not int(h['ticker_changes']):continue
        sid=h['security_id']
        path=legs[sid]
        assert len(path)==1+int(h['ticker_changes'])
        rec=refs[sid]
        folder=build_data/f"processed/dataset=ohlcv/provider=massive/symbol={sid}/timeframe={tf}/year={rec['first_utc'][:4]}"
        f=folder/f"{rec['dataset_id']}.parquet"
        blob=f.read_bytes()
        assert sha256(blob).hexdigest()==rec['sha256']
        frame=pl.read_parquet(blob,columns=['symbol','timestamp','close'])
        assert len(frame)==int(rec['rows']) and frame['symbol'].unique().to_list()==[sid]
        stamps=frame['timestamp'].dt.epoch('ms').to_numpy()
        close=frame['close'].to_numpy()
        starts=[int(np.searchsorted(stamps,instant(leg['start'],tf))) for leg in path]+[len(frame)]
        assert starts[0]==0 and starts==sorted(starts)
        values={}
        checkpoints={}
        for n,factor in factors.items():
            batch=factor.calculate(frame).to_numpy()
            state=None
            streamed=[]
            for a,b in zip(starts,starts[1:]):
                if a==b:continue
                piece,state=_sma(close[a:b],n,state)
                streamed.append(piece)
            values[n]=batch
            checkpoints[n]=np.concatenate(streamed)
            assert np.array_equal(batch,checkpoints[n],equal_nan=True),(h['audit'],tf,n)
        for i in range(1,len(path)):
            j=starts[i]
            prior=starts[i-1]<j
            next_trade=j<starts[i+1]
            status='paired' if prior and next_trade else ('missing predecessor' if not prior else 'missing successor')
            r=dict(audit=h['audit'],security_id=sid,old=path[i-1]['ticker'],new=path[i]['ticker'],
                old_end=path[i-1]['end'],new_start=path[i]['start'],tf=tf,status=status,
                prior_stamp=frame['timestamp'][j-1] if prior else '',first_stamp=frame['timestamp'][j] if next_trade else '',
                prior_close=close[j-1] if prior else '',first_close=close[j] if next_trade else '')
            for n in factors:
                avg=check=diff=''
                if status=='paired' and j+1>=n:
                    avg=float(values[n][j])
                    check=fsum(close[j+1-n:j+1])/n
                    diff=abs(avg/check-1)
                    assert isfinite(avg) and isfinite(check) and check>0
                r.update({f'sma_{n}':avg,f'mean_{n}':check,f'relative_error_{n}':diff})
            review.append(r)
    count=sum(int(h['ticker_changes']) for h in hist)
    assert len(review)==count
    stats=dict(timeframe=tf,ticker_changes=count,security_ids=len({r['security_id'] for r in review}),
               status=Counter(r['status'] for r in review),stream_batch_differences=0)
    for n in (2,20):
        errors=[r[f'relative_error_{n}'] for r in review if r[f'relative_error_{n}']!='']
        stats[f'sma_{n}']=dict(measured=len(errors),over_1ppm=sum(v>1e-6 for v in errors),
                 max_relative_error=max(errors))
    save(root/f'moving-averages-{tf}.csv',review)
    (root/f'moving-averages-{tf}.json').write_text(json.dumps(stats,indent=2)+'\n')
    print(stats,flush=True)

if __name__=='__main__':
    for tf in sys.argv[1:] or ('1d','15m','1h','4h'):verify(tf)
