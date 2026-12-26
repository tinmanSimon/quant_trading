"""Check ordinary and extreme split histories against individual trailing windows.

These checks use every available close. A strategy may impose stricter gap
limits or intentionally reset when an unavailable bar breaks a trading stretch.
"""
from inventory import build_data,root,read_csv,save,json
from research.analysis.indicators.api import _sma_stretches
from research.screening.stream import _sma
from collections import Counter
import polars as pl
import numpy as np
import talib
import sys


def check(tf):
    labels={r['security_id']:r['audit'] for r in read_csv(root/'published/histories.csv')}
    records=read_csv(root/f'rebuild/{tf}-verified.csv')
    totals=Counter()
    maxima={}
    material=[]
    for r in records:
        sid=r['symbol']
        f=build_data/f"processed/dataset=ohlcv/provider=massive/symbol={sid}/timeframe={tf}/year={r['first_utc'][:4]}/{r['dataset_id']}.parquet"
        frame=pl.read_parquet(f,columns=['timestamp','close'])
        assert len(frame)==int(r['rows'])
        totals['files']+=1
        totals['rows']+=len(frame)
        close=frame['close'].to_numpy()
        assert np.isfinite(close).all() and (close>0).all()
        for n in (2,20):
            if len(close)<n:continue
            ref=np.convolve(close, np.ones(n), mode='valid')/n
            ta=talib.SMA(close,timeperiod=n)[n-1:]
            old=np.abs(ta-ref)/ref
            m=(old>1e-6)
            prefix=f'sma{n}_'
            totals[prefix+'raw_talib_deviations_over_1ppm']+=int(m.sum())
            if m.any():
                ix=int(old.argmax())
                material.append(dict(audit=labels[sid],security_id=sid,period=n,tf=tf,
                    number=int(m.sum()),largest_at=frame['timestamp'][ix+n-1],raw_talib=ta[ix],
                    recalculated=ref[ix],max_relative_error=old[ix]))
            del ta,old
            actual=_sma_stretches(frame,n,[(0,len(close))])[n-1:]
            assert np.isfinite(actual).all()
            errors=np.abs(actual-ref)/ref
            largest=float(errors.max())
            totals[prefix+'completed_windows']+=len(ref)
            totals[prefix+'deviations_over_1ppm']+=int((errors>1e-6).sum())
            maxima[prefix+'maximum_relative_error']=max(largest,maxima.get(prefix+'maximum_relative_error',0.))
            assert largest<1e-6,(labels[sid],tf,n,largest)
            mid=len(close)//2
            a,state=_sma(close[:mid],n,None)
            b,_=_sma(close[mid:],n,state)
            assert np.array_equal(np.concatenate([a,b])[n-1:],actual),(labels[sid],tf,n)
    results=dict(tf=tf,**totals,**maxima,screening_mismatches=0)
    if material:save(root/f'precision-{tf}.csv',material)
    (root/f'precision-{tf}.json').write_text(json.dumps(results,indent=2)+'\n')
    print(results,flush=True)

if __name__=='__main__':
    for tf in sys.argv[1:] or ['1d','15m','1h','4h']:
        check(tf)
