"""Independent check from the reviewed economic terms, without the pipeline or snapshot.

Form decimal cumulative factors using actual ex-dates. Assign one price multiplier
and one volume multiplier to the daily observation and all native 15-minute bars
of the same trading day. Include overnight and extended-hours-only days.
"""
from inventory import build_data,root,read_csv,save,json,defaultdict,Counter
from decimal import Decimal as D, localcontext
from datetime import datetime,date,timedelta,UTC
from zoneinfo import ZoneInfo
from collections import Counter
import pyarrow.parquet as pq
import numpy as np

def load(path):
    t=pq.ParquetFile(path).read(columns=['timestamp','open','high','low','close','volume'],use_threads=False)
    return t['timestamp'].cast('int64').to_numpy(),np.stack([t[k].to_numpy() for k in ('open','high','low','close','volume')])

def clock(tf,ex):
    if tf=='1d':return int(datetime.fromisoformat(ex).replace(tzinfo=UTC).timestamp()*1000)
    start=datetime.fromisoformat(ex).replace(tzinfo=ZoneInfo('America/New_York'))
    if ex>='2026-12-07':start-=timedelta(hours=3)
    return int(start.timestamp()*1000)

def make(events):
    # Recompute backward, so the latest observation has exactly unit factors.
    times=[]
    mult=[(1.,1.)]
    p=v=D(1)
    for r in sorted(events,key=lambda e:e['ex_date'],reverse=True):
        base,ratio,cash,benefit=map(D,(r['prior'],r['shares'],r['cash_usd'],r['distribution_usd']))
        if r['residual_value']:
            residual=D(r['residual_value'])
            factor=residual/((cash+residual)*ratio)
        else:
            factor=(base-cash-benefit)/(base*ratio)
        assert abs(factor/D(r['price_factor'])-1)<D('1e-14'),r['audit']
        times.append(r['ex_date'])
        p*=factor
        v*=ratio
        mult.append((float(p),float(v)))
    assert len(set(times))==len(times)
    return times[::-1],np.asarray(mult[::-1])

def run():
    events=defaultdict(list)
    for r in read_csv(root/'actions.csv'):events[r['audit']].append(r)
    raw={(r['security_id'],r['tf']):r for r in read_csv(root/'published/inputs.csv')}
    suspensions=defaultdict(set)
    for r in read_csv(root/'suspended-prints.csv'):
        suspensions[r['symbol']].add(int(datetime.fromisoformat(r['timestamp']).timestamp()*1000))
    totals={}
    flags=[]
    for tf in ('1d','15m'):
        n=changed=excluded=0
        high=0.
        items=read_csv(root/f'rebuild/{tf}-verified.csv')
        for i,r in enumerate(items):
            sid=r['symbol']
            a=raw[sid,tf]
            times,factors=make(events[a['audit']])
            b=build_data/'processed/dataset=ohlcv/provider=massive'/('symbol='+sid)/('timeframe='+tf)/('year='+r['first_utc'][:4])/(r['dataset_id']+'.parquet')
            old,raw_values=load(build_data/a['path'])
            now,new_values=load(b)
            if tf=='15m' and sid in suspensions:
                keep=~np.isin(old,list(suspensions[sid]))
                excluded+=int((~keep).sum())
                old,raw_values=old[keep],raw_values[:,keep]
            assert np.array_equal(old,now)
            if times:
                cuts=np.array([clock(tf,x) for x in times],dtype=np.int64)
                idx=np.searchsorted(cuts,now,side='right')
                raw_values[:4]*=factors[idx,0]
                raw_values[4]*=factors[idx,1]
                changed+=int(np.sum((factors[idx,0]!=1)|(factors[idx,1]!=1)))
            n+=len(now)
            assert np.isfinite(raw_values).all() and np.isfinite(new_values).all()
            errors=np.abs(new_values-raw_values)/np.maximum(1e-300,np.abs(raw_values))
            err=float(errors.max())
            high=max(high,err)
            if err>1e-12:
                j,k=np.unravel_index(errors.argmax(),errors.shape)
                flags.append(dict(audit=a['audit'],tf=tf,field=int(j),utc=str(datetime.fromtimestamp(int(now[k])/1000,UTC)),
                             expected=raw_values[j,k],actual=new_values[j,k],error=err))
            if i%2000==1999:print(tf,i+1,n,high,len(flags),flush=True)
        totals[tf]=dict(securities=len(items),bars=n,adjusted=changed,suspensions=excluded,max_relative_error=high)
    totals['discrepancies']=len(flags)
    totals['net_events']=sum(map(len,events.values()))
    if flags:save(root/'factor-exceptions.csv',flags)
    assert not flags and totals['net_events']==48701
    assert totals['15m']['bars']==154541741 and totals['1d']['bars']==6464312
    (root/'checked-factor-paths.json').write_text(json.dumps(totals,indent=2)+'\n')
    print(totals,flush=True)

if __name__=='__main__':
    with localcontext() as ctx:
        ctx.prec=50
        run()
