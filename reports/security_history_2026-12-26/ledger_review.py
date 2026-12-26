"""Reconcile local events and raw close evidence, including ambiguous issuer disclosures."""
from link_screen import *
from collections import Counter,defaultdict
from pathlib import Path
import math
def review():
    sp,di=ledger()
    parts=read_csv(work/'parts.csv')
    raw={r['local']:r for r in read_csv(work/'universe.csv')}
    prior=json.load(open(next(Path('data/corporate_actions').glob('d708fcbe*.json'))))['snapshot']
    old=defaultdict(list)
    for r in prior['events']:old[r['symbol'],r['effective_at'][:10]].append(r)
    covered={c['symbol'] for c in prior['coverage'] if c['status']=='complete'}
    dates=days()
    prevday={d:t for t,d in zip(dates,dates[1:])}
    with duckdb.connect() as db:
        db.execute(f"""set threads=6;create temp table bars as select symbol,d,op,cl,lag(d) over w previous,lag(cl) over w pc from '{work}/days-1d.parquet' window w as(partition by symbol order by d)""")
        hh=[dict(symbol=r['local'],day=date.fromisoformat(d)) for r in parts for d in {v['ex_dividend_date'] for v in di[r['ticker']]} if r['first']<=d<=r['last']]
        import pyarrow as pa
        hh=pa.Table.from_pylist(hh)
        closes={(s,str(t)):(str(p),pc,op) for s,t,p,pc,op in db.execute("""select symbol,day,b.previous,b.pc,b.op from hh left join bars b on b.symbol=hh.symbol and b.d=hh.day""".replace('select symbol','select hh.symbol')).fetchall()}
    results=[]
    for p in parts:
        s=p['local'];ticker=p['ticker'];a=p['first'];b=p['last']
        dividends=defaultdict(list)
        for t in di[ticker]:dividends[t['ex_dividend_date']].append(t)
        for d,rs in sorted(dividends.items()):
            if d<a or d>b:continue
            pd,cl,op=closes.get((s,d),('',None,None))
            ev=old.get((s,d),[])
            amts=[float(t['cash_amount']) for t in rs]
            cur='|'.join(sorted({t.get('currency') or '-' for t in rs}))
            factors=[float(t.get('historical_adjustment_factor') or 0.) for t in rs]
            dv=[e for e in ev if e['event_type'] in ('cash_dividend','special_cash_dividend')]
            factor=math.prod(t['price_factor'] for t in dv) if dv else None
            expected=(1-sum(amts)/cl) if (cl and cur=='USD') else None
            diffpct=abs(factor-expected)*100 if expected!=None and factor!=None else None
            results.append(dict(part=p['part'],stock=ticker,date=d,covered=int(s in covered),legs=len(rs),amounts='|'.join(str(v) for v in amts),currency=cur,days='|'.join(str(r.get('pay_date')) for r in rs),types='|'.join(str(r.get('distribution_type')) for r in rs),day_before=pd,previous_ok=int(pd==prevday.get(d)),close=cl,op=op,act_factor=factor,expected=expected,diffpct=diffpct,cumulative='|'.join(str(v) for v in factors),source='|'.join(e['source_ref'] for e in dv)))
    save(work/'cash.csv',results)
    print('cash in bars',len(results),'covered',sum(r['covered'] for r in results),'missing',sum(r['covered'] and r['act_factor']==None for r in results),'fx',Counter(r['currency'] for r in results if r['currency']!='USD'))
    print('delta in pct',Counter(next((x for x in (0.0001,.001,.005,.01,.05,.1,.25,.5,1,2,10,50) if r['diffpct']<=x),1000) for r in results if r['diffpct']!=None))
    drift=sorted((r for r in results if (r['diffpct'] or 0)>.05),key=lambda r:-r['diffpct'])
    if drift:save(work/'drift.csv',drift)
    print('outliers',len(drift),len({r['part'] for r in drift}),' '.join(r['part']+'-'+r['date'][2:7]+'='+str(round(r['diffpct'],2)) for r in drift[:24]))
    print('excluded',Counter(r['part'] for r in results if not r['covered']))
    save(work/'unresolved-dividends.csv',[r for r in results if not r['covered']])
    future=[]
    for (s,d),a in old.items():
        p=raw[s]
        if d>p['last']:
            future.append(dict(s=s,last=p['last'],d=d,kind='|'.join(t['event_type'] for t in a),factors=math.prod(t['price_factor'] or 1 for t in a)))
    print('after last trade',len(future),len({r['s'] for r in future}),Counter(r['kind'] for r in future))
    save(work/'after-last-trade.csv',future)
if __name__=='__main__':review()
