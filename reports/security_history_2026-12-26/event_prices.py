"""Compare every multiplication or cash adjustment with unadjusted trading prints.
Open-price ratios only indicate candidates for investigation. They do not prove an event.
"""
from inventory import *
from connections import days
from bisect import bisect_left
import math
def build():
    raw=read_csv(work/'instruments-actions.csv')
    dates=days()
    with duckdb.connect() as db:
        db.execute("""set threads=6;set memory_limit='8GB';""")
        db.execute(f"""create temp table actions as select distinct audit,day::varchar d from '{work}/instruments-actions.csv';
           create temp table by_day as select audit,d,ticker,cl,pc,op,prev,lo,hi,market from '{work}/audit-bars.parquet';
           create temp table matched as select a.audit,a.d,b.d as on_day,b.prev,b.ticker,b.pc,b.op,b.cl,b.lo,b.hi,b.market from actions a asof left join by_day b on a.audit=b.audit and a.d<=b.d;""")
        obs={(a,d):dict(eff=e,prev=p,target=x,close=cl,op=op,post=post,low=lo,high=hi,market=m) for a,d,e,p,x,cl,op,post,lo,hi,m in db.table('matched').fetchall()}
    rows=[]
    for r in raw:
        k,d=r['audit'],r['day']
        ev=obs[k,d]
        a,b=ev['prev'],ev['eff']
        delta=(bisect_left(dates,b)-bisect_left(dates,a)-1) if a and b else None
        pc=ev['close']
        gap=ev['op']/pc if pc and ev['op'] else None
        shares=float(r['shares'] or 1)
        cash=float(r['cash'] or 0)
        effective=(shares*gap) if gap else None
        rows.append(dict(**r,**ev,empty=delta,observed=gap,adjusted=effective,portion=cash/pc if cash and pc else None))
    save(work/'action-prices.csv',rows)
    sp=[r for r in rows if r['shares']]
    ca=[r for r in rows if r['cash']]
    print('on or after last, before first',Counter((r['day']>=r['last'],r['day']<=r['first']) for r in rows))
    for label,rr in [('split',sp),('cash',ca)]:
        print(label,len(rr),'off day or gap',Counter((r['eff']!=r['day'],bool(r['empty'])) for r in rr))
    out=[r for r in sp if r['adjusted'] and abs(math.log(r['adjusted']))>.47]
    print('abnormal splits',len(out),' '.join(r['symbol']+'='+str(round(r['adjusted'],3)) for r in out))
    save(work/'inspect-splits.csv',out)
    big=sorted([r for r in ca if (r['portion'] or 0)>.19],key=lambda r:-r['portion'])
    print('cash >19%',len(big),' '.join(r['symbol']+'='+str(round(r['portion'],3)) for r in big[:31]))
    if big:save(work/'inspect-cash.csv',big)
    print('gaps',' '.join(r['symbol']+'@'+r['day'] for r in ca if (r['eff']!=r['day'] or r['empty']) and not r['symbol']=='STRC')[:500])
if __name__=='__main__':build()

