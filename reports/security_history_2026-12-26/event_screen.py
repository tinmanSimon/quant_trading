"""Identify the security legally affected on the ex-date, not just the provider code.
One lookup per vendor event. A switch may be recorded under the old or the new code.
Near, unmatched and repeated events are separated for explicit review.
"""
from inventory import *
from link_screen import ledger,days
from decimal import Decimal as D
from datetime import timedelta
from bisect import bisect_right,bisect_left
import math
def candidates():
    paths=defaultdict(list)
    by_symbol=defaultdict(list)
    for r in read_csv(work/'timeline.csv'):
        r['n']=int(r['n'])
        paths[r['audit']].append(r)
        by_symbol[r['ticker']].append(r)
    splits,divs=ledger()
    def grouped():
        for is_split,table in ((1,splits),(0,divs)):
            for ticker,rs in sorted(table.items()):
                if ticker not in by_symbol: continue
                for r in rs:
                    d=r['execution_date'] if is_split else r['ex_dividend_date']
                    yield ticker,d,is_split,r
    missed=[]
    assigned=[]
    seen=set()
    for ticker,d,is_split,raw in grouped():
        id=raw['id']
        assert id not in seen
        seen.add(id)
        base=dict(symbol=ticker,day=d,type=raw['adjustment_type' if is_split else 'distribution_type'],shares=str(D(raw['split_to'])/D(raw['split_from'])) if is_split else '',cash=raw.get('cash_amount',''),currency=raw.get('currency',''),record=raw.get('record_date',''),pay=raw.get('pay_date',''),frequency=raw.get('frequency',''),cumulative=raw.get('historical_adjustment_factor',''),id=id)
        options=[]
        for r in by_symbol[ticker]:
            chain=paths[r['audit']]
            i=r['n']-1
            if r['first']<=d<=r['last']:options.append((0,r,'within',''))
            elif i and chain[i-1]['last']<d<r['first']:
                options.append((1,r,'before resumption',chain[i-1]['ticker']))
            elif i+1<len(chain) and r['last']<d<=chain[i+1]['first']:
                options.append((2,r,'at switch',chain[i+1]['ticker']))
        if not options:
            r=min(by_symbol[ticker],key=lambda r:min(abs((date.fromisoformat(d)-date.fromisoformat(r[k])).days) for k in ('first','last')))
            before=d<r['first']
            gap=abs((date.fromisoformat(d)-date.fromisoformat(r['first' if before else 'last'])).days)
            missed.append(dict(**base,part=r['part'],gap=gap,when='before' if before else 'after',audit=r['audit'],first=r['first'],last=r['last']))
            continue
        assert len(set(q['audit'] for k,q,w,n in options))==1,(options,d)
        k,r,method,other=min(options,key=lambda t:t[0])
        idx=r['n']-1
        chain=paths[r['audit']]
        if d==r['first'] and idx:method='on entry';other=chain[idx-1]['ticker']
        if d==r['last']:method+=' last quote'
        assigned.append(dict(**base,part=r['part'],audit=r['audit'],n=r['n'],method=method,other=other,first=chain[0]['first'],last=chain[-1]['last']))
    return assigned,missed
def screen():
    events,missed=candidates()
    save(work/'instruments-actions.csv',events)
    save(work/'outside.csv',missed)
    print('all matches',len(events),'missed',len(missed),Counter(r['type'] for r in events))
    print('currencies',Counter(r['currency'] for r in events))
    print('missed near after',Counter(r['type'] for r in missed if r['gap']<=30 and r['when']=='after'))
    print('missed near before',Counter(r['type'] for r in missed if r['gap']<=30 and r['when']=='before'))
    print('scope',Counter(r['method'] for r in events))
    by_day=defaultdict(list)
    for r in events:by_day[r['audit'],r['day']].append(r)
    print('same day',Counter((len(rr),sum(bool(r['shares']) for r in rr)) for _,rr in by_day.items() if len(rr)>1))
    multi=[r for k,rr in by_day.items() if len(rr)>1 for r in rr]
    save(work/'same-day.csv',multi)
    print('splits with another event',' '.join(r['symbol']+'@'+r['day'][2:7] for r in multi if r['shares']))
if __name__=='__main__':screen()
