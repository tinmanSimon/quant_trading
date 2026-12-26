from connections import *
import gzip,math
from pathlib import Path
from datetime import timedelta
def ledger():
    splits=defaultdict(list)
    divs=defaultdict(list)
    for endpoint,k,w in [('splits','execution_date',splits),('dividends','ex_dividend_date',divs)]:
        for path in sorted(work.glob(endpoint+'-*.json.gz')):
            for r in json.load(gzip.open(path))['results']:w[r['ticker']].append(r)
    return splits,divs
def measures(splits,divs,x,y,day,last):
    factors=set()
    split_info=[]
    cash_info=[]
    for s in set([x,y]):
        for a in splits.get(s,[]):
            d=a['execution_date']
            if -3<=diff(d,last) and diff(d,day)<=4:
                f=float(a['split_from'])/float(a['split_to'])
                split_info.append((s,d,round(f,6)))
                if last<=d<=day or diff(d,day)==1 or (last>d and diff(last,d)<=1):
                    factors.add(round(f,9))
        for a in divs.get(s,[]):
            d=a['ex_dividend_date']
            if -3<=diff(d,last) and diff(d,day)<=4:
                cash_info.append((s,d,a['cash_amount']))
    return math.prod(factors),split_info,cash_info
def screen():
    splits,divs=ledger()
    rows=read_csv(work/'local-proposals.csv')
    proposals=[]
    ds=days()
    for r in rows:
        a,b=r['source'],r['target']
        last,day=r['last'],r['first']
        factor,ss,cs=measures(splits,divs,a,b,day,last)
        sessions=bisect.bisect_left(ds,day)-bisect.bisect_right(ds,last)
        adjusted=round(float(r['ratio'])/factor,4)
        if 'w' in a or 'w' in b or 'when issued' in r['previous_name'].lower():group='WI'
        elif r['shared_class'] or r['shared_figi']:group='id'
        elif r['same_name']=='1':group='name'
        elif r['sources']:group='events'
        elif r['shared_cik']:group='cik'
        else:group='weak'
        acquisition=int(bool(re.search(r'\b(acquisit\w*|acq|spac|blank check|capital acquisition|special purpose|merger corp)\b',r['previous_name'].lower())))
        proposals.append(dict(old=r['old'],new=r['new'],when=day,group=group,spac=acquisition,missed=sessions,relative=adjusted,split=factor,near_splits=json.dumps(ss),near_cash=json.dumps(cs),**{k:v for k,v in r.items() if k not in ('old','new')}))
    save(work/'local-screen.csv',proposals)
    print(Counter((r['group'],r['spac']) for r in proposals))
    for label,check in [('split',lambda r:r['near_splits']!='[]'),('cash',lambda r:r['near_cash']!='[]'),('discontinuity',lambda r:r['missed'] or not .6<=r['relative']<1.6)]:
        rr=[r for r in proposals if check(r)]
        print(label,len(rr))
        save(work/(label+'-review.csv'),rr)
        print(' '.join(r['old']+'>'+r['new']+'('+str(r['relative'])+')' for r in rr if r['group']!='weak' and (not r['spac'] or not .5<r['relative']<1.6))[:980])
if __name__=='__main__':screen()
