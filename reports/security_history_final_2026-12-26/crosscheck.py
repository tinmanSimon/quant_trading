"""Reconcile externally screened event leads against the dated price paths.
Conflicting events prompt investigation. The secondary source is never used to generate automatic adjustments.
"""
from inventory import *
from datetime import timedelta
from decimal import Decimal as D
import re
def cross():
    urls={p[-4:]:p for p in json.load(open(root/'sources.json')).values() if 'tradelogsoftware.com/hc/' in p}
    events=[]
    for yr,url in sorted(urls.items()):
        for d,kind,x,y,num,den in json.load(open(work/f'compare-{yr}.json')):
            events.append(dict(day=d,kind=kind,x=x,y=y,num=num,den=den,source=url))
    seen=defaultdict(list)
    paths=defaultdict(list)
    external=defaultdict(list)
    seenparts=set()
    for r in read_csv(work/'timeline.csv'):
        seen[r['ticker']].append(r)
        paths[r['audit']].append(r)
        seenparts.add(r['part'])
    for n in read_csv(work/'nodes.csv'):
        if n['part'] not in seenparts:external[n['ticker']].append(n)
    actions=defaultdict(list)
    for r in read_csv(work/'actions.csv'):
        if D(r['shares'])!=1:actions[r['audit']].append(r)
    def days(a,b):
        return (date.fromisoformat(a)-date.fromisoformat(b)).days
    def legnear(a,d):
        return max(days(a['first'],d),days(d,a['last']),0)
    checks=[]
    for r in events:
        d,x,y=r['day'],r['x'],r['y']
        candidates=[q for q in seen[x] if legnear(q,d)<=366 and days(q['first'],d)<=4]
        to=[q for q in seen[y] if legnear(q,d)<=366 and days(d,q['last'])<=4]
        rank=lambda q:legnear(q,d)
        a=min(candidates,key=rank,default={})
        b=min(to,key=rank,default={})
        if not a and not b:continue
        row=dict(**r,frm=a.get('audit',''),to=b.get('audit',''),end=a.get('last',''),start=b.get('first',''),
            old_name=a.get('last_name',''),new_name=b.get('first_name',''),category='',left='',right='',detail='')
        if not a and x in external:
            z=min(external[x],key=rank)
            if legnear(z,d)<366:
                row.update(old_name=z['last_name'],end=z['last'],left=z['part'])
        if not b and y in external:
            z=min(external[y],key=rank)
            if legnear(z,d)<366:
                row.update(new_name=z['first_name'],start=z['first'],right=z['part'])
        if r['kind']=='split':
            h=min(candidates+to,key=rank)
            p=paths[h['audit']]
            near=[i for i in actions[h['audit']] if abs(days(i['ex_date'],d))<=15]
            matches=[i for i in near if abs(D(i['shares'])*D(r['den'])-D(r['num']))<D('.00001')]
            if matches:status='same' if matches[0]['ex_date']==d else 'date'
            elif near:status='ratio'
            elif p[0]['first']>=d or p[-1]['last']<d:status='boundary'
            elif h['first']<=d<=h['last'] or legnear(h,d)<9:status='unmatched'
            else:status='outside'
            row['detail']='|'.join(t['ex_date']+' '+t['shares'][:10] for t in near)
        else:
            if row['frm'] and row['frm']==row['to']:status='linked'
            elif a and b:status='two'
            elif row['left'] or row['right']:status='external'
            else:status='other'
        row['category']=status
        checks.append(row)
    print(len(events),'leads',Counter((r['kind'],r['category']) for r in checks))
    save(work/'secondary-check.csv',checks)
if __name__=='__main__':cross()
