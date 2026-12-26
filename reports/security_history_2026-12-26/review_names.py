"""Flag different names at gaps, changes of security type or class and abrupt discontinuities."""
from observations import sql
from inventory import read_csv,work,save
from collections import defaultdict, Counter
from datetime import date
import json,re,difflib
rows={r['local']:r for r in read_csv(work/'universe.csv')}
stats={r['local']:r for r in read_csv(work/'stats.csv')}
flags=defaultdict(list)
for r in read_csv(work/'breaks.csv'):flags[r['symbol']].append(r)
def compare(a,b):
    simplify=lambda n:re.sub('[^A-Z0-9]','',n.upper())
    x,y=simplify(a)[:16],simplify(b)[:16]
    return round(difflib.SequenceMatcher(None,x,y).ratio(),2)
def dategap(d,a):return (date.fromisoformat(d)-date.fromisoformat(a)).days
res=[]
with sql() as db:
    prev={}
    for s,day,n,figi,share,cik,kind,mkt in db.execute("""select local,d,name,composite_figi,share_class_figi,cik,type,market from obs where local in (select local from stats where n_name>1 or n_share_class_figi>1 or n_type>1) order by local,d""").fetchall():
        if s in prev:
            a,name,pid,pclass,pcik,pkt,market=prev[s]
            o=rows[s]
            score=compare(n,name)
            near=[r for r in flags[s] if r['d']>=a and r['prev_day']<=day]
            near.sort(key=lambda r:(int(r['gap'])>=25,abs(float(r['ratio'])-1)),reverse=True)
            gap=max([0]+[dategap(y,x) for x,y,*_ in json.loads(o['gaps']) if y>=a and x<=day])
            jumped=near and (float(near[0]['ratio'])>1.55 or float(near[0]['ratio'])<.64)
            if ((name!=n and (gap>=21 or score<.35 or jumped or mkt!=market or (kind!=pkt and kind and pkt))) or (pclass and share and pclass!=share)):
                res.append(dict(local=s,start=a,end=day,similarity=score,gap=gap,price_day=near[0]['d'] if near else '',ratio=round(float(near[0]['ratio']),4) if near else '',prev_market=market,market=mkt,prev_name=name,name=n,prev_class=pclass,share=share,prev_cik=pcik,cik=cik,prev_type=pkt,type=kind))
        prev[s]=(day,n,figi,share,cik,kind,mkt)
save(work/'review-changes.csv',res)
print(len(res),len({r['local'] for r in res}))
for r in res:
    if (r['gap']>=14 or r['prev_market']!=r['market']) and r['similarity']<.45 and (not r['prev_class'] or not r['share'] or r['share']!=r['prev_class']):
        print(r['local'],r['gap'],r['prev_name'][:18],r['name'][:18])
