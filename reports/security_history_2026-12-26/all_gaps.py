"""Recheck both ends of all included histories without any upper limit on gaps."""
from inventory import *
from connections import norm,fields,clean,kind
from other_names import abbreviate
from difflib import SequenceMatcher
import re
def update(name):
    s=abbreviate(name)
    return s.replace("HLDGS","").replace("BIOTECH","BIO").replace('RESEARCH','RSCH')
def token(n,side):
    name=n[side+'_name']
    return update(name) if name else ''
def issuer_names(n):
    ns=set()
    for entry in fields(n['name']) | {n['first_name'],n['last_name']}:
        for x in (update(entry),norm(entry),clean(entry)):
            if len(x)>=4 and x not in ('FIRST','GLOBAL','INTERNATIONAL','FUND','NORTH','AMERICA','NEW','UNITED','ALPHA',
                                         'AMER','THETRUST','CAPITAL','ORDINARY','NATIONAL','FIRSTTRUST','TRUST','GROUP','DIREXION',
                                         'SECURITY','ETF','ISHARES','SPDR','HEALTH','INDEX','GROWTH','EMERGING','PIMCO','PROC',
                                         'SHS','INVESCO','DAILY','WORLD','ISHARESCORE','AMERICAN','GOLDMAN','VANECK'):
                ns.add(x)
    return ns
def index(n):
    result={('name',s) for s in issuer_names(n)}
    for f in ('cik','composite_figi','share_class_figi'):
        result.update((f,k) for k in fields(n[f]))
    result.add(('ticker',n['ticker']))
    for s in (token(n,'first'),token(n,'last')):
        if len(s)>=4:result.add(('prefix',s[:4]))
    if n['ticker'].isupper() and len(n['ticker'])>=3:
        result.add(('ticker-prefix',n['ticker'][:3]))
        if n['ticker'][-1] in 'DFQY':result.add(('root',n['ticker'][:-1]))
        result.add(('root',n['ticker']))
    return result
def find():
    nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
    paths=defaultdict(list)
    for r in read_csv(root/'timeline.csv'):paths[r['audit']].append(r)
    used={r['part'] for p in paths.values() for r in p}
    first={p[0]['part']:a for a,p in paths.items()}
    last={p[-1]['part']:a for a,p in paths.items()}
    allowed={p for p in nodes if p not in used and not nodes[p]['local']}
    known={(r['old'],r['new']):r for r in read_csv(root/'link-decisions.csv')}
    keys={p:index(n) for p,n in nodes.items() if n['first'] and n['last']}
    starts=defaultdict(list)
    ends=defaultdict(list)
    for p,items in keys.items():
        for k in items:
            if p in allowed or p in first:starts[k].append(p)
            if p in allowed or p in last:ends[k].append(p)
    candidates=defaultdict(set)
    for side,anchors,kvs in [('end',last,starts),('start',first,ends)]:
        for p,audit in anchors.items():
            previous=side=='end'
            if (previous and paths[audit][-1]['last']=='2026-12-24') or (
                    not previous and paths[audit][0]['first']=='2021-12-31'):continue
            for key in keys[p]:
                for q in kvs[key]:
                    if p==q:continue
                    a,b=(p,q) if previous else (q,p)
                    if (a,b) in known or last.get(a) and first.get(b)==last[a]:continue
                    candidates[a,b].add(key[0])
    rows=[]
    for (a,b),ids in candidates.items():
        x,y=nodes[a],nodes[b]
        old=last.get(a); new=first.get(b)
        left=paths[old][-1]['last'] if old else x['last']
        right=paths[new][0]['first'] if new else y['first']
        if right<=left:continue
        X,Y=x['ticker'],y['ticker']
        if X==Y:continue
        gap=(date.fromisoformat(right)-date.fromisoformat(left)).days
        C,D=token(x,'last'),token(y,'first')
        k1,k2=kind(x['last_name'],x['last_type']),kind(y['first_name'],y['first_type'])
        if 'E' in (k1,k2) and not ids&{'share_class_figi','composite_figi','name','root'}:continue
        if k1!=k2 and (k1!='C' or k2 not in ('U','N','P')) and not ids&{'share_class_figi','composite_figi','root'}:continue
        if x['last_type'] in ('ETF','ETN','WARRANT','UNIT') and k1!=k2:continue
        ext='otc' in (x['last_market'],y['first_market'])
        if not (ids&{'share_class_figi','composite_figi','name','root'} or 'cik' in ids and (k1==k2 or ext)):
            if not ext:continue
            if len(C)<3 or len(D)<3:continue
            if C[:3]!=D[:3] and ('ticker-prefix' not in ids or C[:2]!=D[:2]):continue
        ratio=round(SequenceMatcher(None,C[:17],D[:17]).ratio(),3)
        score=10*bool(ids&{'share_class_figi','composite_figi'})+4*('cik' in ids)+5*('root' in ids)+3*('ticker-prefix' in ids)+5*('name' in ids)+int(ratio*6)
        if 'root' not in ids and not ids&{'name','share_class_figi','composite_figi','cik'} and ratio<.58:continue
        if k1!=k2 and ratio<.3 and 'root' not in ids:continue
        if 'E' in (k1,k2) and k1!=k2:continue
        if score<=4 and 'cik' not in ids:continue
        close=x['last_close'];op=y['first_open']
        rows.append(dict(score=score,x=X,y=Y,a=a,b=b,prev=old or '',nxt=new or '',left=left,right=right,
                      gap=gap,ratio=round(float(op)/float(close),4) if close and op and float(close) else '',
                      typ=k1+k2,venues=x['last_market']+'-'+y['first_market'],evidence='|'.join(sorted(ids)),
                      overlap=ratio,prev_name=x['last_name'],next_name=y['first_name']))
    rows.sort(key=lambda r:(-r['score'],r['x'],r['y']))
    print('candidates',len(rows),Counter((r['typ'],r['venues']) for r in rows).most_common(10))
    print('strong',Counter(r['score'] for r in rows))
    print(' '.join(r['x']+'>'+r['y']+'@'+str(r['gap']) for r in rows[:49]))
    save(work/'late-candidates.csv',rows)
if __name__=='__main__':find()
