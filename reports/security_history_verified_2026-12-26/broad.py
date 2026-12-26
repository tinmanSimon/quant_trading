"""Supplement the date-unbounded comparison with an issuer-word search, including broken OTC spellings."""
from inventory import *
from all_gaps import token
from difflib import SequenceMatcher
from connections import fields
import re,unicodedata

def words(name):
    t = unicodedata.normalize("NFKD",name).encode("ascii","ignore").decode().upper()
    t = re.sub(r'\bA(CQUISITION|CQN)\b','ACQ',t)
    t = re.sub(r'\b(GROUP|GRP|HOLDINGS?|HLDGS?|HLDG|INCORPORATED|INC|CORP(ORATION)?|COMMON|ORDINARY|SH(ARE)?S?|ORD|LIMITED|LTD|PLC|THE|CLASS|STOCK|COMPANY|CO|COM|SECURITIES|U[NSP]*/ADR|ETFS?|NEW)\b',' ',t)
    return re.findall('[A-Z0-9]+',t)
def labels(n):
    w=words(n)
    return w,''.join(w)[:17]
def search():
    n={r['part']:r for r in read_csv(work/'nodes.csv')}
    paths=defaultdict(list)
    for r in read_csv(work/'timeline.csv'):paths[r['audit']].append(r)
    used={r['part'] for p in paths.values() for r in p}
    seen={(r['old'],r['new']) for r in read_csv(work/'link-decisions.csv')}
    seen.update((r['a'],r['b']) for r in read_csv(work/'late-candidates.csv'))
    rows=[]
    def keys(q,side):
        w,s=labels(q[side+'_name'])
        out=[s[:5] if len(s)>=5 else s]
        if w and len(w[0])>=4:out.append(w[0][:6])
        if len(w)>1 and w[0] in ('US','USA','AMERICAN','UNITED','GLOBAL','FIRST','CHINA','CANADA','LATIN','SPAC'):out.append(w[1][:5])
        out+=['~'+q['ticker'][:3]] if len(q['ticker'])>=3 else []
        out+=[token(q,side)[:5]]
        return {k for k in out if len(k)>=3}
    for future in (True,False):
        side1,side2=('last','first') if future else ('first','last')
        table=defaultdict(list)
        for k,r in n.items():
            if k in used or r['local'] or not r[side2]:continue
            for key in keys(r,side2):
                table[key].append(k)
        for a,p in paths.items():
            for i,t in enumerate(p):
                d=t[side1]
                if d==('2026-12-24' if future else '2021-12-31'):continue
                q=n[t['part']]
                d2=(p[i+1]['first'] if i<len(p)-1 else '2026-12-25') if future else (p[i-1]['last'] if i else '2021-12-30')
                groups=keys(q,side1)
                for k in {part for key in groups for part in table[key]}:
                    r=n[k]
                    if not (d<r['first']<=r['last']<d2 if future else d2<r['first']<=r['last']<d):continue
                    if q[side1+'_market']!='otc' and r[side2+'_market']!='otc':continue
                    x,y=(q,r) if future else (r,q)
                    if (x['part'],y['part']) in seen:continue
                    xname,yname=x['last_name'],y['first_name']
                    w,s=labels(xname);v,u=labels(yname)
                    if not s or not u:continue
                    overlap=SequenceMatcher(None,s,u).ratio()
                    same=x['ticker']==y['ticker']
                    if not same and not (s[:5]==u[:5] or (w[0]==v[0] and len(w[0])>=4) or overlap>.65):continue
                    if not same and r[side2+'_type'] in ('WARRANT','RIGHT','UNIT','ETF','ETN','ADRC','PFD') and r[side2+'_type']!=q[side1+'_type']:continue
                    if not same and (re.search(r'\b(WTS?|RTS?|PFD|D/S|WT EXP|WARRANT|SER [A-Z]|PREF|UTS|ADR)\b',r[side2+'_name']) and q[side1+'_type']=='CS'): continue
                    if not same and overlap<.52 and not(s.startswith(u) or u.startswith(s)) and len(w[0])<7:continue
                    row=dict(audit=a,old=x['part'],new=y['part'],left=x['last'],right=y['first'],x=x['ticker'],y=y['ticker'],prev=xname,next=yname,overlap=round(overlap,2),prior=x['last_close'],following=y['first_open'])
                    rows.append(row)
    rows.sort(key=lambda r:(-r['overlap'],r['x'],r['y']))
    print(len(rows),len({(r['x'],r['y']) for r in rows}))
    save(work/'word-check.csv',rows)
if __name__=='__main__':search()
