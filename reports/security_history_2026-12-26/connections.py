"""Generate *candidates*, never publication instructions, from security-level and dated evidence."""
from inventory import work,root,before,read_csv,symbols,save
from references import cached,days
from collections import Counter,defaultdict
from itertools import groupby
import json,sys,duckdb,re,bisect
from datetime import date
keys=['ticker','d','name','cik','composite_figi','share_class_figi','market','type']
def diff(a,b):
    return (date.fromisoformat(a)-date.fromisoformat(b)).days
def fields(s):return set(s.split('|'))-{''} if s else set()
def clean(n):return re.sub(r'[^A-Z0-9]','',n.upper())
def norm(n):
    v=n.upper().replace(' CL A ',' CLASS A ')
    v=re.split(r'\b(?:CLASS [A-Z]|COMMON|ORDINARY|SHARES|COM |WARRANT|UNITS?|SERIES|PREFERRED|SUBORDINATE|CORPORATION|CORP\.?\b|INC\.?\b|LTD\.?\b|PLC|LLC|AMERICAN DEPOSITARY|LIMITED|HOLDINGS?)\b',v)[0]
    return clean(v)
def names(r):return fields(r['name'])
def kind(n,t):
    n=n.upper()
    if 'WARRANT' in n or t in ('WARRANT','WTS'):return 'W'
    if 'PREFERRED' in n or t in ('PFD','SP'):return 'P'
    if 'UNITS' in n or t=='UNIT':return 'U'
    if 'NOTES' in n or 'DEBENTURE' in n:return 'N'
    if ' RIGHTS' in n or t=='RIGHT':return 'R'
    if ' ETF' in n or t in ('ETF','ETS','FUND','ETN'):return 'E'
    return 'C'
def ref_details(a,b):
    return dict(shared_class='|'.join(sorted(fields(a['share_class_figi'])&fields(b['share_class_figi']))),
     shared_figi='|'.join(sorted(fields(a['composite_figi'])&fields(b['composite_figi']))),
     shared_cik='|'.join(sorted(fields(a['cik'])&fields(b['cik']))),
     same_name=int(bool({clean(n) for n in names(a)}&{clean(n) for n in names(b)})),
     same_root=int(any(len(x)>=3 for x in {norm(n) for n in names(a)}&{norm(n) for n in names(b)})),
     same_kind=int(kind(a['last_name'],a['type'])==kind(b['first_name'],b['type'])))
def events():
    triples=defaultdict(set)
    for k in ('figis','events','extraevents'):
        for rec in cached(work/(k+'.jsonl')):
            ev=sorted((r['date'],r['ticker_change']['ticker']) for r in rec.get('results',{}).get('events',[]) if r.get('ticker_change'))
            for (a,x),(b,y) in zip(ev,ev[1:]):
                if '2022-01-01'<=b<='2026-12-24' and x!=y and x and y:
                    triples[x,y,b].add('events')
    for r in read_csv(work/'secondary.csv'):
        triples[r['old'],r['new'],r['day']].add('secondary')
    return triples
def local_links(parts,external):
    bydate=sorted((r['first'],s) for s,r in parts.items() if r['first_open'])
    bysym=defaultdict(list)
    for s,r in parts.items():bysym[r['ticker']].append(r)
    proposals=[]
    dates=defaultdict(list)
    for (x,y,d),v in external.items():dates[x,y].append((d,v))
    for k,a in parts.items():
        if not a['last_close']:continue
        for day,m in bydate[bisect.bisect_right(bydate,(a['last'],'~')):]:
            delta=diff(day,a['last'])
            if delta>129:break
            b=parts[m]
            if a['ticker']==b['ticker']:continue
            sources={v for d,vs in dates[a['ticker'],b['ticker']] if abs(diff(d,day))<=10 for v in vs}
            props=ref_details(a,b)
            precise=props['shared_class'] or props['shared_figi']
            if not (precise or sources or props['same_name'] or (delta<=32 and props['same_kind'] and (props['shared_cik'] or props['same_root']))):continue
            if (not precise and not sources and not props['same_name'] and not props['same_root'] and kind(a['last_name'],a['type'])=='E'):continue
            proposals.append(dict(old=k,new=m,source=a['ticker'],target=b['ticker'],last=a['last'],first=day,gap=delta,close=a['last_close'],op=b['first_open'],ratio=round(float(b['first_open'])/float(a['last_close']),5),**props,sources='|'.join(sorted(sources)),prev_kind=kind(a['last_name'],a['type']),new_kind=kind(b['first_name'],b['type']),previous_name=a['last_name'],next_name=b['first_name']))
    save(work/'local-proposals.csv',proposals)
    print('local proposals',len(proposals),Counter('ids' if r['shared_class'] or r['shared_figi'] else 'event' if r['sources'] else 'same' if r['same_name'] else 'root' if r['same_root'] else 'cik' for r in proposals))
def all_links(parts,external):
    # Successive observations grouped by a security identifier. Include the same ticker
    # coming back to its original security after an intervening label.
    with duckdb.connect() as db:
        db.execute(f"""set threads=6;create temp table obs as select * from '{work}/sightings.parquet';
        create view rec as select * from '{work}/records.parquet';""")
        paths=defaultdict(set)
        for key in ('share_class_figi','composite_figi'):
            table=db.execute(f"""with names as(select {key} from rec semi join obs using({key}) group by 1 having count(distinct ticker)>1)
            select distinct {key},d,ticker,market from rec semi join names using({key}) order by 1,2,3""").fetchall()
            for uid,rows in groupby(table,key=lambda t:t[0]):
                entries=defaultdict(set)
                for _,d,s,m in rows:entries[d].add(s)
                prev=set();dt=''
                for d,syms in entries.items():
                    if len(syms)>1:continue
                    if prev and prev!=syms and diff(d,dt)<210:
                        paths[next(iter(prev)),next(iter(syms)),dt,d].add(uid)
                    prev=syms;dt=d
        # Try same CIK for incomplete security references. Match by asset type and adjacent dates.
        cik=db.execute("""with cand as (select cik from obs where cik is not null group by 1),
          a as(select ticker,cik,min(d) first_seen,max(d) last_seen,arg_min(name,d) first_name,arg_max(name,d) last_name,arg_min(type,d) typ from rec semi join cand using(cik) group by ticker,cik),
          b as(select cik from a group by 1 having count(*)<16)
          select a.ticker,z.ticker,a.last_seen,z.first_seen,a.last_name,z.first_name,a.typ,z.typ,a.cik from a join a z on a.cik=z.cik and a.ticker<>z.ticker and z.first_seen::date-a.last_seen::date between 1 and 62 semi join b on a.cik=b.cik""").fetchall()
    pairs=defaultdict(set)
    for (x,y,a,b),ids in paths.items():pairs[x,y,a,b].update(ids)
    for x,y,a,b,n,m,tx,ty,issuer in cik:
        if kind(n,tx)!=kind(m,ty) or kind(n,tx) in ('E',):continue
        pairs[x,y,a,b].add(issuer)
    ds=days()
    for (x,y,d),sources in external.items():
        prev=ds[max(0,bisect.bisect_left(ds,d)-1)]
        matches=[k for k in pairs if k[0]==x and k[1]==y and k[2]<=d<=k[3]]
        if matches:
            for k in matches:pairs[k].update(sources)
        else:pairs[x,y,prev,d].update(sources)
    bysymbol=defaultdict(list)
    for s,r in parts.items():bysymbol[r['ticker']].append((s,r))
    result=[]
    for (x,y,a,b),uids in sorted(pairs.items()):
        left=[s for s,r in bysymbol[x] if -12<=diff(r['last'],a)<=max(diff(b,a)+10,15) and r['first']<=b]
        right=[s for s,r in bysymbol[y] if -12<=diff(b,r['first'])<=max(diff(b,a)+10,15) and r['last']>=a]
        result.append(dict(old=x,new=y,prev_seen=a,next_seen=b,old_parts='|'.join(left),new_parts='|'.join(right),evidence='|'.join(sorted(uids))))
    save(work/'all-proposals.csv',result)
    print('all proposals',len(result),Counter((bool(r['old_parts']),bool(r['new_parts'])) for r in result))
if __name__=='__main__':
    parts={r['part']:r for r in read_csv(work/'parts.csv')}
    ext=events()
    local_links(parts,ext)
    all_links(parts,ext)
