"""Cross-check every endpoint, including long suspensions and symbols adopted by acquirers."""
from inventory import *
from connections import fields,diff
from itertools import groupby
def scan():
    nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
    chains=json.load(open(work/'chains.json'))
    part={p:s[0] for s in chains for p in s}
    inside={r['child']:part[r['parent']] for r in read_csv(root/'temporary-tickers.csv')}
    by=defaultdict(set)
    for k,r in nodes.items():
        for i in fields(r['share_class_figi']):by[i].add(k)
    with duckdb.connect() as db:
        db.execute(f"""set threads=6;copy (select part,share_class_figi as code,min(d) first_seen,max(d) last_seen,count(*) sessions,
        arg_min(name,d) first_name,arg_max(name,d) last_name from '{work}/tagged.parquet' where share_class_figi is not null
        group by part,share_class_figi) to '{work}/per-class.csv' (format csv,header);""")
    ids={(r['part'],r['code']):r for r in read_csv(work/'per-class.csv')}
    r0=[]
    for s in chains:
        for i,p in [(0,s[0]),(1,s[-1])]:
            r=nodes[p];out=bool(i)
            for value in fields(r['share_class_figi']):
                for z in sorted(by[value]):
                    if z in s or z in inside or (z,value) not in ids:continue
                    other=nodes[z];f=ids[z,value]
                    if out and f['last_seen']<=r['last']:continue
                    if not out and f['first_seen']>=r['first']:continue
                    gap=diff(f['first_seen'],r['last']) if out else diff(r['first'],f['last_seen'])
                    if gap<-9:continue
                    r0.append(dict(a=p if out else z,b=z if out else p,gap=gap,first=f['first_seen'],last=f['last_seen'],external=z,start=other['first'],end=other['last'],sessions=f['sessions'],share_id=value,related=int(z in part),name=f['first_name']))
    save(work/'remaining.csv',r0)
    print('Remaining',len(r0),Counter('overlap' if r['gap']<=0 else 'near' if r['gap']<=185 else 'far' for r in r0))
    print(' '.join(sorted(set(r['a']+'>'+r['b'] for r in r0 if r['gap']>0)))[:1000])
if __name__=='__main__':scan()
