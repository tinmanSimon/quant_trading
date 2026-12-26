"""Look for short OTC suffixes inside the newly corroborated, supplemental histories."""
from inventory import *
import pyarrow as pa
def screen():
 seq=json.load(open(work/'chains.json'))
 valid=pa.Table.from_pylist([{'part':k} for s in seq for k in s if k[0]=='$'])
 with duckdb.connect() as db:
    db.execute(f"""set threads=6;create view tape as select * from '{work}/tagged.parquet';
    create temp table gaps as with terms as (select part,ticker,d,lag(d) over w dt,i,lag(i) over w k,lag(name ignore nulls) over w n,lag(share_class_figi ignore nulls) over w f,lag(composite_figi ignore nulls) over w c from tape semi join valid using(part) window w as(partition by part order by i)) select * from terms where i-k>=2;
    create temp table checks as
       select t.part parent,t.dt,t.d dt2,b.part,b.ticker,b.d,b.name,t.n,'suffix' criteria from gaps t join tape b on left(b.ticker,4)=left(t.ticker,4)
        where b.i>t.k and b.i<t.i and b.ticker!=t.ticker and b.market='otc' and right(b.ticker,1) in ('D','F','Q','Y')
       union all select t.part,t.dt,t.d,b.part,b.ticker,b.d,b.name,t.n,'same' from gaps t join tape b on t.f=b.share_class_figi
        where b.i>t.k and b.i<t.i and b.ticker!=t.ticker;
    copy (select parent,dt,dt2,part,any_value(n) old_name,any_value(name) new_name,min(d) first_seen,max(d) last_seen,count(distinct d) sessions,string_agg(distinct criteria,'|') evidence from checks group by parent,dt,dt2,part order by sessions desc,parent)
    to '{work}/remote-inside.csv' (format csv,header)""")
 rr=read_csv(work/'remote-inside.csv')
 print('Reviewed',len(rr),len(set((r['parent'],r['part']) for r in rr)))
 print(' '.join(sorted(set(r['parent'].split('@')[0]+'>'+r['part'].split('@')[0] for r in rr)))[:700])
if __name__=='__main__':screen()
