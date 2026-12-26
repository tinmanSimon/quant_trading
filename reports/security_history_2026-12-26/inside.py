"""Find short switches that returned to the original ticker between two local prices."""
from inventory import *
def investigate():
 with duckdb.connect() as db:
    db.execute(f"""set threads=6;set memory_limit='6GB';
    create view tape as select * from '{work}/*-tape.parquet';
    create view parts as select * from read_csv('{work}/parts.csv',all_varchar=true);
    create temp table edges as
    with start as (select part,t.*,lag(t.i) over w k,lag(t.d) over w dt,lag(t.name) over w previous,lag(t.cik ignore nulls) over w ipc,lag(t.share_class_figi ignore nulls) over w ipf,lag(t.composite_figi ignore nulls) over w ipcf
    from tape t join parts p using(ticker) where t.d between p.first and p.last
    window w as(partition by p.part order by i))
    select * from start where k<i-1;
    copy (with matches as (
    select a.part,a.dt,a.d as dt2,b.ticker,b.d,b.name,'share' reason from edges a join tape b on b.share_class_figi=a.ipf
    where a.k<b.i and a.i>b.i and a.ticker!=b.ticker
    union all select a.part,a.dt,a.d as dt2,b.ticker,b.d,b.name,'composite' reason from edges a join tape b on b.composite_figi=a.ipcf
    where a.k<b.i and a.i>b.i and a.ticker!=b.ticker
    union all select a.part,a.dt,a.d as dt2,b.ticker,b.d,b.name,'name' reason from edges a join tape b on b.name=a.previous
    where a.k<b.i and a.i>b.i and a.ticker!=b.ticker
    ) select part,dt,dt2,ticker,any_value(name) other_name,min(d) first_seen,max(d) last_seen,count(distinct d) sessions,string_agg(distinct reason,'|' order by reason) criteria from matches group by part,dt,dt2,ticker order by part,dt)
    to '{work}/inside.csv' (format csv,header);
    """)
 cases=read_csv(work/'inside.csv')
 print('Matched gaps',len(cases),Counter(r['criteria'] for r in cases))
 print(' '.join(r['part']+'>'+r['ticker'] for r in cases[:55]))
if __name__=='__main__':investigate()
