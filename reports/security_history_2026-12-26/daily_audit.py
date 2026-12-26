"""Reconcile exact daily raw bars against the grouped market evidence for every window."""
from inventory import *
def run():
  with duckdb.connect() as db:
    db.execute("set threads=6;set memory_limit='8GB';set TimeZone='UTC'")
    db.execute(f"""create temp table timeline as select * from read_csv('{work}/timeline.csv',all_varchar=true,nullstr='-----');
         create temp table incoming as select symbol as ticker,(timestamp::date)::varchar d,open op,close cl,low lo,high hi,volume vol from '{work}/native-evidence/*-1d-*.parquet' """)
    ipxx=next(r['relative_path'] for r in read_csv(work/'before.csv') if r['symbol']=='IPXX' and r['timeframe']=='1d' and r['layer']=='raw')
    db.execute(f"""insert into incoming select symbol,(timestamp::date)::varchar,open,close,low,high,volume from 'data/{ipxx}' where timestamp::date='2026-12-24'""")
    dup=db.sql("select count(*)-count(distinct (ticker,d)), min(lo),sum(if(lo<=0,1,0)) from incoming").fetchone()
    print('staged daily overlapping observations, minimum price, invalid',dup,flush=True)
    db.execute(f"""create temp table src as
         select t.audit,t.part,t.ticker,t.n::int pos,t.local,d::varchar d,op,cl,lo,hi,vol,1 priority from timeline t join '{work}/days-1d.parquet' b on b.symbol=t.local and d::varchar between t.first and t.last
         union all
         select t.audit,t.part,t.ticker,t.n::int pos,t.local,d,op,cl,lo,hi,vol,2 priority from timeline t join incoming using (ticker) where d between t.first and t.last and lo>0 and hi>=greatest(op,cl) and lo<=least(op,cl);""")
    print('different values at overlaps',db.sql("select count(*),sum(dc),sum(do_) from (select d,ticker,count(distinct cl)-1 dc,count(distinct op)-1 do_ from src group by d,ticker having count(*)>1)").fetchone(),flush=True)
    db.execute(f"""create temp table market as select t.audit,t.part,t.ticker,t.n::int pos,t.local,b.d,b.op,b.cl,b.market,b.i from timeline t join '{work}/tagged.parquet' b on t.ticker=b.ticker and b.d between t.first and t.last;
        create or replace temp table clean as select * from src qualify row_number() over(partition by audit,d order by priority)=1;
        copy (select m.*,c.priority,c.op as local_open,c.cl as local_close from market m left join clean c using(audit,d)
              where c.audit is null or abs(c.cl-m.cl)>0.00005 or abs(c.op-m.op)>0.00005 order by audit,d) to '{work}/missing-daily.csv' (header);
        copy (select c.*,m.i,m.market,lag(c.cl) over w pc,lag(c.d) over w prev,lag(c.ticker) over w previous,lag(c.part) over w previous_part,lead(c.d) over w next_day
        from clean c left join market m using(audit,d) window w as(partition by c.audit order by c.d) order by c.audit,c.d) to '{work}/audit-bars.parquet' (format parquet,compression zstd);""")
    print('joined daily count',db.sql(f"select count(*),count(distinct audit),count(distinct (audit,d)),count(market) from '{work}/audit-bars.parquet'").fetchone())
    print('market gaps or differences',db.sql(f"select priority,count(*),count(distinct part),count(distinct d) from '{work}/missing-daily.csv' group by 1").fetchall())
    print('unquoted',db.sql("select count(*) from timeline anti join clean using(part)").fetchone())
if __name__=='__main__':run()
