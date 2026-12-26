"""Count and reconcile native intraday sessions independently of the rebuild.
No bars are synthesized. Preserve source evidence including invalid vendor rows.
"""
from inventory import *
import pyarrow.parquet as pq,os,hashlib
from concurrent.futures import ThreadPoolExecutor
def evidence(file):
    f=pq.ParquetFile(file);md=f.schema_arrow.metadata
    t,tf,a,b=json.loads(md[b'task'])
    return dict(ticker=t,tf=tf,first=a,last=b,file=file.name,rows=f.metadata.num_rows,invalid=int(md[b'invalid']),sha256=hashlib.sha256(file.read_bytes()).hexdigest())
def run():
  files=sorted((work/'native-evidence').glob('*.parquet'))
  with ThreadPoolExecutor(max_workers=6) as pool:
    ev=list(pool.map(evidence,files))
  save(work/'native.csv',ev)
  print(len(ev),'extra sources',Counter(e['tf'] for e in ev),'rows',sum(e['rows'] for e in ev),'invalid',sum(e['invalid'] for e in ev),flush=True)
  raw=next(r for r in read_csv(work/'before.csv') if r['symbol']=='IPXX' and r['timeframe']=='15m' and r['layer']=='raw')
  red='''(case when timestamp>=timestamptz '2026-12-07 02:00:00+00' then (timestamp at time zone 'America/New_York')+interval '3 hours' else (timestamp at time zone 'America/New_York') end)::date::varchar'''
  good="""low>0 and low<=least(open,close) and high>=greatest(open,close) and volume>=0 and isfinite(high) and isfinite(volume)"""
  with duckdb.connect() as db:
    db.execute("set threads=6;set memory_limit='8GB';set TimeZone='UTC'")
    db.execute(f"""create temp table timeline as select * from read_csv('{work}/timeline.csv',all_varchar=true,nullstr='-----');
         create temp table e as select *,{red} as d,{good} as good from '{work}/native-evidence/*-15m-*.parquet' """)
    db.execute(f"""copy (select * exclude(good) from e where not good order by symbol,timestamp) to '{root}/invalid-intraday.csv' (header);""")
    print('invalid by category',db.sql("select low<=0,high<=0,close<=0,count(*),count(distinct symbol) from e where not good group by 1,2,3").fetchall(),flush=True)
    db.execute(f"""create temp table extras as select symbol as ticker,d,count(*) n,arg_min(open,timestamp) op,arg_max(close,timestamp) cl,
                   min(low) lo,max(high) hi,sum(volume) vol from e where good group by all;
                   insert into extras select symbol,{red},count(*),arg_min(open,timestamp),arg_max(close,timestamp),min(low),max(high),sum(volume) from 'data/{raw['relative_path']}' where (timestamp at time zone 'America/New_York')::date='2026-12-24' group by 1,2;
                   create temp table all_min as
                   select t.audit,t.part,t.ticker,t.n::int pos,t.local,d::varchar d,op,cl,lo,hi,vol,b.n,1 priority from timeline t join '{work}/days-15m.parquet' b on b.symbol=t.local and d::varchar between t.first and t.last
                   union all
                   select t.audit,t.part,t.ticker,t.n::int pos,t.local,d,op,cl,lo,hi,vol,e.n,2 priority from timeline t join extras e using(ticker) where d between t.first and t.last;
                   copy (select * from all_min qualify count(*) over (partition by audit,d)>1 order by audit,d,priority) to '{work}/overlaps.csv' (header);
                   copy (select * from all_min qualify row_number() over(partition by audit,d order by priority desc)=1 order by audit,d) to '{work}/audit-intraday.parquet' (format parquet,compression zstd);""")
    print('overlap',db.sql(f"select count(*),sum(n),count(distinct audit) from '{work}/overlaps.csv'").fetchone())
    db.execute(f"""create temp table dates as select coalesce(i.audit,b.audit) as audit,coalesce(i.ticker,b.ticker) as ticker,
         coalesce(i.part,b.part) as part,coalesce(i.d,b.d) as d,b.op as day_open,b.cl as day_close,b.market,i.op as min_open,i.cl as min_close,i.n,
         b.priority as daily_source,i.priority as minute_source from '{work}/audit-intraday.parquet' i full join '{work}/audit-bars.parquet' b using (audit,d);
         copy (select * from dates where n is null or day_close is null order by audit,d) to '{work}/sparse-dates.csv' (header);
         copy (select audit,part,ticker,count(n) as intraday_days,count(day_close) as daily_days,countif(n is null) as no_minutes,countif(day_close is null) as no_daily,
              sum(n) as bars,min(d) filter (n is not null) as first_minute,max(d) filter (n is not null) as last_minute,min(d) filter (day_close is not null) as first_day,max(d) filter (day_close is not null) as last_day
              from dates group by all order by audit,first_day) to '{work}/day-counts.csv' (header)""")
    print('coverage',db.sql("select sum(n),count(n),count(day_close),countif(n is null),countif(day_close is null),count(distinct audit) filter(n is not null) from dates").fetchone())
    print('no 15-minute bars',db.sql("select audit,count(*) from dates group by 1 having count(n)=0 order by 1 limit 12").fetchall())
    print('no minutes days by market and decade',db.sql("select market,left(d,4),count(*),count(distinct ticker) from dates where n is null group by all order by 1,2").fetchall())
if __name__=='__main__':run()
