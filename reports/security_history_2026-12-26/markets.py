"""Audit per-date venue changes including temporary OTC trading and resumptions.
A replaced ticker on the same exchange is not an issuer-wide delisting.
"""
from inventory import *
def check():
    with duckdb.connect() as db:
        db.execute("set threads=6;set memory_limit='8GB'")
        db.execute(f"""create temp table t as select * from read_csv('{work}/timeline.csv',all_varchar=true,nullstr='-----');
         create temp table markets as with refs as (
           select ticker,d::varchar d,market from '{work}/otc-ref.parquet'
           union all select ticker,d::varchar,market from '{work}/stocks-ref.parquet'
          ), tickers as (
             select t.audit,t.n::int pos,t.ticker,r.d,if(count(distinct r.market)=1,min(r.market),null) ref_market
             from t join refs r on r.ticker=t.ticker and r.d between t.first and t.last group by all
          ), actual as (
             select audit,pos,ticker,d,b.market,1 daily from '{work}/audit-bars.parquet' b
             union all select i.audit,i.pos,i.ticker,i.d,null,0 from '{work}/audit-intraday.parquet' i
               anti join '{work}/audit-bars.parquet' b using (audit,d)
          )
         select audit,pos,ticker,d,coalesce(market,ref_market) as venue,market,ref_market,daily from actual full join tickers using(audit,pos,ticker,d);
         """)
        print('observed',db.sql("select venue,count(*),count(daily),countif(market!=ref_market) from markets group by 1").fetchall(),flush=True)
        print('no info',db.sql("select audit,ticker,d from markets where venue is null and daily=0 limit 8").fetchall())
        db.execute(f"""copy (
        with seen as (select *,coalesce(venue,
             case when last_value(venue ignore nulls) over w=first_value(venue ignore nulls) over z
               then last_value(venue ignore nulls) over w end,'unknown') v from markets
             window w as(partition by audit,pos order by d rows between unbounded preceding and current row),
                    z as(partition by audit,pos order by d rows between current row and unbounded following)),
        changes as (select *,lag(v) over(partition by audit,pos order by d) previous from seen),
        numbered as (select *,count(*) filter(v is distinct from previous) over(partition by audit,pos order by d) group_id from changes)
        select audit,pos,ticker,v as venue,min(d) as start_date,max(d) as end_date,min(d) filter(daily is not null) as first_bar,
             max(d) filter(daily is not null) as last_bar,count(*) filter(daily=1) as daily_bars,count(*) filter(daily=0) as minutes_only,
             count(*) filter(venue is null) as unconfirmed,count(*) filter(market!=ref_market) as conflict
        from numbered group by audit,pos,ticker,v,group_id order by audit,pos,start_date) to '{work}/venue-periods.csv' (header)""")
        print('windows',db.sql(f"select venue,count(*),count(distinct audit),sum(daily_bars),sum(minutes_only),sum(unconfirmed) from '{work}/venue-periods.csv' group by 1").fetchall())
if __name__=='__main__':check()
