"""Compare native daily prices to observed regular-session quarters, independently of resampling."""
from inventory import *
import exchange_calendars as xcals

def build():
    grid=xcals.get_calendar("XNYS",start="2021-12-24",end="2026-12-31").schedule.loc["2021-12-31":"2026-12-24"]
    db=duckdb.connect()
    db.execute("set timezone='UTC';set threads=5;set memory_limit='6GB';set preserve_insertion_order=false")
    db.execute("create temp table cal(day date,opening timestamptz,closing timestamptz,slots int)")
    db.executemany("insert into cal values (?,?,?,?)",[(d.date(),r.open.to_pydatetime(),r.close.to_pydatetime(),
                                     int((r.close-r.open).total_seconds()/900)) for d,r in grid.iterrows()])
    db.execute("""create temp table clock as
                  select c.day,opening+i*interval '15 minutes' as timestamp,i::int as slot,slots
                  from cal c, lateral range(c.slots) as t(i)""")
    def paths(tf):
        revisions=read_csv(root/f'rebuild/{tf}-verified.csv')
        paths=[build_data/f"processed/dataset=ohlcv/provider=massive/symbol={r['symbol']}/timeframe={tf}/year={r['first_utc'][:4]}/{r['dataset_id']}.parquet" for r in revisions]
        for p in paths:assert p.is_file(),p
        return [str(p) for p in paths]
    db.execute("""create temp table quarters as select symbol,day,min(slot) as s,max(slot) as e,
                  any_value(slots) slots,count(*) n,arg_min(open,slot) o,min(low) l,
                  max(high) h,arg_max(close,slot) c,sum(volume) intraday_volume
                  from read_parquet(?,hive_partitioning=false) join clock using(timestamp)
                  group by symbol,day""",[paths('15m')])
    print('Quarterly observations by session',db.sql("select count(*),sum(n),count_if(slots=n) from quarters").fetchone(),flush=True)
    db.execute("""create temp table days as select symbol,timestamp::date as day,open,high,low,close,volume
         from read_parquet(?,hive_partitioning=false)""",[paths('1d')])
    db.execute("""create temp table names as
       select security_id as symbol,audit,ticker,market,start::date as first_day,"end"::date as last_day
       from read_csv(?,all_varchar=true)""",[str(root/'published/security-master.csv')])
    target=work/'native_comparison.parquet'
    db.execute("""copy (
       select symbol,audit,ticker,market,day,s,e,n,slots,o,h,l,c,open,high,low,close,volume,intraday_volume,
           abs(o/open-1) open_gap,abs(c/close-1) close_gap,
           (case when n is null or close is null then null
            when close>h then close/h-1 when close<l then 1-close/l else 0 end) close_outside,
           (case when n is null or open is null then null
            when open>h then open/h-1 when open<l then 1-open/l else 0 end) open_outside
           from days full join quarters using (symbol,day) left join names using(symbol)
           where day between first_day and last_day
           ) to ? (format parquet,compression zstd)""",[str(target)])
    db.execute('create temp table joined as select * from read_parquet(?)',[str(target)])
    expected=json.loads((root/'audit-summary.json').read_text())
    slots=sum(int(x['regular']) for x in read_csv(root/'expected-grid.csv'))
    assert db.sql('select count(close),sum(n) from joined').fetchone()==(expected['daily_days'],slots)
    assert not db.sql('select symbol,day from joined group by symbol,day having count(*)>1 limit 1').fetchone()
    assert db.sql('select count(n) from joined').fetchone()==db.sql('select count(*) from quarters').fetchone()
    totals=[]
    for group,where in [('paired','n is not null and close is not null'),('all_slots','slots=n and close is not null'),
                        ('partial','slots>n and close is not null'),('listed','market=\'stocks\' and n is not null and close is not null'),
                        ('OTC','market=\'otc\' and n is not null and close is not null')]:
        cols=['count(*) as sessions','count(distinct symbol) as securities']
        for field in ('open_gap','close_gap','open_outside','close_outside'):
            for pct in (1,5,20):
                cols.append(f'count_if({field}>{pct/100}+1e-10) as {field}_over_{pct}pct')
        query=db.execute(f"select {','.join(cols)} from joined where {where}")
        r=dict(zip([t[0] for t in query.description],query.fetchone()))
        totals.append(dict(group=group,**r))
        print(group, r,flush=True)
    save(root/'session-price-comparison.csv',totals)
    db.execute("""copy (select audit,ticker,symbol,day,market,n,slots,s,e,open,o,close,c,l,h,low,high,open_gap,close_gap,
         open_outside,close_outside from joined where greatest(close_gap,open_gap)>.05+1e-10
         order by greatest(open_gap,close_gap) desc)
         to ? (format csv,header)""",[str(root/'session-price-differences.csv')])
    a,b,g=db.sql("""select count_if(n is null),count_if(close is null),
                       count_if(greatest(close_gap,open_gap)>.05+1e-10) from joined""").fetchone()
    assert totals[0]['sessions']+a==expected['daily_days']
    assert g==len(read_csv(root/'session-price-differences.csv'))
    coverage=dict(paired=totals[0]['sessions'],no_regular_15m=a,no_daily_with_regular_slots=b,
                  price_gap_over_five_percent=g,regular_15m_slots=slots)
    print(coverage,flush=True)
    (root/'session-price-totals.json').write_text(json.dumps(coverage,indent=2)+'\n')
if __name__=='__main__':build()

