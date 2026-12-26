"""Compare both unadjusted ID feeds to sessions frozen before ID allocation.

This checker does not use publisher code. It reads the published Parquet files
with DuckDB and also counts actual XNYS 15-minute slots, including early closes,
to determine the expected number of nonempty derived bars per security.
"""
from inventory import build_data, read_csv, root, work
import json
from pathlib import Path
import duckdb
import exchange_calendars as xcals

def verify():
    publication = root / 'published'
    inputs = read_csv(publication / 'inputs.csv')
    keys = [r for r in inputs if r['tf']=='1d']
    mins = [r for r in inputs if r['tf']=='15m']
    audit = json.loads((root / 'audit-summary.json').read_text())
    assert len(keys) == audit['all_paths'] and len(mins) == len(keys)-len(audit['unavailable_15m'])
    db = duckdb.connect()
    db.execute("set timezone='UTC'; set threads=6;set memory_limit='6GB';set preserve_insertion_order=false")
    db.execute("create temp table ids as select security_id as symbol,audit from read_csv(?,all_varchar=true)",
               [str(publication/'histories.csv')])
    db.execute("create temp table venues as select security_id as symbol,ticker,market,start::date as first_day,end_date::date as last_day from (select *, \"end\" as end_date from read_csv(?,all_varchar=true))",
               [str(publication/'security-master.csv')])
    summary = {}
    sessions = xcals.get_calendar("XNYS", start="2021-12-24", end="2026-12-31").schedule.loc["2021-12-31":"2026-12-24"]
    db.execute("create table calendar(day date,opening timestamptz,closing timestamptz)")
    db.executemany("insert into calendar values (?,?,?)",[(d.date(),r.open.to_pydatetime(),r.close.to_pydatetime()) for d,r in sessions.iterrows()])
    assert len(sessions) == 1251
    db.execute("""create temp table clock as with dates as (select timestamp,
                     ((timestamp at time zone 'America/New_York') +
                       if(timestamp >= timestamptz '2026-12-07 02:00:00+00',interval '3 hour',interval '0 hour'))::date d
                     from range(timestamptz '2021-12-30 00:00:00+00',timestamptz '2026-12-26 00:00:00+00',interval '15 minute') g(timestamp))
                   select timestamp,d,if(timestamp>=opening and timestamp<closing,
                       date_diff('minute',opening,timestamp)//15,null) slot, date_diff('minute',opening,closing)//15 slots
                   from dates left join calendar on day=d""")
    for tf, source, table in [('1d',keys,'audit-bars'),('15m',mins,'audit-intraday')]:
        paths=[str(build_data/r['path']) for r in source]
        if tf=='1d':
            db.execute("""create or replace temp table incoming as select symbol,timestamp::date as d,
                 open op,close cl,low lo,high hi,volume vol,1 as n from read_parquet(?,hive_partitioning=false)""", [paths])
        else:
            db.execute("""create or replace temp table incoming as select symbol,d,arg_min(open,timestamp) op,
                 arg_max(close,timestamp) cl,min(low) lo,max(high) hi,sum(volume) vol,count(*) as n,count(slot) regular,
                 bit_or(1::int << (slot//4)) bits1, bit_or(1::int << (slot//16)) bits4,max(slots) slots,
                 bit_or(1::int << slot) mask
                 from read_parquet(?,hive_partitioning=false) left join clock using(timestamp) group by symbol,d""",[paths])
        print(tf,'comparing',len(paths),'files',flush=True)
        reference=work/f'{table}.parquet'
        if tf=='1d' and (publication/'refetched-bars.csv').is_file():
            reference=work/'audit-bars-revised.parquet'
            from hashlib import file_digest
            with reference.open('rb') as f:
                assert file_digest(f,'sha256').hexdigest()==json.loads((root/'quote-refresh.json').read_text())['reviewed_daily']
        n='n' if tf=='15m' else '1'
        db.execute(f"""create or replace temp table diffs as with reviewed as (select audit,ticker,d::date d,op,cl,lo,hi,vol,{n} as n
                       from read_parquet(?)), actual as (
                      select audit,ticker,d,op,cl,lo,hi,vol,n from incoming join ids using(symbol)
                                 left join venues using(symbol) where d between first_day and last_day)
                      select coalesce(a.audit,r.audit) audit,coalesce(a.d,r.d) d,a.ticker,r.ticker expected,a.n,r.n expected_rows,
                             (a.ticker,a.op,a.cl,a.lo,a.hi,a.n) is distinct from (r.ticker,r.op,r.cl,r.lo,r.hi,r.n) mismatch,
                             a.vol,r.vol expected_vol,abs(a.vol-r.vol) diff
                      from actual a full join reviewed r using(audit,d)
                      where (a.ticker,a.op,a.cl,a.lo,a.hi,a.vol,a.n) is distinct from
                            (r.ticker,r.op,r.cl,r.lo,r.hi,r.vol,r.n)""",[str(reference)])
        print("Exact difference counts, non-volume differences, max volume difference (absolute and relative)",
              db.sql('select count(*),countif(mismatch),max(diff),max(diff/nullif(expected_vol,0)) from diffs').fetchone(),
              db.sql('select * from diffs order by diff desc limit 2').fetchall(),flush=True)
        # A parallel hash aggregate can add fractional-share volumes in a
        # different order. No tolerance for OHLC, count or individual bars.
        different = db.execute("""select * from diffs where mismatch or diff is null or
                  diff>8*2.220446049250313e-16*abs(expected_vol) order by 1,2 limit 2""").fetchall()
        rounded,absdiff,reldiff=db.sql("select count(*),coalesce(max(diff),0),coalesce(max(diff/nullif(expected_vol,0)),0) from diffs").fetchone()
        total,days,issues=db.execute("select sum(n),count(*),count(distinct symbol) from incoming").fetchone()
        print(tf,total,days,issues,'discrepancies',different,flush=True)
        assert not different and total==audit['bars' if tf=='15m' else 'daily_days'] and issues==len(source)
        summary[tf]=dict(rows=total,distinct_sessions=days,securities=issues,discrepancies=0,
                         rounded_volume_totals=rounded,max_abs_rounding=absdiff,max_relative_rounding=reldiff)
    db.execute("""create temp table grids as select symbol,audit,sum(n) all_bars,sum(regular) regular,
              countif(regular>0) traded,countif(regular=slots) complete_sessions,
              sum(coalesce(bit_count(bits1),0)) as one_hour,sum(coalesce(bit_count(bits4),0)) as four_hours,
              countif(regular>0 and regular!=bit_count(mask)) duplicate_slots
              from incoming join ids using(symbol) group by symbol,audit""")
    db.execute("copy (select * from grids order by audit) to ? (format csv, header)",[str(root/'expected-grid.csv')])
    totals=db.execute("""select sum(regular),sum(all_bars-regular),sum(one_hour),sum(four_hours),
                       sum(traded),sum(complete_sessions),sum(duplicate_slots),countif(traded=0) from grids""").fetchone()
    summary['regular_hours']=dict(zip(['bars','out_of_session','1h','4h','traded','complete_sessions',
                                          'duplicate_slots','no_regular_bars'],totals))
    assert not totals[-2]
    print(summary,flush=True)
    (root/'checked-inputs.json').write_text(json.dumps(summary,indent=2)+'\n')

if __name__=='__main__':
    verify()
