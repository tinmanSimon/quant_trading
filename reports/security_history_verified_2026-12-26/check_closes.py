"""Assess frequency of the closing-price discrepancies and the effect of 16:00 trading."""
from inventory import *
import exchange_calendars as xcals

def study():
    calendar=xcals.get_calendar("XNYS", start="2021-12-24",end="2026-12-31").schedule.loc["2021-12-31":"2026-12-24"]
    db=duckdb.connect()
    db.execute("set timezone='UTC';set threads=4;set memory_limit='4GB'")
    db.execute('create temp table closing(day date, ts timestamptz)')
    db.executemany("insert into closing values (?,?)",[(d.date(),r.close.to_pydatetime()) for d,r in calendar.iterrows()])
    rows=read_csv(root/'rebuild/15m-verified.csv')
    files=[str(build_data/f"processed/dataset=ohlcv/provider=massive/symbol={r['symbol']}/timeframe=15m/year={r['first_utc'][:4]}/{r['dataset_id']}.parquet") for r in rows]
    db.execute("""create temp table following as select symbol, day,open o2,low l2,high h2,close c2
         from read_parquet(?,hive_partitioning=false) join closing on timestamp=ts""",[files])
    db.execute("""create temp table cmp as select d.*,f.o2,f.l2,f.h2,f.c2 from read_parquet(?) d
         left join following f using(symbol,day) where close_gap is not null""",[str(work/'native_comparison.parquet')])
    summary=[]
    for group in ('all','stocks','otc'):
        for pct in (0,1,5,20):
            scope='true' if group=='all' else f"market='{group}'"
            res=db.execute(f"""select count(*) cases,count(distinct symbol) securities,
               count_if(slots>n) incomplete_session, count_if(slots-1>e) no_final_slot,
               count(o2) post_close_bar,
               count_if(abs(o2/close-1)<1e-10) matches_post_close_open,
               count_if(close between l2 and h2) within_post_close_range,
               count_if(close_outside>1e-10) outside_regular_range,
               count_if(close<.001) sub_millidollar_adjusted_close
               from cmp where {scope} and close_gap>{pct/100}+1e-10""")
            summary.append(dict(group=group,over_pct=pct,**dict(zip([c[0] for c in res.description],res.fetchone()))))
    save(root/'closing-comparison.csv',summary)
    print(*[r for r in summary if r['over_pct']==5],sep='\n')
    expected=int(read_csv(root/'session-price-comparison.csv')[0]['sessions'])
    assert db.sql('select count(*) from cmp').fetchone()==(expected,)
if __name__=='__main__':study()
