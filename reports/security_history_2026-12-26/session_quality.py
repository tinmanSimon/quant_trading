"""Attribute full-calendar warnings to intervals inside and outside each security's dated history.

Read actual 15-minute timestamps only. No imputed prices. A missing interval can be an
IPO boundary, a market halt or a period without a qualifying trade.
"""
from inventory import build_data, read_csv,root,work,save
from pathlib import Path
import exchange_calendars as xcals
import duckdb,json
from collections import Counter

def run():
    sessions = xcals.get_calendar("XNYS", start="2021-12-24", end="2026-12-31").schedule.loc["2021-12-31":"2026-12-24"]
    db=duckdb.connect()
    db.execute("set timezone='UTC';set threads=6;set memory_limit='6GB';set preserve_insertion_order=false")
    db.execute("create temp table cal(day date,opening timestamptz,closing timestamptz,slots int)")
    db.executemany("insert into cal values (?,?,?,?)",[(d.date(),r.open.to_pydatetime(),r.close.to_pydatetime(),
                                 int((r.close-r.open).total_seconds()/900)) for d,r in sessions.iterrows()])
    db.execute("""create temp table clock as
                  select c.day,opening+i*interval '15 minutes' as timestamp,i::int as slot
                  from cal c, lateral range(c.slots) as t(i)""")
    paths=[str(build_data/r['path']) for r in read_csv(root/'published/inputs.csv') if r['tf']=='15m']
    db.execute("""create temp table observed as select symbol,day,bit_or(1::int<<slot) mask,count(*) n
                  from read_parquet(?,hive_partitioning=false) join clock using(timestamp)
                  group by symbol,day""",[paths])
    print("Observed regular sessions",db.execute("select count(*),sum(n),count_if(bit_count(mask)!=n) from observed").fetchone(),flush=True)
    db.execute("""create temp table lifecycle as
       select security_id as symbol,audit,ticker,market,start::date as first_day,"end"::date as last_day
       from read_csv(?,all_varchar=true) where security_id in (select distinct symbol from observed)""",
        [str(root/'published/security-master.csv')])
    db.execute("""create temp table reviewed as
         with life as (select symbol,audit,ticker,market,c.day,slots from lifecycle join cal c on c.day between first_day and last_day)
         select symbol,audit,ticker,market,day,slots,coalesce(mask,0) mask,coalesce(n,0) n
         from life full join observed using(symbol,day)""")
    assert db.sql("select count(*) from reviewed where slots is null or bit_count(mask)!=n").fetchone()[0]==0
    assert db.sql("select sum(n) from reviewed").fetchone()[0]==sum(int(v['regular']) for v in read_csv(root/'expected-grid.csv'))
    # Build every theoretical regular interval on a 26-slot or early-close session once.
    output=[]
    fields={'sessions':'count(*)','with_quotes':'count_if(n>0)','complete_sessions':'count_if(n=slots)',
            'unquoted_sessions':'count_if(n=0)','available_15m':'sum(n)','scheduled_15m':'sum(slots)',
            'unobserved_15m':'sum(slots-n)'}
    for target,step in [('one_hour',4),('four_hour',16)]:
        for case in ('bars','partial','first_slot_absent','last_slot_absent','empty'):
            expr=[]
            for i in range(0,26,step):
                size=f'(least({i+step},slots)-{i})'
                part=f'((mask >> {i}) & ((1::int << greatest(0,{size}))-1))'
                logic=dict(bars=f'{part}>0',partial=f'{part}>0 and bit_count({part})<{size}',
                           empty=f'{part}=0',first_slot_absent=f'{part}>0 and ({part} & 1)=0',
                           last_slot_absent=f'{part}>0 and (mask & (1::int << (least({i+step},slots)-1)))=0')[case]
                expr.append(f'if(slots>{i} and {logic},1,0)')
            fields[target+'_'+case]='sum('+'+'.join(expr)+')'
    metrics=','.join(f'{e} as {k}' for k,e in fields.items())
    db.execute("create temp table stats as select symbol,audit,market,"+metrics+" from reviewed group by symbol,audit,market")
    db.execute("copy (select * from stats order by audit,market) to ? (format csv,header)",[str(root/'session-quality-by-venue.csv')])
    grid={r['symbol']:r for r in read_csv(root/'expected-grid.csv')}
    coverage={r['security_id']:r for r in read_csv(root/'feed-coverage.csv')}
    totals=Counter()
    for row in db.sql('select symbol,audit,'+','.join(f'sum({k})' for k in fields)+' from stats group by symbol,audit order by audit').fetchall():
        sid,audit,*values=row
        a=dict(zip(fields,values))
        r=grid[sid]
        c=coverage[sid]
        for k,m in [('available_15m','regular'),('with_quotes','traded'),('complete_sessions','complete_sessions'),
                    ('one_hour_bars','one_hour'),('four_hour_bars','four_hours')]:
            assert a[k]==int(r[m]),(audit,k,a[k],r[m])
        for tf,name in [('1h','one_hour'),('4h','four_hour')]:
            a[name+'_outside_history']=int(c[tf+'_full_calendar_empty_intervals'])-a[name+'_empty']
            assert a[name+'_partial']==int(c[tf+'_partial_intervals']),(audit,tf)
        a['outside_history_15m']=int(c['1h_full_calendar_unobserved_15m'])-a['unobserved_15m']
        assert min(a.values())>=0
        output.append(dict(security_id=sid,audit=audit,path=c['path'],**a))
        totals.update(a)
    assert len(output)==len(grid)
    save(root/'session-quality.csv',output)
    totals['securities']=len(output)
    print(totals,flush=True)
    (root/'session-quality.json').write_text(json.dumps(totals,indent=2)+'\n')

if __name__=='__main__':run()
