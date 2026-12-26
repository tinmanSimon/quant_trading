"""An overlapping partial session may only be replaced if the full tape contains
every original timestamp and exactly the same OHLCV values.
"""
from inventory import *
def verify():
    by_local={r['symbol']:'data/'+r['relative_path'] for r in read_csv(work/'before.csv')
              if r['layer']=='raw' and r['timeframe']=='15m' and r['provider']=='massive' and r['active']=='true'}
    rows=[r for r in read_csv(work/'overlaps.csv') if r['priority']=='1']
    assert all(r['d']=='2021-12-31' for r in rows)
    primary=sorted({by_local[r['local']] for r in rows})
    files=read_csv(work/'native.csv')
    targets={r['ticker'] for r in rows}
    extra=[str(work/'native-evidence'/r['file']) for r in files if r['ticker'] in targets and r['tf']=='15m' and r['first']<='2021-12-31'<=r['last']]
    with duckdb.connect() as db:
        db.execute("set threads=6;set timezone='UTC';")
        cols='timestamp,open,high,low,close,volume'
        for name,paths in [('partial',primary),('full_tape',extra)]:
            db.execute(f"""create temp table {name} as select symbol,{cols} from read_parquet(?,hive_partitioning=false)
               where timestamp>=timestamptz '2021-12-31 05:00:00+00' and timestamp<timestamptz '2022-01-01 05:00:00+00'""",[paths])
        p,f=db.sql("select (select count(*) from partial),(select count(*) from full_tape)").fetchone()
        assert p==sum(int(r['n']) for r in rows)
        db.execute(f"""create temp table mismatch as select t.ticker as symbol,{cols} from partial p join
          (select distinct local,ticker from '{work}/overlaps.csv') t on t.local=p.symbol
          except all select * from full_tape""")
        m=db.table('mismatch').count('*').fetchone()[0]
        print(len(rows),p,f,f-p,m)
        if m:
            print(db.table('mismatch').limit(3).fetchall())
        assert not m
        (root/'overlap-audit.json').write_text(json.dumps(dict(sessions=len(rows),original_bars=p,all_bars=f,new_bars=f-p,missing_or_different=m),indent=2)+'\n')
if __name__=='__main__':verify()
