"""Requests for unmatched ends of the daily/intraday price histories. Never assign
a security solely because the same symbol traded after its prior local coverage.
"""
from inventory import *
from datetime import timedelta
import sys
def requests():
    tasks=set()
    rows=read_csv(work/'universe.csv')
    last={r['ticker']:r for r in sorted(rows,key=lambda a:a['last'])}
    with duckdb.connect() as db:
        endq=dict(db.sql(f"select ticker, max(substr(filename,-18,10)) from read_parquet('{work}/grouped/2026-*.parquet',filename=true) group by 1").fetchall())
    for r in last.values():
        ticker=r['ticker']
        if r['local']=='IPXX_2026':continue
        end=endq.get(ticker,'')
        for tf in ['1d','15m']:
            bound=r[tf+'_last'] or r['last']
            if bound<'2026-10-15' or bound>=end: continue
            start=(date.fromisoformat(bound)+timedelta(days=1)).isoformat()
            tasks.add((ticker,tf,start,'2026-12-24'))
    for r in rows:
        if r['15m_first']=='2021-12-31' and r['1d_first']>'2021-12-31':
            for tf in ['1d','15m']:tasks.add((r['ticker'],tf,'2021-12-31','2021-12-31'))
    return sorted(tasks)
if __name__=='__main__':
    tasks=requests()
    print(Counter((a[1],a[2][:7]) for a in tasks))
    (work/'align-tasks.json').write_text(json.dumps(tasks))
