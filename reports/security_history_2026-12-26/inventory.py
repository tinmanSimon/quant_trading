"""Freeze the read-only local catalog and daily date/price boundaries for the identity review."""
import csv, json, os
from pathlib import Path
import duckdb
from collections import defaultdict, Counter
from datetime import date
root=Path(__file__).parent
before=root.parent/'massive_combined_2026-12-25'
work=Path('.local/security-history-2026-12-26')
if os.getenv('SECURITY_HISTORY_FINAL')=='1':
    root=root.parent/'security_history_final_2026-12-26'
    work=work.parent/'security-history-final-2026-12-26'
elif os.getenv('SECURITY_HISTORY_FINAL')=='2':
    root=root.parent/'security_history_verified_2026-12-26'
    work=work.parent/'security-history-verified-2026-12-26'
build_data=Path(os.environ.get('HISTORY_BUILD_DATA','data'))
def read_csv(path):
    with path.open(newline='') as f: return list(csv.DictReader(f))
def symbols(path): return {s.strip() for s in path.read_text().split(',') if s.strip()}
def save(path,rows):
    with path.open('w') as f:
        writer=csv.DictWriter(f,fieldnames=rows[0]);writer.writeheader();writer.writerows(rows)

def main():
    downloaded=symbols(before/'downloads/massive-downloaded.txt')
    assert len(downloaded)==2940
    symmap={r['local_symbol']:r for r in read_csv(before/'listing-status.csv')}
    wanted={tf:symbols(before/f'aliases/{tf}-published.txt') for tf in ('1d','15m')}
    # Include the single held-back provisional symbol for audit.
    extras={s for s,r in symmap.items() if r['include']=='0'}
    target=set.union(*wanted.values(),extras)
    if not (work/'before.csv').exists():
        with duckdb.connect('data/metadata/catalog.duckdb',read_only=True) as db:
            db.execute("""COPY (SELECT dataset_id,active,layer,provider,symbol,timeframe,pipeline_id,relative_path,
            json_extract_string(metadata_json,'$.checksum_sha256') AS sha256,first_timestamp,last_timestamp,
            json_extract_string(metadata_json,'$.row_count') AS rows,sha256(metadata_json) metadata_hash
            FROM datasets ORDER BY dataset_id) TO ? (HEADER,FORMAT CSV)""",[str(work/'before.csv')])
    files=read_csv(work/'before.csv')
    raw={(r['symbol'],r['timeframe']):r for r in files if r['provider']=='massive' and r['layer']=='raw' and r['active']=='true'}
    print('Base',Counter(r['layer'] for r in files),len(raw),len(target),extras)
    for tf,syms in wanted.items():
        assert all((s,tf) in raw for s in syms)
    with duckdb.connect(':memory:') as db:
        db.execute("set threads=6;set timezone='UTC';")
        for tf in wanted:
            files=['data/'+raw[s,tf]['relative_path'] for s in sorted(target) if (s,tf) in raw]
            clause="timestamp::date" if tf=='1d' else """(case when timestamp>=timestamptz '2026-12-07 02:00:00+00' then (timestamp at time zone 'America/New_York') + interval '3 hours' else (timestamp at time zone 'America/New_York') end)::date"""
            if not (work/f'days-{tf}.parquet').exists(): db.execute(f"""copy (select symbol,{clause} d,arg_min(open,timestamp) op,arg_max(close,timestamp) cl, min(low) lo,max(high) hi,sum(volume) vol,count(*) n from read_parquet(?,hive_partitioning=false) group by all order by symbol,d) to '{work}/days-{tf}.parquet' (format parquet,compression zstd)""",[files])
            print(tf,len(files),flush=True)
        gaps=defaultdict(list)
        for s,a,b,op,cl in db.execute("""with dates as (select symbol,d,op,cl from read_parquet(?) union all select symbol,d,op,cl from read_parquet(?)),bars as (select symbol,d,first(op) op,first(cl) cl from dates group by all),z as (select symbol,d,lag(d) over w a,op,lag(cl) over w pc from bars window w as(partition by symbol order by d))select symbol,a,d,op,pc from z where d-a>=14 order by symbol,d""",[str(work/'days-1d.parquet'),str(work/'days-15m.parquet')]).fetchall():
            gaps[s].append([str(a),str(b),op,cl])
        windows={}
        for tf in wanted:
            for s,a,b,op,cl,n in db.execute("""select symbol,min(d),max(d),arg_min(op,d),arg_max(cl,d),sum(n) from read_parquet(?) group by symbol""",[str(work/f'days-{tf}.parquet')]).fetchall():
                windows[s,tf]=(str(a),str(b),op,cl,n)
    rows=[]
    for s in sorted(target):
        meta=symmap.get(s,{})
        ticker=meta.get('ticker',s)
        both=[windows[s,tf] for tf in wanted if (s,tf) in windows]
        if not both and s in extras: both=[(meta["first_bar"],meta["last_bar"],"","",0)]
        rows.append(dict(local=s,ticker=ticker,downloaded=int(ticker in downloaded),first=min(b[0] for b in both),last=max(b[1] for b in both),first_open=min(both,key=lambda b:b[0])[2],last_close=max(both,key=lambda b:b[1])[3],delist=meta.get('delisting_dates',''),otc=meta.get('otc_start',''),gaps=json.dumps(gaps.get(s,[])),**{f'{tf}_{k}':v for tf in wanted for k,v in zip(('first','last','op','cl','rows'),windows.get((s,tf),['']*5))}))
    save(work/'universe.csv',rows)
    print('downloaded',len(downloaded),Counter(r['downloaded'] for r in rows),downloaded-{r['ticker'] for r in rows},len(gaps),sum(map(len,gaps.values())))
if __name__=='__main__': main()
