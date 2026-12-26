"""Resolve short-lived changes by reading active listings for each trading session.
Reuses existing dated checkpoints and never writes to the production store.
"""
from references import work,days
import references as lookup
from pathlib import Path
import gzip,json,time,os,sys,threading
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor,as_completed
from collections import Counter
import pyarrow.parquet as pq,pyarrow as pa
from data_pipeline.providers.massive import MassiveREST

folder=work/'sessions'
folder.mkdir(exist_ok=True)
original=lookup.snap
cols=['ticker','name','cik','composite_figi','share_class_figi','market','primary_exchange','type']
def convert(m,d):
    output=folder/f'{d}-{m}.parquet'
    if output.exists():return 'cached'
    path=original/f'{d}-{m}.json.gz'
    if not path.exists():
        path=folder/path.name
        if not path.exists():
            r=lookup.fetch(('list',m,d))
            if 'error' in r:return r['error']
    with gzip.open(path) as f:raw=json.load(f)
    values=raw['results']
    assert list(raw['key'])==['list',m,d]
    assert len(values)>3000 and all(r['market']==m and r.get('active') and r.get('ticker') for r in values)
    schema=pa.schema([(k,pa.string()) for k in cols],metadata={k:json.dumps(raw[k]) for k in ['key','request_ids']})
    table=pa.Table.from_pylist(values,schema=schema)
    pq.write_table(table,str(output)+'.new',compression='zstd',compression_level=3)
    os.replace(str(output)+'.new',output)
    # The normalized table holds every requested field and the provider's page IDs.
    if path.parent==folder and pq.ParquetFile(output).metadata.num_rows==len(values):path.unlink()
    return 'saved'
def run(market):
    assert market in ['stocks','otc']
    dates=days()
    assert len(dates)==1251
    counts=Counter()
    start=time.monotonic()
    with ThreadPoolExecutor(max_workers=9) as pool:
        jobs={pool.submit(convert,market,d):d for d in dates}
        for i,j in enumerate(as_completed(jobs),1):
            try:result=j.result()
            except Exception as e:result=type(e).__name__
            counts[result]+=1
            if result not in ('cached','saved'):print('failed',jobs[j],result,flush=True)
            if i in (1,10,len(dates)) or i%50==0:print(market,i,dict(counts),round(time.monotonic()-start,1),flush=True)
            if i-counts['cached']-counts['saved']>10:
                for job in jobs:job.cancel()
                raise SystemExit('Too many unexpected responses')
if __name__=='__main__':
    lookup.client=MassiveREST(timeout=35,max_retries=3,request_interval_seconds=.04)
    lookup.auth=lookup.client._auth_headers()
    lookup.local=threading.local()
    lookup.snap=folder
    with ExitStack() as stack:
        lookup.stack=stack
        for m in sys.argv[1:]:run(m)
