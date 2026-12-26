"""Secondary price/volume cross-check and discovery of bars on possible successor symbols."""
from references import work,days,MassiveREST,ProviderError,requests,threading,ExitStack,ThreadPoolExecutor,as_completed,Counter,os,json,time
from pathlib import Path
import pyarrow as pa,pyarrow.parquet as pq
dest=work/'grouped'
dest.mkdir(exist_ok=True)
def get(d):
    path=dest/f'{d}.parquet'
    if path.exists():return 'cached'
    if not hasattr(local,'session'):local.session=stack.enter_context(requests.Session())
    r=c._get_page(local.session,'https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/'+d,
        dict(adjusted='false',include_otc='true'),auth)
    values=r.get('results',[])
    if r.get('status')!='OK' or r.get('adjusted') is not False or r.get('next_url') or len(values)<7000 or r.get('resultsCount')!=len(values):
        return 'unexpected response'
    if len(set(x['T'] for x in values))!=len(values):print('duplicate symbols',d,[(s,n) for s,n in Counter(x['T'] for x in values).items() if n>1],flush=True)
    table=pa.table({'ticker':pa.array([x['T'] for x in values]),'ms':pa.array([x.get('t') for x in values],pa.int64()),
                    'otc':pa.array([bool(x.get('otc')) for x in values]),
             **{k:pa.array([float(x[m]) if x.get(m)!=None else None for x in values],pa.float64()) for k,m in zip(['op','hi','lo','cl','vol'],['o','h','l','c','v'])}})
    table=table.replace_schema_metadata({'request_id':r.get('request_id',''),'day':d,'adjusted':'false','include_otc':'true'})
    pq.write_table(table,str(path)+'.new',compression='zstd')
    os.replace(str(path)+'.new',path)
    return 'saved'
if __name__=='__main__':
    c=MassiveREST(timeout=45,max_retries=3,request_interval_seconds=.1)
    auth=c._auth_headers()
    local=threading.local()
    cnt=Counter()
    ds=days()
    start=time.monotonic()
    with ExitStack() as stack,ThreadPoolExecutor(max_workers=5) as pool:
        jobs={pool.submit(get,d):d for d in reversed(ds)}
        for i,j in enumerate(as_completed(jobs),1):
            try:r=j.result()
            except Exception as e:r=type(e).__name__
            cnt[r]+=1
            if r not in ('cached','saved'):print('failed',jobs[j],r,flush=True)
            if i in (1,len(ds)) or i%100==0:print(i,dict(cnt),round(time.monotonic()-start,1),flush=True)
            if i-cnt['cached']-cnt['saved']>10:
                for job in jobs:job.cancel()
                raise SystemExit('Too many unexpected responses')
