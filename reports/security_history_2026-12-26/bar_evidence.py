"""Non-destructive native bar evidence for missing timeframes and continuity checks.

Records vendor replies' IDs and preserves all normalized rows, even invalid ones.
Any invalid inputs are counted and inspected, never fixed by inserting or clipping prices.
No writes to the project catalog.
"""
from inventory import work,root,read_csv,save
from references import MassiveREST,ProviderError,requests,threading,ExitStack,ThreadPoolExecutor,as_completed,Counter,os,json,time
from data_pipeline.providers.massive import _normalize_bar,_boundary_ms,_page_records,_next_page,_ORIGIN,_EASTERN
from data_pipeline.schemas.ohlcv import OHLCV_SCHEMA, validate_ohlcv
from datetime import datetime,UTC,date,timedelta
from pathlib import Path
from urllib.parse import quote
from hashlib import sha256
import sys,math
import pyarrow.parquet as pq,pyarrow as pa
import polars as pl
from collections import defaultdict
dest=work/'native-evidence'
dest.mkdir(exist_ok=True)
def missing():
    target=defaultdict(list)
    for r in read_csv(work/'universe.csv'):
        if r['1d_rows'] and not r['15m_rows']:
            target[r['ticker']].append((r['first'],r['last']))
    return [(s,'15m',min(a for a,b in v),max(b for a,b in v)) for s,v in sorted(target.items(),key=lambda x:(x[1][0][0]>'2024-10-25',x[0]))]
def key(task):
    s,tf,a,b=task
    assert s and '/' not in s and tf in ('15m','1d','1m') and '2021-12-31'<=a<=b<='2026-12-24'
    return dest/(quote(s,safe='')+'-'+tf+'-'+a+'-'+b+'.parquet')
def valid(r):
    return (0<r['low']<=min(r['open'],r['close']) and max(r['open'],r['close'])<=r['high'] and r['volume']>=0 and all(math.isfinite(r[k]) for k in ('open','low','high','close','volume')))
def request(task):
    s,tf,start,end=task
    path=key(task)
    if path.exists():return 'cached'
    if not hasattr(local,'session'):local.session=stack.enter_context(requests.Session())
    session=local.session
    daily=tf=='1d'
    interval={'1d':'1/day','15m':'15/minute','1m':'1/minute'}[tf]
    begin=first=date.fromisoformat(start)
    stop=date.fromisoformat(end)+timedelta(days=1)
    collected={}
    ids=[]
    while first<stop:
        following=min(first+timedelta(days=365 if daily else 30),stop)
        lo=_boundary_ms(first,daily=True)
        hi=_boundary_ms(following,daily=True)-1
        endpoint=f"/v2/aggs/ticker/{quote(s,safe='')}/range/{interval}/{lo}/{hi}"
        url=_ORIGIN+endpoint
        params={'adjusted':'false','sort':'asc','limit':50000}
        seen=set()
        while url:
            if url in seen:raise ValueError('repeated page')
            seen.add(url)
            page=c._get_page(session,url,params,auth)
            records=_page_records(page,s)
            ids.append(page.get('request_id'))
            next_url=page.get('next_url')
            if not next_url and page.get('queryCount',0)>=50000:raise ValueError('truncated')
            for quote_row in records:
                row=_normalize_bar(quote_row,s,daily=daily)
                label=row['timestamp']
                stamp=label.astimezone(_EASTERN)
                day=label.date() if daily else stamp.date()+timedelta(days=int(stamp.date()>=date(2026,12,6) and stamp.hour>=21))
                if not begin<=day<stop:continue
                if label in collected and collected[label]!=row:raise ValueError('disagreeing bars')
                collected[label]=row
            url=_next_page(next_url,endpoint) if next_url else None
            params=None
        first=following
    data=[collected[k] for k in sorted(collected)]
    bad=sum(not valid(row) for row in data)
    frame=pl.DataFrame(data,schema=OHLCV_SCHEMA)
    if not bad and data:validate_ohlcv(frame)
    metadata={'task':json.dumps(task),'request_ids':json.dumps(ids),'invalid':str(bad),'adjusted':'false','received_at':datetime.now(UTC).isoformat()}
    pq.write_table(frame.to_arrow().replace_schema_metadata(metadata),str(path)+'.new',compression='zstd')
    os.replace(str(path)+'.new',path)
    return 'inspect' if bad else 'saved' if data else 'empty'
def run(group,n=7):
    tasks=missing() if group=='missing' else [tuple(t) for t in json.load(open(work/f'{group}-tasks.json'))]
    cnt=Counter()
    start=time.monotonic()
    with ThreadPoolExecutor(max_workers=n) as pool:
        jobs={pool.submit(request,t):t for t in tasks}
        for i,j in enumerate(as_completed(jobs),1):
            try:r=j.result()
            except Exception as e:r=type(e).__name__
            cnt[r]+=1
            if r not in ('cached','saved','empty'):print('check',jobs[j],r,flush=True)
            if i in (1,5,len(tasks)) or i%50==0:print(group,i,len(tasks),dict(cnt),round(time.monotonic()-start,1),flush=True)
            if cnt['ProviderError']>15:
                for job in jobs:job.cancel()
                raise SystemExit('Too many unexpected responses')
if __name__=='__main__':
    c=MassiveREST(timeout=40,max_retries=3,request_interval_seconds=float(os.getenv('HISTORY_INTERVAL', '.065')))
    auth=c._auth_headers()
    local=threading.local()
    with ExitStack() as stack:
        for group in sys.argv[1:]:run(group)
