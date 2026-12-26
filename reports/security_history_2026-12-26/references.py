"""Resumable read-only Massive reference downloads for the security audit. Never log headers, bodies on error or API URLs."""
from inventory import work,root,before,read_csv,symbols,save
from pathlib import Path
import threading, time, sys, json,requests,os,gzip
from concurrent.futures import ThreadPoolExecutor,as_completed
from contextlib import ExitStack
from collections import Counter
import duckdb
from urllib.parse import quote, urlsplit, parse_qs
from datetime import date
from data_pipeline.providers.massive import MassiveREST
from data_pipeline.exceptions import ProviderError
REF='https://api.massive.com/v3/reference/tickers'
EVENT='https://api.massive.com/vX/reference/tickers/'
FIELDS='ticker name cik share_class_figi composite_figi type market primary_exchange locale active currency_name delisted_utc'.split()
old=Path('.local/massive-combined-2026-12-25/reference.jsonl')
snap=work/'monthly'
snap.mkdir(exist_ok=True)
def cached(path):
    if path.exists():
        with path.open() as f:
            for l in f:
                r=json.loads(l)
                if 'error' not in r: yield r
def days():
    import exchange_calendars as xcals
    return [str(d.date()) for d in xcals.get_calendar("XNYS").sessions_in_range("2021-12-31","2026-12-24")]
def requests_for(mode):
    rows=read_csv(work/'universe.csv')
    if mode=='monthly':
        ds=days()
        end={d[:7]:d for d in ds}
        common=[d for d,n in Counter(r[k] for r in rows for k in ('first','last')).items() if n>45]
        for d in sorted(set(common+list(end.values()))):
            for m in ['stocks','otc']:
                if not (snap/f'{d}-{m}.json.gz').exists():yield ('list',m,d)
    elif mode=='events':
        first=symbols(before/'downloads/massive-downloaded.txt')
        for s in sorted(first)+sorted({r['ticker'] for r in rows}-first):
            yield ('events',s,'')
    elif mode=='boundaries':
        have={(r['ticker'],r['date']) for r in cached(old)}
        for r in sorted(rows,key=lambda x:x['downloaded'],reverse=True):
            for d in [r['first'],r['last']]+[d for a,b,*_ in json.loads(r['gaps']) if (date.fromisoformat(b)-date.fromisoformat(a)).days>=35 for d in (a,b)]:
                if (r['ticker'],d) in have:continue
                if all((snap/f'{d}-{m}.json.gz').exists() for m in ['stocks','otc']):continue
                yield ('ticker',r['ticker'],d)
    else:
        for req in json.load(open(work/(mode+'-tasks.json'))): yield tuple(req)
def fetch(task):
    typ,s,d=task
    record={'key':task}
    if not hasattr(local,'session'):local.session=stack.enter_context(requests.Session())
    try:
        if typ=='events':
            page=client._get_page(local.session,EVENT+quote(s,safe='')+'/events',{'types':'ticker_change'},auth)
            if page.get('status')!='OK' or page.get('next_url') or not isinstance(page.get('results'),dict):raise ProviderError('unexpected events response')
            return {**record,'request_id':page.get('request_id'),'results':{k:v for k,v in page['results'].items() if k in FIELDS or k=='events'}}
        assert typ in ('list','ticker','cik','search','composite_figi','share_class_figi')
        params={'date':d,'active':'true','limit':1000,'market' if typ=='list' else typ:s}
        results=[];ids=[]
        for _ in range(60):
            page=client._get_page(local.session,REF,params,auth)
            if page.get('status')!='OK' or not isinstance(page.get('results'),list): raise ProviderError('unexpected reference response')
            for r in page['results']:
                if (typ=='ticker' and r['ticker']!=s) or (typ=='list' and r['market']!=s): raise ProviderError('unexpected ticker or market')
                results.append({k:r[k] for k in FIELDS if k in r})
            ids.append(page.get('request_id'))
            if not page.get('next_url'):break
            parsed=urlsplit(page['next_url'])
            cursor=parse_qs(parsed.query).get('cursor',[])
            if parsed.hostname not in ['api.massive.com','api.polygon.io'] or len(cursor)!=1: raise ProviderError('unrecognized pagination')
            params={'cursor':cursor[0]}
        else: raise ProviderError('pagination limit reached')
        record.update(request_ids=ids,results=results)
        if typ=='list':
            if len(results)<3000: raise ProviderError('incomplete market')
            path=snap/f'{d}-{s}.json.gz'
            with gzip.open(str(path)+'.new','wt',compresslevel=3) as f:json.dump(record,f,separators=(',',':'))
            os.replace(str(path)+'.new',path)
            record={'key':task,'count':len(results)}
        return record
    except ProviderError as err:
        record['error']=str(err)
        if '404' in str(err): return {'key':task,'missing':True}
        return record
def run(mode):
    dest=work/(mode+'.jsonl')
    have={tuple(r['key']) for r in cached(dest)}
    tasks=[t for t in dict.fromkeys(requests_for(mode)) if t not in have]
    print(mode,'cached',len(have),'pending',len(tasks),flush=True)
    stats=Counter()
    start=time.monotonic()
    with dest.open('a') as f,ThreadPoolExecutor(max_workers={'monthly':8,'figis':5}.get(mode,12)) as pool:
        jobs=[pool.submit(fetch,t) for t in tasks]
        for i,j in enumerate(as_completed(jobs),1):
            r=j.result()
            print(json.dumps(r,separators=(',',':')),file=f,flush=True)
            stats[r.get('error','404' if 'missing' in r else 'ok' if r.get('count') or r.get('results') else 'empty')]+=1
            if i in (1,20) or i%(10 if mode=='monthly' else 500)==0 or i==len(tasks):
                print(i,dict(stats),round(time.monotonic()-start,1),flush=True)
            if (i==10 and stats['ok']==0 and stats['empty']==0 and stats['404']==0) or (stats['Massive HTTP 403: subscription or access restriction.']>10):
                for job in jobs:job.cancel()
                raise SystemExit('Unable to access the requested endpoint')
if __name__=='__main__':
    client=MassiveREST(timeout=30,max_retries=3,request_interval_seconds=.023)
    auth=client._auth_headers()
    local=threading.local()
    with ExitStack() as stack:
        for mode in sys.argv[1:]:run(mode)
