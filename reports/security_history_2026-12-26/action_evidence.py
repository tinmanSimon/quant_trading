"""Reconcile against a second, date-indexed pass over the vendor's actions.
Ticker-only requests can miss events on the other side of a symbol change.
"""
from inventory import work
from collections import Counter
import gzip,json,time,requests,os
from datetime import datetime,UTC
from data_pipeline.providers.massive import MassiveREST
from data_pipeline.corporate_actions.providers.massive import _cursor
def get(session,client,endpoint,field,start,end):
    path=f'/stocks/v1/{endpoint}'
    dest=work/f'{endpoint}-{start}.json.gz'
    if dest.exists():return
    params={field+'.gte':start,field+'.lte':end,'limit':5000,'sort':field+'.asc'}
    cursors=set()
    ids=set()
    requests_ids=[]
    results=[]
    for i in range(150):
        page=client._get_page(session,'https://api.massive.com'+path,params,client._auth_headers())
        assert page.get('status')=='OK' and isinstance(page.get('results'),list)
        requests_ids.append(page.get('request_id'))
        for r in page['results']:
            assert start<=r[field]<=end and r.get('id') and r.get('ticker')
            ids.add(r['id'])
            results.append(r)
        if 'next_url' not in page:break
        cursor=_cursor(page['next_url'],path)
        assert cursor not in cursors
        cursors.add(cursor)
        params={'cursor':cursor}
    else: raise ValueError('incomplete')
    payload=dict(start=start,end=end,received=datetime.now(UTC).isoformat(),request_ids=requests_ids,results=results)
    print(endpoint,start,end,'count',len(results),'unique',len(ids),'pages',len(requests_ids),flush=True)
    with gzip.open(str(dest)+'.new','wt',compresslevel=4) as f:
        json.dump(payload,f,default=str,separators=(',',':'))
    os.replace(str(dest)+'.new',dest)
if __name__=='__main__':
    client=MassiveREST(timeout=55,max_retries=3,request_interval_seconds=.1)
    with requests.Session() as session:
        for endpoint,field in [('splits','execution_date'),('dividends','ex_dividend_date')]:
            for y in range(2022,2027):
                get(session,client,endpoint,field,'2021-12-31' if y==2022 else f'{y}-01-01',f'{y}-12-31' if y<2026 else '2026-12-25')
