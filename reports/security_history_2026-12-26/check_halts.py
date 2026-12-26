"""Identify premarket vendor prints near confirmed suspension timestamps.

Query only the indicated intervals. Keep the unadjusted minute aggregates
for verification even if tick-level data is unavailable for this account.
"""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from collections import Counter
import requests,json
from data_pipeline.providers.massive import _ORIGIN,MassiveREST
from data_pipeline.exceptions import ProviderError
from inventory import work

def fetch():
    client=MassiveREST(timeout=25,request_interval_seconds=.24,max_retries=1)
    auth=client._auth_headers()
    ny=ZoneInfo('America/New_York')
    with requests.Session() as session:
        for symbol,start in [('JMG','2026-01-15T04:00'),('HES','2025-07-18T07:59')]:
            t=datetime.fromisoformat(start).replace(tzinfo=ny);end=t.replace(hour=9,minute=30)
            a,b=int(t.timestamp())*1000,int(end.timestamp())*1000
            for label,path,params in [('minutes',f'/v2/aggs/ticker/{symbol}/range/1/minute/{a}/{b-1}',
                dict(adjusted='false',sort='asc',limit=50000)),('trades',f'/v3/trades/{symbol}',
                {'timestamp.gte':a*1000000,'timestamp.lt':b*1000000,'sort':'timestamp','order':'asc','limit':50000})]:
                dest=work/f'halt-{symbol}-{label}.json'
                if not dest.exists():
                    try:
                        data=client._get_page(session,_ORIGIN+path,params,auth)
                    except ProviderError as exc:
                        print(symbol,label,type(exc).__name__,flush=True)
                        continue
                    assert data.get('ticker',symbol)==symbol
                    if data.get('next_url'):raise ValueError('Narrow the time range')
                    dest.write_text(json.dumps({k:data[k] for k in ('ticker','adjusted','results','request_id','resultsCount') if k in data},default=str)+'\n')
                data=json.loads(dest.read_text());rows=data.get('results',[])
                print(symbol,label,len(rows),flush=True)
                if label=='minutes':
                    for r in rows[:4]:print(datetime.fromtimestamp(r['t']/1000,ny),r['o'],r['c'],r['v'])
                else:
                    print('Conditions',Counter((r.get('exchange'),tuple(r.get('conditions',[]))) for r in rows).most_common(10))
                    for r in rows[:3]:print({k:str(datetime.fromtimestamp(v/1e9,ny)) if 'timestamp' in k else v for k,v in r.items() if k not in ('id','sequence_number')})
if __name__=='__main__':fetch()
