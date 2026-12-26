"""Supplementary read-only cross-check against FINRA OTC Daily List notices."""
from inventory import work,root,json,Counter,save
from hashlib import sha256
import requests,gzip,time,sys
import requests.exceptions

source="https://api.finra.org/data/group/otcMarket/name/otcDailyList"
folder=work/'finra'
folder.mkdir(exist_ok=True)
days=sorted(i['partitions'][0] for i in json.loads((work/'finra-partitions.json').read_text())['availablePartitions'] if '2021-10-01'<=i['partitions'][0]<='2026-12-24')
assert len(days)==len(set(days)) and days[-1]=='2026-12-24'
conn=requests.Session()
conn.headers.update({'Accept':'application/json'})
def read_block(block, online):
    start=block[0]
    end=block[-1]
    path=folder/f'{start}--{end}.json.gz'
    if path.exists():
        data=json.loads(gzip.decompress(path.read_bytes()))
    elif online:
        if len(block)>1 and (folder/f'{block[0]}--{block[len(block)//2-1]}.json.gz').exists():
            return read_block(block[:len(block)//2],online)+read_block(block[len(block)//2:],online)
        # Filter only on public calendar dates. No request contains portfolio or vendor data.
        q=dict(dateRangeFilters=[dict(fieldName='calendarDay',startDate=start,endDate=end)],limit=5000)
        for t in range(3):
            time.sleep(1.45+5*t)
            try:
                reply=conn.post(source,json=q,timeout=(7,45))
                if reply.status_code in {403,429}:raise RuntimeError('No access or rate limit. Check service availability before continuing.')
                reply.raise_for_status()
                if reply.status_code==204:raise ValueError((start,end,'Empty interval'))
                records=reply.json()
                total=int(reply.headers['record-total'])
                if len(records)!=total:
                    if total<len(records) or len(block)<2:raise ValueError((start,end,total,len(records)))
                    return read_block(block[:len(block)//2],online)+read_block(block[len(block)//2:],online)
                data=dict(records=records,total=total,url=source,start=start,end=end)
                break
            except requests.exceptions.RequestException:
                if t==2:raise
    else:raise FileNotFoundError(path)
    assert data['url']==source and data['start']==start and data['end']==end
    assert len(data['records'])==data['total']
    assert {r['calendarDay'] for r in data['records']}==set(block),(start,end)
    if not path.exists():
        payload=gzip.compress(json.dumps(data,sort_keys=True,separators=(',',':')).encode(),mtime=0)
        with path.open('xb') as f:f.write(payload)
    return [dict(first=start,last=end,dates=len(block),records=data['total'],sha256=sha256(path.read_bytes()).hexdigest())]
def batches(online=False):
    chunks=[]
    for i in range(0,len(days),16):
        chunks.extend(read_block(days[i:i+16],online))
        if i%80==0:print(chunks[-1]['last'],len(chunks),sum(x['records'] for x in chunks),flush=True)
    save(work/'finra-blocks.csv',chunks)
    print(sum(x['dates'] for x in chunks),len(days),sum(x['records'] for x in chunks))
    return chunks
if __name__=='__main__': batches('--public' in sys.argv)

