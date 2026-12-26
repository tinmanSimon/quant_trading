"""Collect exchange notices for the reviewed issuer/date windows only.

Use public quarterly EDGAR indexes. Preserve only listing/removal filings
for in-scope SEC identifiers. A Form 25 date records the filing, not the
date of suspension. The same issuer may also have unrelated debt or units.
"""
from inventory import read_csv, save, root, work, before
from pathlib import Path
from datetime import date,timedelta
from collections import defaultdict, Counter
import json, csv, io, re, hashlib, zipfile, time, sys
import requests
from threading import Lock, Event, local
from concurrent.futures import ThreadPoolExecutor

SEC='https://www.sec.gov/Archives/'
dest=work/'sec25'
class SECClient:
    def __init__(self):
        dest.mkdir(exist_ok=True)
        self.rate=Lock()
        self.blocked=Event()
        self.worker=local()
        self.last=0

    def fetch(self,name,path):
        target=dest/name
        if target.exists():return target.read_bytes()
        if not re.fullmatch(r'edgar/(?:full-index/20[0-9]{2}/QTR[1-4]/master\.zip|data/\d+/\d{10}-\d{2}-\d{6}\.txt)',path):raise ValueError(path)
        for i in range(3):
            with self.rate:
                time.sleep(max(0,self.last+0.34-time.monotonic()))
                if self.blocked.is_set():raise ValueError("SEC download paused")
                self.last=time.monotonic()
            try:
                if not hasattr(self.worker,'client'):
                    self.worker.client=requests.Session()
                    self.worker.client.headers.update({'User-Agent':'Quant Trading listing history review (individual; public exchange notices)',
                                                       'Accept-Encoding':'gzip, deflate'})
                r=self.worker.client.get(SEC+path,timeout=32)
                if r.status_code==200:
                    data=r.content
                    if not (data.startswith(b'PK') or b'<SEC-DOCUMENT>' in data[:100]):
                        raise ValueError(f'Unexpected filing format {name}.')
                    target.write_bytes(data)
                    return data
                if r.status_code==404:return None
                if r.status_code in (403,429):
                    self.blocked.set()
                    raise ValueError(f'SEC returned {r.status_code}. Pausing requests.')
                print('Request',name,r.status_code,flush=True)
            except requests.RequestException as e:
                print(name,type(e).__name__,flush=True)
            time.sleep(2**i)
        return None

def indexes(client):
    for year in range(2022,2027):
        for q in range(1,5):
            name=f'index-{year}q{q}.zip'
            old=work/name
            b=old.read_bytes() if old.is_file() else client.fetch(name,f'edgar/full-index/{year}/QTR{q}/master.zip')
            if not b:
                print('Missing',name,flush=True)
                continue
            with zipfile.ZipFile(io.BytesIO(b)) as archive:
                data=archive.read('master.idx')
            lines=[]
            for line in data.splitlines():
                if b'|25' not in line:continue
                fields=line.decode('latin1').split('|')
                if len(fields)!=5 or fields[2] not in ('25-NSE','25','25/A','25-NSE/A'):continue
                cik,issuer,kind,day,path=fields
                if day>'2026-12-24':continue
                lines.append(dict(cik=cik.zfill(10),company=issuer,form=kind,filed=day,path=path))
            print(name,len(lines),flush=True)
            yield from lines

def targets():
    paths=defaultdict(list)
    for r in read_csv(root/'timeline.csv'):
        paths[r['audit']].append(r)
    earlier={r['local_symbol']:r for r in read_csv(before/'listing-status.csv') if r['include']=='1'}
    corrections=root/'id-corrections.csv'
    verified={r['predecessor'] for r in read_csv(corrections)} if corrections.exists() else set()
    previous={}
    for m in read_csv(root/'markets.csv'):
        key=m['audit']
        leg=paths[key][int(m['pos'])-1]
        assert leg['ticker']==m['ticker']
        if m['move']=='listed_to_otc':
            p=previous[key]
            yield p,m,paths[key][int(p['pos'])-1],earlier
        elif m['venue']=='stocks' and (p:=previous.get(key)) and p['venue']=='stocks' and p['ticker']==m['ticker']:
            # A fixed exchange can preserve an economic holding when the
            # registration of the predecessor and the successor changes.
            former=paths[key][int(p['pos'])-1]
            if former['part'] in verified:
                yield p,None,former,earlier
        previous[key]=m
    for key,p in previous.items():
        leg=paths[key][int(p['pos'])-1]
        if p['venue']=='stocks' and (p['end_date']<'2026-12-24' or earlier.get(leg['local'],{}).get('delisted_on')):
            yield p,None,leg,earlier

def reports():
    selected=defaultdict(list)
    for p,m,t,earlier in targets():
        ciks=set(t['cik'].split('|'))
        if t['local'] in earlier:ciks.update(earlier[t['local']]['cik'].split('|'))
        near=date.fromisoformat(m['start_date'] if m else p['end_date'])
        for cik in ciks:
            if not cik.strip().isdigit():continue
            selected[cik.zfill(10)].append((near,p['audit']))
            if m and m['start_date']!=p['last_bar']:
                selected[cik.zfill(10)].append((date.fromisoformat(p['last_bar']),p['audit']))
    return selected

def candidates(all_forms):
    selected=reports()
    for r in all_forms:
        filed=date.fromisoformat(r['filed'])
        audits={a for day,a in selected.get(r['cik'],[]) if -65<=(filed-day).days<=540}
        if audits:yield dict(r,audits='|'.join(sorted(audits)))

def main():
    client=SECClient()
    if sys.argv[1]=='index':
        all_forms=list(indexes(client))
        save(dest/'all-forms.csv',all_forms)
        selected=list(candidates(all_forms))
        save(dest/'selected.csv',selected)
        print('Candidate notifications',len(selected),Counter(r['form'] for r in selected),flush=True)
    elif sys.argv[1]=='notices':
        wanted=read_csv(dest/'selected.csv')
        missing=[]
        def fetch(r):
            name=Path(r['path']).name
            return name if client.fetch(name,r['path']) is None else ''
        with ThreadPoolExecutor(max_workers=3) as pool:
            for i,name in enumerate(pool.map(fetch,wanted)):
                if name:missing.append(name)
                if (i+1)%100==0:print(i+1,len(wanted),'missing',len(missing),flush=True)
        print('done',len(wanted),'missing',len(missing),missing[:5],flush=True)

if __name__=='__main__':main()
