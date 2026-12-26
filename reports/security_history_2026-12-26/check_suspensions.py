"""Compare every in-window SEC trading suspension with the actual daily and intraday tapes."""
from datetime import datetime, timedelta, time, UTC
from zoneinfo import ZoneInfo
from inventory import build_data, read_csv, save, root
from pathlib import Path
import pyarrow.parquet as pq, json

NY=ZoneInfo('America/New_York')
def local(value):
    return datetime.strptime(value,'%B %d, %Y %I:%M %p').replace(tzinfo=NY)
def check():
    orders=json.loads((root/'sec-orders.json').read_text())
    periods=read_csv(root/'timeline.csv')
    files={(r['audit'],r['tf']):r for r in read_csv(root/'published/inputs.csv')}
    records=[]
    signals=[]
    for o in orders:
        start=local(o['start'])
        stop=local(o['through'])+timedelta(minutes=1)
        candidates=[r for r in periods if (r['ticker']==o['ticker'] or ('CIK'+r['cik'])==o['ticker'])
              and r['first']<=stop.date().isoformat() and r['last']>=(start.date()-timedelta(days=14)).isoformat()]
        assert len(candidates)<=1,(o,candidates)
        entry=dict(ticker=o['ticker'],issuer=o['company'],release=o['ref'],start_et=start.isoformat(),end_exclusive_et=stop.isoformat(),
                   audit='',security_id='',daily=0,minutes=0,regular=0,last_bar_before='',first_bar_after='',source=o['link'])
        match=[]
        if candidates:
            a=candidates[0]['audit']
            key=files[a,'1d']['security_id']
            entry.update(audit=a,security_id=key)
            for tf in ('1d','15m'):
                if (a,tf) not in files:continue
                path=build_data/files[a,tf]['path']
                raw=pq.ParquetFile(path).read()
                stamps=raw['timestamp'].to_pylist()
                if tf=='1d':
                    entry['daily']=sum(start<=datetime.combine(t.date(),time(9,30),NY) and
                          stop>=datetime.combine(t.date(),time(16),NY) for t in stamps)
                else:
                    entry['last_bar_before']=max((t.astimezone(NY).isoformat() for t in stamps if t<start),default='')
                    entry['first_bar_after']=min((t.astimezone(NY).isoformat() for t in stamps if stop<=t),default='')
                    for i,t in enumerate(stamps):
                        if not start<=t<stop:continue
                        rec=raw.slice(i,1).to_pylist()[0]
                        match.append(dict(ticker=o['ticker'],audit=a,**rec,release=o['ref'],source=o['link']))
                        entry['minutes']+=1
                        if time(9,30)<=t.astimezone(NY).time()<time(16):entry['regular']+=1
        print(o['ticker'],entry['audit'],entry['daily'],entry['minutes'],entry['regular'],entry['last_bar_before'],entry['first_bar_after'])
        records.append(entry)
        signals.extend(match)
    save(root/'trading-suspensions.csv',records)
    if signals:save(root/'suspended-prints.csv',signals)
    if any(r['regular'] or r['daily'] for r in records):
        raise ValueError('Investigate regular market or daily bars within the SEC suspension before building.')
    from data_pipeline.processing.processors.suspensions import TradingSuspension, ExcludeTradingSuspensions
    revision=json.loads((root/'published/published.json').read_text())['master']
    matched=tuple(TradingSuspension(r['security_id'],datetime.fromisoformat(r['start_et']),
                   datetime.fromisoformat(r['end_exclusive_et']),r['source']) for r in records if r['security_id'])
    processor=ExcludeTradingSuspensions(revision,matched)
    (root/'suspension-filter.json').write_text(json.dumps(processor.config,indent=2)+'\n')
    print('Orders',len(records),'In scope',sum(bool(r['audit']) for r in records),'Prints',len(signals))
if __name__=='__main__':check()
