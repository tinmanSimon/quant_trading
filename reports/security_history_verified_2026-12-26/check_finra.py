"""Reconcile date-specific public OTC notices. Keep text and raw files in the local evidence store."""
from inventory import *
from check_finra_feed import source,folder
from datetime import timedelta
import sys,gzip
from hashlib import sha256
from decimal import Decimal
def selected(complete=True):
    seq=[]
    if complete:
        for record in read_csv(work/'finra-blocks.csv'):
            path=folder/(record['first']+'--'+record['last']+'.json.gz')
            assert sha256(path.read_bytes()).hexdigest()==record['sha256']
            seq.append(path)
    else:
        seq=sorted(folder.glob('*.json.gz'))
    rows=[row for p in seq for row in json.loads(gzip.decompress(p.read_bytes()))['records']]
    events={}
    # FINRA occasionally republishes a notice to correct its commentary.
    # Check that all economic terms and instrument codes remain the same.
    original={}
    for i in rows:
        key=i['OTCDailyListID']
        if key in original:
            changed={k for k in i if i[k]!=original[key][k]}
            assert changed<=set(('calendarDay','commentText','newSecurityDescription','oldSecurityDescription')),(key,changed)
        original[key]=i
    print(len(rows)-len(original),'comment or description revisions')
    for r in sorted(original.values(),key=lambda r:(r['dailyListDatetime'],int(r['OTCDailyListID']))):
        kind=r['dailyListEventCode']
        key=r['dividendMasterID']
        assert (key is None)==kind.startswith('S'),r
        if key is not None:events['d',key]=r
        else:events['s',r['OTCDailyListID']]=r
    print(len(rows),'published rows.',len(events),'distinct events.',max(i['calendarDay'] for i in rows))
    return list(events.values()), Counter(i['dailyListEventCode'] for i in rows)
def active(r):
    return r['dailyListEventCode']!='DD'
def day(d):
    return str(d)[:10] if d else ''
def run(complete=True):
    events,counts=selected(complete)
    symbols=defaultdict(list)
    paths=defaultdict(list)
    venues=defaultdict(list)
    actions=defaultdict(list)
    for r in read_csv(work/'timeline.csv'):
        symbols[r['ticker']].append(r)
        paths[r['audit']].append(r)
    for r in read_csv(root/'markets.csv'):
        if r['venue']=='otc':
            venues[r['audit']].append(r)
    for r in read_csv(work/'actions.csv'):
        actions[r['audit']].append(r)
    leads=[]
    for r in events:
        a,b=r['oldSymbolCode'],r['newSymbolCode']
        if not (a in symbols or b in symbols):continue
        dates=[r[q] for q in ('exDate','recordDate','calendarDay') if r[q]]
        ex=day(r['exDate'])
        d=date.fromisoformat(day(dates[0]))
        if not '2021-11-01'<=d.isoformat()<='2027-01-27':continue
        def close(d1,d2):
            return (d-date.fromisoformat(d1)).days>=-45 and (d-date.fromisoformat(d2)).days<=45
        old=[v['audit'] for v in symbols[a] if close(v['first'],v['last'])]
        new=[v['audit'] for v in symbols[b] if close(v['first'],v['last'])]
        if not (old or new):continue
        def combine(x):return '|'.join(sorted(set(x)))
        both=set(old+new)
        inside=[k for k in both if paths[k][0]['first'] < d.isoformat() <= paths[k][-1]['last']]
        otc=[k for k in both if any(close(p['start_date'],p['end_date']) for p in venues[k])]
        exact=[p for k in both for p in actions[k] if p['ex_date']==ex]
        near=[p for k in both for p in actions[k] if abs((date.fromisoformat(p['ex_date'])-d).days)<=12]
        def terms(rr):return combine(p['audit']+' '+p['ex_date']+' '+str(float(p['shares']))+' '+str(float(p['cash_usd']))+' '+str(float(p['distribution_usd'])) for p in rr)
        lead=dict(id=r['OTCDailyListID'],master=r['dividendMasterID'],issued=r['calendarDay'],active=int(active(r)),
            code=r['dailyListEventCode'],reason=r['dailyListReasonDescription'],ex=ex,record=day(r['recordDate']),
            pay=day(r['paymentDate']),old=a,new=b,old_paths=combine(old),new_paths=combine(new),otc=combine(otc),
            inside=combine(inside),reverse=r['reverseSplitRate'],forward=r['forwardSplitRate'],
            cash=r['cashAmountText'],gross=r['ADRGrossRate'],stock=r['stockPercentage'],
            matched=terms(exact),nearby=terms(near),old_name=r['oldSecurityDescription'],new_name=r['newSecurityDescription'],note=r['commentText'])
        leads.append(lead)
    save(work/'finra-leads.csv',leads)
    print(Counter(r['code'] for r in leads))
    print(Counter(r['reason'] for r in leads if r['code'].startswith('D') and r['active'] and r['inside']))
    return leads,counts
if __name__=='__main__':run('--partial' not in sys.argv)

