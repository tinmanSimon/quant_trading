"""Escalate repeated legs, missing periods and gaps in recurring distribution histories."""
from inventory import *
from datetime import timedelta
import statistics
def main():
    rr=read_csv(work/'action-prices.csv')
    dates=defaultdict(list)
    record=defaultdict(list)
    issue=defaultdict(set)
    prev=defaultdict(list)
    grouped=defaultdict(list)
    for r in rr:
        if not r['cash']:continue
        dates[r['audit'],r['day']].append(r)
        if r['pay']:record[r['audit'],r['pay']].append(r)
        if r['type'] in ('recurring','unknown','irregular') and r['frequency'] in ('1','12','2','4','52'):
            grouped[r['audit'],r['frequency']].append(r)
    prior={(r['ticker'],r['day']) for r in read_csv(root/'payout-review.csv')}
    warnings=[]
    for (a,d),rows in sorted(dates.items()):
        r=rows[0]
        if len(rows)<2 or (r['symbol'],d) in prior:continue
        unique=len({t['cash'] for t in rows})==len(rows)
        if not unique or len({t['pay'] for t in rows})>1 or len({t['type'] for t in rows})!=len(rows):
            warnings.append(dict(audit=a,symbol=r['symbol'],day=d,amounts='|'.join(t['cash'] for t in rows),types='|'.join(t['type'] for t in rows),pay='|'.join(t['pay'] for t in rows),unique=int(unique)))
    save(work/'payment-anomalies.csv',warnings)
    print('same ex',len(warnings),Counter((r['types'],r['unique']) for r in warnings).most_common(10),'same amount',Counter(r['symbol'] for r in warnings if not r['unique']))
    print('different days one payment',Counter(rows[0]['symbol'] for k,rows in record.items() if len({r['day'] for r in rows})>1 and not all((r['symbol'],r['day']) in prior for r in rows)))
    missing=[]
    for (a,n),rows in grouped.items():
        rows.sort(key=lambda r:r['day']);n=int(n)
        if len(rows)<3:continue
        for first,second in zip(rows,rows[1:]):
            actual=(date.fromisoformat(second['day'])-date.fromisoformat(first['day'])).days
            expected=365.25/n
            gap=actual/expected
            if gap<1.6 and gap>.48: continue
            missing.append(dict(audit=a,symbol=first['symbol'],other=second['symbol'],earlier=first['day'],later=second['day'],elapsed=actual,cycles=round(gap,2),frequency=n,first=first['cash'],second=second['cash'],count=len(rows),same=first['cash']==second['cash']))
    save(work/'frequency-review.csv',missing)
    print('irregular timing',len(missing),Counter((r['frequency'],r['cycles']>1.5) for r in missing))
    print('missing similar',Counter(r['symbol'] for r in missing if r['same'] and r['cycles']>1.5).most_common(24))
if __name__=='__main__':main()
