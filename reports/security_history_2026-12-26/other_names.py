"""Look for terminal alias changes where the normal identifier feeds carry no link."""
from inventory import *
from connections import days,fields
import re
from difflib import SequenceMatcher
def abbreviate(name):
 s=name.upper()
 for p,q in (('TECHNOLOGIES','TECH'),('TECHNOLOGY','TECH'),(' BIOTECH',' BIO'),('ENERGY','ENGY'),('ACQUISITION','ACQ'),('FINANCIAL','FINL'),('INTERNATIONAL','INTL'),('THERAPEUTICS','THER'),('PHARMACEUTICALS','PHARMA'),('LABORATORIES','LABS'),('INVESTMENT','INVT'),('CAPITAL','CAP'),('NATIONAL','NATL'),('AMERICAN','AMER'),('INDUSTRIES','INDS'),('MEDICAL','MED'),('GROUP','GRP'),('BANCORP','BANK'),('SOLUTIONS','SOL')):
    s=s.replace(p,q)
 s=re.split(r'\b(?:NEW|CLASS|CORP|COMMON|ORDINARY|SHARES|COM |WARRANT|UNIT|SERIES|PREFERRED|SUBORDINATE|CORPORATION|INC|LTD|PLC|LLC|AMERICAN DEPOSITARY|LIMITED|HOLDINGS?|HLDGS?|SPON|PFD|ADR|ADS|SP/ADR|ORD)\b',s)[0]
 return re.sub(r'[^A-Z0-9]','',s)
def run():
  n={r['part']:r for r in read_csv(work/'nodes.csv')}
  chains=json.load(open(work/'chains.json'))
  first={s[0] for s in chains}
  end={s[-1] for s in chains}
  available={p for p in n if not n[p]['local']}
  used={p for s in chains for p in s}|{r['child'] for r in read_csv(root/'temporary-tickers.csv')}
  start_cand=(available-used)|first
  end_cand=(available-used)|end
  dates=days()
  idx={d:i for i,d in enumerate(dates)}
  starts=defaultdict(list)
  for p in start_cand:
    r=n[p]
    if not r['first_name'] or r['first']=='2021-12-31':continue
    starts[idx[r['first']]].append(p)
  known={(r['old'],r['new']) for r in read_csv(work/'link-decisions.csv')}
  clean1={p:abbreviate(r['last_name']) for p,r in n.items()}
  clean2={p:abbreviate(r['first_name']) for p,r in n.items()}
  results=[]
  for p in sorted(end_cand):
    a=n[p];s=clean1[p]
    if len(s)<3 or a['last']=='2026-12-24':continue
    for gap in range(10):
        for k in starts[idx[a['last']]+1+gap]:
            if k not in first and p not in end or (p,k) in known:continue
            t=clean2[k]
            if len(t)<3:continue
            b=n[k];x=a['ticker'];y=b['ticker']
            if s[:3]!=t[:3] and x[:3]!=y[:3]:continue
            if s[:4]!=t[:4] and s!=t and SequenceMatcher(None,s[:14],t[:14]).ratio()<.6:continue
            if x.endswith('w') or y.endswith('w'):continue
            if a['last_type']!=b['first_type'] and a['last_type'] in ('ETF','UNIT','WARRANT','RIGHT') and b['first_type'] not in ('','CS'):continue
            results.append(dict(old=p,new=k,ticker=x,target=y,prev=a['last'],start=b['first'],gap=gap,name1=a['last_name'],name2=b['first_name'],ratio=round(float(b['first_open'] or 0.)/float(a['last_close'] or 1.),4) if float(a['last_close'] or 0.) else 0))
  results.sort(key=lambda r:(r['gap'],r['ticker']))
  print('other',len(results))
  if results:save(work/'other-links.csv',results)
  print(' '.join(r['ticker']+'>'+r['target'] for r in results[:125]))
if __name__=='__main__':run()
