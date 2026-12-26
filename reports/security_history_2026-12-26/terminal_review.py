"""Find exchange/issuer announcements describing the two sides of a change.
Public searches serve as leads only. Require a consistent chronology and issue.
"""
from inventory import *
from connections import diff,days
import re
def run():
  n={r['part']:r for r in read_csv(work/'nodes.csv')}
  dates=days()
  idx={d:i for i,d in enumerate(dates)}
  cases=[]
  for file in sorted(work.glob('term*-review.json')):
    for p,r in json.load(open(file)).items():
        a=n[p]
        possible=sorted({x for v in r['choices'] for x in v['located']})
        for x in possible:
            b=n[x]
            refs=[v for v in r['choices'] if x in v['located']]
            ref=refs[0]['url']
            gap=idx[b['first']]-idx[a['last']]-1
            cases.append(dict(old=p,new=x,ticker=a['ticker'],target=b['ticker'],left=a['last'],right=b['first'],gap=gap,sources=len(refs),
                              merger=int(any(z['merger'] for z in refs)),liq=int(any(z['liq'] for z in refs)),
                              close=a['last_close'],op=b['first_open'],before=a['last_name'],after=b['first_name'],url=ref))
  cases.sort(key=lambda r:(r['gap'],r['old'],r['new']))
  if cases:save(work/'to-check.csv',cases)
  print(len(cases),Counter((r['merger'],r['gap']) for r in cases))
  print(' '.join(r['old']+'>'+r['new'] for r in cases if r['gap']==0)[:700])
if __name__=='__main__':run()
