"""Screen for security successions when the acquirer's ticker, issuer and both FIGIs changed."""
from inventory import *
from connections import fields,days,diff
import bisect,re
def run():
  nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
  chains=json.load(open(work/'chains.json'))
  first={s[0] for s in chains}
  available={p for p in nodes if not nodes[p]['local']}|first
  used={p for s in chains for p in s[1:]}|{r['child'] for r in read_csv(root/'temporary-tickers.csv')}
  dates=days()
  idx={d:i for i,d in enumerate(dates)}
  starts=defaultdict(list)
  for p in available-used:
    r=nodes[p]
    if not r['first_name'] or r['first_type'] in ('WARRANT','WTS','RIGHT','ETF','ETN','PFD','UNIT','SP') or re.search(r'warrant|rights|units|\bPFD\b|\bUTS\b|\bETF\b|when[- ]issued',r['first_name'],re.I):continue
    starts[idx[r['first']]].append(p)
  cases=[]
  for s in chains:
    a=nodes[s[-1]]
    if not any(nodes[p]['downloaded']=='1' for p in s):continue
    if a['last']>'2026-12-19' or a['last_type'] not in ('CS','OS','FUND','ADRC','SP','') or re.search(r'RIGHT|WARRANT|UNIT|\bRTS\b|\bUTS\b|\bPFD\b|when[- ]issued|\bETF\b',a['last_name'],re.I):continue
    targets=[p for k in range(1,6) for p in starts[idx[a['last']]+k] if p not in s]
    x=a['ticker']
    sp=bool(re.search(r'\bACQ(?:UI|S|\b)|\bSPAC\b|merger corp|merger (?:co|sub)|special purpose|capital corp[. ]+[IVX]+\b|blank check',a['last_name'],re.I))
    if not sp and a['last_market']=='otc':
        sp=any(re.search(r'\bacqui|\bspac\b|merger corp',nodes[j]['last_name'],re.I) for j in s[-2:])
    xr=next((nodes[k] for k in reversed(s) if nodes[k]['last_market']=='stocks'),a)
    name=xr['last_name'] if xr['last_market']=='stocks' else a['last_name']
    name=re.split(r'\b(?:Class A|Class B|Common stock|ordinary shares|Class I|com stock|\bCOM\b)',name,flags=re.I)[0].strip(',. ')
    cases.append(dict(part=a['part'],ticker=x,listed=xr['ticker'],d=a['last'],market=a['last_market'],name=name[:65],spac=int(sp),close=a['last_close'],targets='|'.join(sorted(targets))))
  save(work/'endpoints.csv',cases)
  print('screen',len(cases),Counter((r['spac'],r['market']) for r in cases))
  json.dump([[r['part'],r['ticker'],r['listed'],r['d'],r['name'],r['targets']] for r in sorted(cases,key=lambda r:(8.9<float(r['close'])<13,-int(r['d'][:4]),r['ticker'])) if r['spac']],open(work/'spacs.json','w'))
if __name__=='__main__':run()
