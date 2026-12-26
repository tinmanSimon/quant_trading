"""Identify the less ordinary transitions that also need filings or notices."""
from inventory import *
import re
def run():
    keys={k for p in work.glob('*-notices.json') if not p.stem.startswith('last') for k in json.load(open(p))}
    timeline=read_csv(work/'timeline.csv')
    nn={t['part']:t for t in timeline}
    primary={t['audit'] for t in timeline if t['downloaded']=='1'}
    records={(r['previous_part'],r['part'],r['d']):r for r in read_csv(work/'gaps.csv')}
    choices=[]
    flags=[]
    for r in read_csv(work/'accepted.csv'):
        p,q=r['old'],r['new']
        a,b=nn[p],nn[q]
        k=r['x']+'_'+r['y']
        if r['x']==r['y'] or k in keys:continue
        obs=records.get((p,q,r['right']),{})
        otc=b['type'] in ('OS','CS') and (r['y'].endswith(('F','Q','D')) and len(r['y'])==5) or obs.get('market')=='otc'
        demote=otc and r['y'].endswith(('F','Q')) and abs(len(r['x'])-len(r['y'])) in (0,1,2,3) and r['y'].startswith(r['x'][:2])
        g=float(obs.get('adj') or 1)
        h=float(obs.get('end_gap') or 1)
        split=float(obs.get('mult',1))!=1
        u=r['previous_name'].lower()
        v=r['next_name'].lower()
        spac=any(t in u and t not in v for t in ('acquisition','opportunit','blank check','merger corp'))
        exotic=any(t in u+v for t in ('deposita','receipt','adr ','ads '))
        conf=r['proof'].startswith('https://massive.com')
        risk=not .68<g<1.46 or not .72<h<1.38
        changed=bool(set(u.replace('.','').split()[:2]).isdisjoint(set(v.replace('.','').split()[:2])))
        if split and not risk and not (spac or exotic):continue
        if demote and not (g>1.65 or h>1.75 or spac):continue
        if not (risk or spac and not demote or exotic):continue
        flags.append((risk,spac,exotic,otc,conf))
        choices.append([r['x'],r['y'],r['right'],r['previous_name'][:40],r['next_name'][:37],('otc' if otc else 'stock'),str(int(spac)),split])
    print(len(choices),Counter(flags).most_common(8))
    (work/'lastPairs.json').write_text(json.dumps(choices))
if __name__=='__main__':run()
