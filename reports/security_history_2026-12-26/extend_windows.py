"""Coalesce only independently corroborated end fragments of a raw window. 
Assign a single anchor for identity screening. Save additional price requests separately.
"""
from connections import *
from operator import itemgetter
from datetime import timedelta
import shutil
def run():
    shutil.copyfile(work/'nodes.csv',work/'unextended.csv')
    nodes={r['part']:r for r in read_csv(work/'unextended.csv')}
    parts={r['part']:r for r in read_csv(work/'parts.csv')}
    by=defaultdict(list)
    for r in nodes.values():by[r['ticker']].append(r)
    audit=[]
    tasks=set()
    for symbol,v in by.items():
        v.sort(key=itemgetter('first'))
        for a,b in zip(v,v[1:]):
            if bool(a['local'])==bool(b['local']):continue
            add,keep=(a,b) if b['local'] else (b,a)
            # Review any other out-of-coverage intervals separately.
            left=add is a
            if left and b['first'][:7] not in ('2022-01','2024-10','2024-11'):continue
            if left and b['first'][:7]=='2022-01' and a['last']!='2021-12-31':continue
            if not left and a['last']<'2026-10-15':continue
            if not 0<diff(b['first'],a['last'])<=26:continue
            proof=ref_details(a,b)
            if not (proof['shared_figi'] or proof['shared_class'] or proof['same_name']):continue
            start=add['first']; end=add['last']
            if left and symbol=='DOC':start='2024-03-04' # Acquirer PEAK adopted the retired symbol.
            if left and symbol=='APO':start='2022-01-03'
            if left and start!='2021-12-31' and end=='2021-12-31':continue
            if left and symbol in ('TOROV','MRPw'):continue
            part=parts[keep['part']]
            k='first' if left else 'last'
            assert part[k]==keep[k]
            part[k]=start if left else end
            if left:
                for tf in ['1d','15m']:tasks.add((symbol,tf,start,end))
            audit.append(dict(part=keep['part'],ticker=symbol,original=keep[k],changed=part[k],boundary=k,**proof))
    for p in parts.values():assert p['first']<=p['last']
    save(work/'extended.csv',list(parts.values()))
    save(work/'extensions.csv',audit)
    print(Counter((a['boundary'],a['original'][:7]) for a in audit))
    print('non-security match',sum(not (a['shared_figi'] or a['shared_class']) for a in audit))
    print('extra inputs',len(tasks))
    (work/'early-tasks.json').write_text(json.dumps(sorted(tasks)))
if __name__=='__main__':run()
