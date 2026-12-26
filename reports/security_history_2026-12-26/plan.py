"""Audit only. Interleave temporary listings and validate exact symbol and date ownership.
The audit's cross-reference column is a label, not a permanent key.
"""
from inventory import *
from choices import MASSIVE
from itertools import groupby
def assemble():
    nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
    parts={r['part']:r for r in read_csv(work/'parts.csv')}
    universe={r['local']:r for r in read_csv(work/'universe.csv')}
    links={(r['old'],r['new']):r for r in read_csv(work/'accepted.csv')}
    seq=json.load(open(work/'chains.json'))
    children=defaultdict(list)
    for r in read_csv(root/'temporary-tickers.csv'):
        children[r['parent']].append(r)
    by_ticker=defaultdict(list)
    by_chain={}
    by_input=defaultdict(list)
    all_rows=[]
    visited=set()
    for chain in seq:
        v=[p for p in chain if p in parts]
        anchor=v[0]
        rows=[]
        def append(part,parent,first,last,evidence=MASSIVE,reason='First interval observed in the research period.'):
            node=nodes[part]
            assert node['first']<=first<=last<=node['last'],(part,first,last)
            assert not rows or rows[-1]['last']<first,(anchor,part,parent,rows[-1])
            local=node['local']
            u=universe[local] if local else {}
            row=dict(audit=anchor,n=len(rows)+1,ticker=node['ticker'],first=first,last=last,part=part,local=local,inside=parent if parent!=part else '',
                 downloaded=int(node['downloaded']=='1'),first_name=node['first_name'],last_name=node['last_name'],type=node['type'],cik=node['cik'],
                 share_class_figi=node['share_class_figi'],composite_figi=node['composite_figi'],
                 delisting_records='|'.join(t for t in (u.get('delist') or '').split('|') if first<=t and (last>=t or last==node['last'] and (part not in parts or parts[part]['last']==u.get('last')))),
                 method=reason,source=evidence)
            rows.append(row)
            all_rows.append(row)
            by_ticker[row['ticker']].append(row)
            if row['downloaded']: by_input[row['ticker']].append(row)
            visited.add(part)
        for i,k in enumerate(chain):
            a=nodes[k]['first']
            link=links[chain[i-1],k] if i else None
            reason=() if not link else (link['proof'],link['why'])
            for (prev,following),items in groupby(sorted(children[k],key=lambda r:r['first']),key=lambda r:(r['prev'],r['following'])):
                append(k,k,a,prev,*reason)
                for r in items:
                    append(r['child'],k,r['first'],r['last'],r['source'],'Temporary quotation under another ticker.')
                a=following
                reason=(r['source'],'Resumed trading under the former ticker.')
            append(k,k,a,nodes[k]['last'],*reason)
        by_chain[anchor]=rows
    assert set(parts)<=visited
    assert set(by_input)==symbols(before/'downloads/massive-downloaded.txt')
    overlaps=[]
    for t,rr in by_ticker.items():
        rr.sort(key=lambda r:r['first'])
        for a,b in zip(rr,rr[1:]):
            if a['last']>=b['first']:
                overlaps.append([t,a['part'],b['part'],b['first'],a['last']])
    if overlaps:print('overlap',len(overlaps),overlaps[:6])
    assert not overlaps
    save(work/'timeline.csv',all_rows)
    print(len(by_chain),'paths',len(all_rows),'windows',len(by_ticker),'vendor codes',len(visited),'parts')
    return by_chain,by_input
def review(by_chain,by_input):
    rows=[]
    def unique(items):
        return ' | '.join(dict.fromkeys(str(i) for i in items if i))
    local={r['part']:r for r in read_csv(work/'parts.csv')}
    for t in sorted(by_input):
        seq=sorted(by_input[t],key=lambda r:r['first'])
        paths=list(dict.fromkeys(r['audit'] for r in seq))
        members=[local[p] for p in sorted({r['part'] for r in seq})]
        timelines=[by_chain[k] for k in paths]
        linked=any(any(r['ticker']!=t for r in members) for members in timelines)
        entry=dict(ticker=t,source_first=min(r['first'] for r in members),source_last=max(r['last'] for r in members),input_histories=unique(r['local'] for r in seq),
              dates=len(members),paths=len(paths),multiple_issues=int(len(paths)>1),linked=int(linked),audit=unique(paths),
              path=' | '.join(' > '.join(r['ticker'] for r in members) for members in timelines),
              first_name=seq[0]['first_name'],last_name=seq[-1]['last_name'],reported_end=unique(r['delisting_records'] for r in seq),
              share_class_figi=unique(r['share_class_figi'] for r in seq),composite_figi=unique(r['composite_figi'] for r in seq),cik=unique(r['cik'] for r in seq))
        rows.append(entry)
    assert len(rows)==len(set(r['ticker'] for r in rows))==2940
    assert sum(r['dates'] for r in rows)==sum(r['downloaded']=='1' for r in local.values())
    save(work/'checked-names.csv',rows)
    print('downloaded',len(rows),sum(r['dates'] for r in rows),Counter((r['multiple_issues'],r['linked']) for r in rows),len(set(r['audit'] for tt in by_input.values() for r in tt)))
if __name__=='__main__':review(*assemble())

