"""Generate and validate the dated links. All selection is offline against frozen evidence."""
from inventory import *
from connections import fields,days,ref_details,diff
from choices import *
from itertools import groupby
import bisect, re, sys, json
from collections import defaultdict, Counter
urls=json.load(open(root/'sources.json'))
def source(key):
    return urls.get(key,key if key.startswith("https://") else MASSIVE)
def public_dates():
    rows=[]
    for f in [work/'secondary.csv',*sorted(work.glob('ref-20??.csv'))]:
        if f.exists():rows.extend(read_csv(f))
    return rows
def manual_links(nodes):
    links=list(MANUAL)
    for p in (root/'approved.csv',root/'approved-more.csv'):
        if p.exists():
            links.extend((r['old'],r['new'],r['source']) for r in read_csv(p))
    return links
def external_references():
    notices={}
    for path in sorted(work.glob('*-notices.json')):
        for k,r in json.load(open(path)).items():
            if r.get('picks'):
                notices[r['x'],r['y']]=(r['date'],r['picks'][0]['url'])
    return notices
def propose(nodes):
    local={(r['old'],r['new']):r for r in read_csv(work/'local-screen.csv')}
    reserved={r['child'] for r in read_csv(root/'temporary-tickers.csv')}
    notices=external_references()
    public=defaultdict(list)
    for r in public_dates():public[r['old'],r['new']].append((r['day'],r['source']))
    bysymbol=defaultdict(list)
    for p,r in nodes.items():bysymbol[r['ticker']].append(p)
    cal=days()
    rows={}
    def candidate(a,b):
        s,t=a['part'],b['part']
        days_between=bisect.bisect_left(cal,b['first'])-bisect.bisect_right(cal,a['last'])
        return dict(old=s,new=t,source=a['ticker'],target=b['ticker'],last=a['last'],first=b['first'],gap=diff(b['first'],a['last']),missed=days_between,
            ratio=(round(float(b['first_open'])/float(a['last_close']),6) if a['last_close'] and b['first_open'] and float(a['last_close']) else 0),
            prev_market=a['last_market'],market=b['first_market'],evidence='',**ref_details(a,b),
            previous_name=a['last_name'],next_name=b['first_name'])
    for r in read_csv(work/'temporal-proposals.csv'):rows[r['old'],r['new']]=r
    for (x,y),pairs in public.items():
        for d,ref in pairs:
            for a in bysymbol[x]:
                for b in bysymbol[y]:
                    if not -3<=diff(d,nodes[a]['last'])<=42 or not -5<=diff(nodes[b]['first'],d)<=42:continue
                    if (a,b) not in rows:rows[a,b]=candidate(nodes[a],nodes[b])
    manual={(a,b):k for a,b,k in manual_links(nodes)}
    for a,b in manual:
        if (a,b) not in rows:rows[a,b]=candidate(nodes[a],nodes[b])
    deny={}
    if (root/'excluded-links.csv').exists():
        for r in read_csv(root/'excluded-links.csv'):deny[r['old'],r['new']]=(r['why'],r['source'])
    def decide(r):
        a,b,x,y=[r[k] for k in ('old','new','source','target')]
        l=local.get((a,b))
        code=x+'>'+y
        common=bool(r['shared_class'] or r['shared_figi'])
        signal=fields(r['evidence'])
        missed=int(r['missed'])
        date=r['first']
        proof=EVIDENCE.get(code)
        dnd=deny.get((a,b))
        if dnd:return (0,*dnd)
        if a in reserved or b in reserved:return 0,'Temporary stage of the same stock, handled within its dated window.',MASSIVE
        if missed<0 or r['last']>=date:return 0,'Concurrent trading or overlapping observations.',MASSIVE
        if (a,b) in manual:return 8,'Explicit dated succession reviewed separately.',source(manual[a,b])
        if wi(x,y,r['previous_name']+' '+r['next_name']):return 0,'When-issued or ex-distribution line kept separate.',MASSIVE
        if code in SEPARATE:return 0,SEPARATE[code],MASSIVE
        if code in SHORTCUTS:return 0,'Intervening symbol used instead.',MASSIVE
        if proof and (missed<12 or code in ('MSPR>LIFW','LIFW>MSPR','FLDD>FLD')):return 8,'Documented change or mandatory exchange.',source(proof)
        sec=notices.get((x,y))
        match=next((url for day,url in public[x,y] if -5<=diff(date,day)<=42 and -3<=diff(day,r['last'])<=42),'')
        external=sec and abs(diff(sec[0],date))<=4 and sec[1]
        if common:
            return 7,'Dated share class or composite FIGI continues.',MASSIVE
        if 'events' in signal:return 6,'Dated ticker event and successive trading windows.',EVENTS
        if conditional(x,y):return 6,'The same preferred series or note maturity continued.',source('adamas')
        if match and ('secondary' in signal or int(r['same_root']) or int(r['same_name']) or r['shared_cik'] or external):
            return 5,'Dated change in a public history, consistent with the listing observations.',external or match
        if l and l['group'] in ('id','events','name','cik') and (external or (r['shared_cik'] and int(r['same_name']))):
            return 5,'Dated listings plus issuer, security or change notice.',external or MASSIVE
        if code in PAIRS and missed<=12:
            return 5,'Reviewed issuer, exact instrument and switch dates.',external or match or MASSIVE
        if 'suffix' in signal and missed<=16 and r['next_name'] and (not a.startswith('$')):
            return 4,'Reviewed OTC continuation. The name and issue agree with the delisted security.',match or MASSIVE
        return 0,'No corroborated continuation for this pairing.',external or match or MASSIVE
    report=[]
    for (a,b),r in rows.items():
        k,why,url=decide(r)
        report.append(dict(old=a,new=b,x=r['source'],y=r['target'],left=r['last'],right=r['first'],gap=int(r['missed']),relative=r['ratio'],
            strength=k,why=why,evidence=r['evidence'],proof=url,previous_name=r['previous_name'],next_name=r['next_name'],shared_class=r['shared_class'],shared_figi=r['shared_figi'],shared_cik=r['shared_cik']))
    return report
def chains(nodes,report):
    # A ticker history can have at most one incoming and one outgoing trading window.
    succ={};pred={}
    records={}
    for r in sorted(report,key=lambda r:(r['strength']==0,r['gap'] if r['strength']!=8 else -1,-r['strength'],r['old'],r['new'])):
        a,b=r['old'],r['new']
        if not r['strength']:continue
        if a in succ or b in pred:
            r.update(why='Alternative candidate bypassed. Check the nearer or directly evidenced change.',strength=-r['strength'])
            continue
        succ[a]=b;pred[b]=a;records[a,b]=r
    seq=[]
    for p in sorted(nodes):
        if p in pred:continue
        items=[p]
        while p in succ:
            q=succ[p]
            assert nodes[p]['last']<nodes[q]['first']
            items.append(q);p=q
        if any(nodes[j]['local'] for j in items):seq.append(items)
    include={p for s in seq for p in s}
    assert set(p for p,r in nodes.items() if r['local'])<=include
    assert len(include)==sum(map(len,seq))
    keep=[r for r in report if r['old'] in include or r['new'] in include]
    linked=[r for r in keep if r['strength']>0]
    save(work/'link-decisions.csv',sorted(keep,key=lambda r:(r['old'],r['new'])))
    save(work/'accepted.csv',sorted(linked,key=lambda r:(r['old'],r['new'])))
    (work/'chains.json').write_text(json.dumps(seq,indent=1))
    print('windows',len(include),'total chains',len(seq),'multiple',sum(len(v)>1 for v in seq),'longest',max(map(len,seq)))
    print('links',len(linked),Counter(r['strength'] for r in keep))
    extra=[(nodes[p]['ticker'],tf,nodes[p]['first'],nodes[p]['last']) for tf in ('1d','15m') for p in sorted(include) if not nodes[p]['local']]
    print('additional price requests',len(extra),sum(diff(end,start) for s,t,start,end in extra)//2,'calendar days')
    (work/'related-tasks.json').write_text(json.dumps(extra))
    return seq
if __name__=='__main__':
    nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
    report=propose(nodes)
    chains(nodes,report)
