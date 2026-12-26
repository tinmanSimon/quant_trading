"""Link every price period to the matching review. Leave evidence-only dates out of strategy inputs."""
from listing_evidence import *
from inventory import build_data
from dataclasses import asdict
import sys
sys.path.insert(0,str(root.parents[1]/'src'))
from data_pipeline.security_master import load_master
from data_pipeline.listing_events import save_listing_evidence, load_listing_evidence, ListingEvidence

HALTS={
    ('FMTO','2025-06-23'):('2025-06-23','before open','https://www.sec.gov/Archives/edgar/data/1888151/000164117225015904/ex99-1.htm'),
    ('REV','2022-10-21'):('2022-10-20','close','https://www.sec.gov/Archives/edgar/data/890547/000088792123000006/rev-20221231.htm'),
    ('CO','2023-06-08'):('2022-09-23','unspecified','https://www.sec.gov/Archives/edgar/data/1467808/000092963823001133/a6k.htm'),
    ('WAVS','2025-01-23'):('2025-01-23','before open','https://www.sec.gov/Archives/edgar/data/1868419/000110465925005631/tm254152-2_8k.htm'),
    ('TCGL','2026-06-24'):('2026-02-02','before open','https://ir.theice.com/press/news-details/2026/NYSE-American-to-Commence-Delisting-Proceedings-Against-TechCreate-Group-Ltd--TCGL/default.aspx'),
    ('JMG',''):('2026-01-15','before open','https://www.sec.gov/Archives/edgar/data/2049717/000121390026010837/ea0274906-6k_jmgroup.htm'),
    ('ONCT',''):('2024-12-03','before open','https://www.sec.gov/Archives/edgar/data/1260990/000095017024130415/onct-20241122.htm'),
    ('LIBY',''):('2024-03-27','before open','https://www.sec.gov/Archives/edgar/data/1880151/000110465924040548/tm249815d2_425.htm'),
    ('OST',''):('2025-09-12','unspecified','https://www.sec.gov/Archives/edgar/data/1803407/000121390025092424/ea0258937-6k_ostin.htm'),
    ('UCFI',''):('2025-10-01','unspecified','https://www.sec.gov/Archives/edgar/data/1901203/000121390026112531/ea0309486-10ka2_cnhealthy.htm'),
    ('AMPE','2022-10-04'):('2022-10-03','unspecified','https://www.sec.gov/Archives/edgar/data/1411906/000155837022015019/ampe-20221013xex99d1.htm'),
    ('BKYI','2026-05-13'):('2026-05-13','unspecified','https://www.sec.gov/Archives/edgar/data/1019034/000143774926024421/bkyi20260724_ars.pdf#page=24'),
    ('BSGM','2024-06-12'):('2024-06-12','before open','https://www.sec.gov/Archives/edgar/data/1530766/000149315224023429/form8-k.htm'),
    ('CALC','2023-04-03'):('2023-03-30','before open','https://www.sec.gov/Archives/edgar/data/1534133/000119312523090982/d482049ds3.htm'),
    ('CODX','2026-01-14'):('2026-01-14','before open','https://www.sec.gov/Archives/edgar/data/1692415/000149315226001971/form8-k.htm'),
    ('DTC','2025-04-23'):('2025-04-22','immediate','https://www.sec.gov/Archives/edgar/data/1870600/000187060025000050/dtc-20250422.htm'),
    ('FLDD','2024-12-24'):('2024-12-24','before open','https://www.sec.gov/Archives/edgar/data/1889123/000121390024109956/ea0225146-8k425_ftac.htm'),
    ('GURE','2025-11-11'):('2025-11-11','unspecified','https://www.sec.gov/Archives/edgar/data/885462/000119380525001560/e664965_ex99-1.htm'),
    ('SCPX','2024-06-17'):('2024-06-14','unspecified','https://www.sec.gov/Archives/edgar/data/1476963/000107997324001141/scpx_s1a.htm'),
    ('KNW','2025-01-30'):('2025-01-29','unspecified','https://www.sec.gov/Archives/edgar/data/1074828/000165495425001064/knwn_8k.htm'),
    ('LTRY','2023-05-26'):('2023-05-26','before open','https://www.sec.gov/Archives/edgar/data/1673481/000149315223022556/formars.pdf#page=59'),
    ('LFLY','2025-01-17'):('2025-01-17','before open','https://www.sec.gov/Archives/edgar/data/1785592/000095017025006032/lfly-20250115.htm'),
    ('PAPL','2025-05-15'):('2025-05-14','unspecified','https://www.sec.gov/Archives/edgar/data/1938109/000164117225011531/form8-k.htm'),
    ('PTN','2025-05-08'):('2025-05-07','unspecified','https://www.sec.gov/Archives/edgar/data/911216/000165495425010576/ptn_8k.htm'),
    ('QH','2026-04-06'):('2026-04-06','before open','https://www.sec.gov/Archives/edgar/data/1781193/000121390026043534/ea0286025-f3_quhuo.htm'),
    ('SNMP','2023-06-07'):('2023-06-06','unspecified','https://www.sec.gov/Archives/edgar/data/1362705/000136270523000075/evolve-20230613.htm'),
    ('SPRB','2025-04-29'):('2025-04-29','before open','https://www.sec.gov/Archives/edgar/data/1683553/000119312526097558/sprb-20251231.htm'),
    ('BURU','2024-06-14'):('2024-06-13','immediate','https://www.sec.gov/Archives/edgar/data/1814215/000095017025083898/nuburu_ars_-_june_2025.pdf#page=28'),
    ('BURU','2026-07-20'):('2026-07-17','unspecified','https://www.sec.gov/Archives/edgar/data/1814215/000119312526379008/buru-20260901.htm'),
    ('WBUY','2025-01-29'):('2025-01-29','before open','https://www.sec.gov/Archives/edgar/data/1946703/000121390026049395/ea0286498-20f_webuy.htm'),
    ('WORX','2026-04-14'):('2026-04-14','before open','https://www.sec.gov/Archives/edgar/data/1674227/000121390026089733/ea0300605-10q_scworx.htm'),
    ('WW','2025-05-16'):('2025-05-16','unspecified','https://www.sec.gov/Archives/edgar/data/105319/000119312526107176/ww-20251231.htm'),
    ('HGAS','2024-06-25'):('2024-06-25','before open','https://www.sec.gov/Archives/edgar/data/1817232/000121390025026224/ea0234415-10k_global.htm'),
    ('BTMD','2022-07-20'):('2022-07-20','before open','https://www.sec.gov/Archives/edgar/data/1819253/000119312522196756/d384811d8k.htm'),
}
SUPPLEMENT={
    ('WAVS','2025-01-23'):'https://www.sec.gov/Archives/edgar/data/1868419/000135445725000510/wavsudelistreason.txt',
    ('SMFL','2023-12-15'):'https://www.sec.gov/Archives/edgar/data/1851860/000121390023096305/ea190193-8k_smartfor.htm',
    ('FXCO','2023-06-26'):'https://community.trading212.com/t/corporate-events-in-june-2023/62353',
    ('BHAC','2024-10-15'):'https://www.sec.gov/Archives/edgar/data/2035156/000114036125003460/ny20027344x13_424b3.htm',
    ('FLDD','2024-12-24'):'https://www.sec.gov/Archives/edgar/data/1889123/000121390025006075/ea0212543-10.htm'
}
def dt(s):
    return date.fromisoformat(s) if s else None
def joined(seq):
    return ' | '.join(str(x) for x in seq if x)
def sha(filename):
    return hashlib.sha256(filename.read_bytes()).hexdigest()

def compile_ledger(notices, publish=False):
    pub=json.loads((root/'published/published.json').read_text())
    master=load_master(build_data,pub['master'])
    ids={r['audit']:r['security_id'] for r in read_csv(root/'published/security-master.csv')}
    assert len(ids)==len(master.by_id)==json.loads((root/'audit-summary.json').read_text())['all_paths']
    evidence={}
    ignored=[]
    periods=read_csv(root/'markets.csv')
    otc={}
    if (root/'otc-transitions.csv').is_file():
        otc={(r['audit'],r['start']):r for r in read_csv(root/'otc-transitions.csv')}
        for ticker in ('HCVI','HCVIW'):
            HALTS[ticker,'2025-04-04']=('2025-04-04','before open',
                'https://www.sec.gov/Archives/edgar/data/2026514/000121390025034386/ea0211661-24.htm')
    orders={r['audit']:r for r in read_csv(root/'trading-suspensions.csv') if r['security_id']}
    assert len(orders)==sum(bool(r['security_id']) for r in read_csv(root/'trading-suspensions.csv'))
    assigned=set()
    by_ticker=defaultdict(list)
    by_audit=defaultdict(list)
    for r in periods:
        by_ticker[r['ticker']].append(r)
        by_audit[r['audit']].append(r)
    for row in by_ticker.values():row.sort(key=lambda r:r['start_date'])
    for p,m,t,e in targets():
        k=p['audit'],p['start_date']
        assert k not in evidence
        candidates=delistings(t,e)
        later=[leg['start_date'] for leg in by_ticker[p['ticker']] if
               leg['start_date']>p['end_date'] and leg['venue']=='stocks']
        valid=[]
        for d in candidates:
            reason=''
            if d<=p['end_date']:reason='prior to or during continuing listed period'
            elif later and d>=min(later):reason='another listed interval already began'
            elif m and d>m['first_bar']:reason='OTC trading already observed'
            if reason:
                ignored.append(dict(audit=p['audit'],ticker=p['ticker'],listed_from=p['start_date'],
                                    last_listed_bar=p['last_bar'],vendor_date=d,reason=reason))
            else:valid.append(d)
        assert len(valid)<=1,(p,m,valid)
        vendor=valid[0] if valid else ''
        n=notices.get(k,{})
        halt=n.get('suspended','')
        when=n.get('timing','')
        suspension_source=n.get('source','') if halt else ''
        u=(p['ticker'],m['start_date'] if m else '')
        if u in HALTS:
            day,when,source=HALTS[u]
            assert not halt or day==halt,(u,halt)
            halt=day
            suspension_source=source
        evidence[k]=dict(vendor_delisted=vendor,suspended=halt,suspension_timing=when,
                         form_25=n.get('filed',''),scheduled_removal=n.get('scheduled_removal',''),
                         source=n.get('source',''),suspension_source=suspension_source,
                         venue_evidence=SUPPLEMENT.get(u,''),form_issuer=n.get('issuer',''),
                         form_security=n.get('description',''),form_type=n.get('form',''))
    rows=[]
    full=[]
    summary=[]
    for audit in sorted(ids):
        sid=ids[audit]
        group=[]
        path=master.by_id[sid]
        for i,(p,v) in enumerate(zip(path,by_audit[audit],strict=True)):
            assert (p.start,p.end,p.ticker,p.market)==(dt(v['start_date']),dt(v['end_date']),v['ticker'],v['venue'])
            k=(audit,v['start_date'])
            ev=evidence.get(k,{})
            change=otc.get(k,{})
            if change:
                assert v['move']=='listed_to_otc' and change['ticker']==p.ticker
                assert change['first_otc']==v['first_bar'] and change['finra_otc'] and change['notice']
            order=orders.get(audit)
            sec={}
            last=dt(v['last_bar'])
            if order and p.ticker==order['ticker'] and p.start<=dt(order['start_et'][:10]) and (
                    i+1==len(path) or dt(order['start_et'][:10])<path[i+1].start):
                assert audit not in assigned and order['security_id']==sid
                sec=dict(sec_start=datetime.fromisoformat(order['start_et']),
                         sec_end_exclusive=datetime.fromisoformat(order['end_exclusive_et']),sec_order=order['source'])
                assigned.add(audit)
                if int(order['minutes']):
                    assert p.ticker=='JMG' and int(order['minutes'])==1 and last==dt('2026-01-15')
                    assert not int(order['regular']) and not int(order['daily'])
                    last=dt(order['last_bar_before'][:10])
            record=ListingEvidence(sid,p.start,dt(v['first_bar']),last,dt(ev.get('vendor_delisted')),
                                   dt(ev.get('suspended')),ev.get('suspension_timing',''),dt(ev.get('form_25')),
                                   ev.get('source',''),ev.get('suspension_source',''),dt(ev.get('scheduled_removal')),
                                   finra_otc=dt(change.get('finra_otc')),finra_notice=change.get('notice',''),**sec)
            rows.append(record)
            next_leg=by_audit[audit][i+1] if i+1<len(path) else {}
            base=dict(audit=audit,ticker=p.ticker,local_alias=p.local_alias,name=p.name,market=p.market,
                      change=v['move'],end=p.end,next_ticker=next_leg.get('ticker',''),next_market=next_leg.get('venue',''),
                      next_first_trade=next_leg.get('first_bar',''),**asdict(record))
            group.append(dict(base,**{key:ev.get(key,'') for key in ('form_type','form_issuer','form_security','venue_evidence')}))
        full.extend(group)
        terminal=group[-1] if group[-1]['market']=='stocks' else {}
        summary.append(dict(audit=audit,security_id=sid,path=' > '.join(x['ticker'] for x in group),
                            first_trade=group[0]['first_trade'],last_trade=group[-1]['last_trade'],
                            listed_to_otc=joined(x['start'] for x in group if x['change']=='listed_to_otc'),
                            first_otc_trades=joined(x['first_trade'] for x in group if x['market']=='otc' and
                                                    x['change'] in ('','listed_to_otc')),
                            listed_again=joined(x['first_trade'] for x in group if x['change']=='otc_to_listed'),
                            exchange_suspensions=joined(x['suspended'] for x in group),
                            finra_otc_dates=joined(x['finra_otc'] for x in group),
                            finra_notices=joined(x['finra_notice'] for x in group),
                            sec_suspensions_et=joined(x['sec_start'] for x in group),
                            sec_order_end_exclusive_et=joined(x['sec_end_exclusive'] for x in group),
                            sec_orders=joined(x['sec_order'] for x in group),
                            vendor_delistings=joined(x['vendor_delisted'] for x in group),
                            form25_filings=joined(x['form_25'] for x in group),
                            exchange_removal_dates=joined(x['scheduled_removal'] for x in group),
                            terminal_vendor_date=terminal.get('vendor_delisted'),last_market=group[-1]['market']))
    assert assigned==set(orders),set(orders)-assigned
    reviews={h['audit']:h for h in summary}
    assert not reviews['AACI_2025']['vendor_delistings']
    if 'AZPN@2' in reviews:
        assert not reviews['AZPN@1']['vendor_delistings']
    else:
        assert reviews['AZPN@1']['terminal_vendor_date']==dt('2025-03-13')
        assert not any(r.vendor_delisted for r in rows if r.security_id==ids['AZPN@1'] and r.start==dt('2021-12-31'))
    assert reviews['DFS']['terminal_vendor_date']==dt('2025-05-19')
    assert reviews['TWTR']['terminal_vendor_date']==dt('2022-10-31')
    assert reviews['HYAC_2022']['listed_again']=='2022-08-29'
    names=read_csv(root/'published/tickers-2940-with-ids.csv')
    tickers=[]
    for original in names:
        keys=original['audit'].split(' | ')
        assert [ids[k] for k in keys]==original['security_ids'].split(' | ')
        r={k:v for k,v in original.items() if k not in ('reported_end','first_otc','left_exchange',
                                                         'listed_after_otc','final_reported_end')}
        r['retired_ticker_dates']=original['reported_end']
        for field in ('vendor_delistings','exchange_suspensions','finra_otc_dates','finra_notices','first_otc_trades','listed_again',
                      'form25_filings','exchange_removal_dates','terminal_vendor_date',
                      'sec_suspensions_et','sec_order_end_exclusive_et','sec_orders'):
            r[field]=' | '.join(f"{k} {reviews[k][field]}" for k in keys if reviews[k][field])
        tickers.append(r)
    assert len(tickers)==2940
    exits=[r for r in full if r['market']=='stocks' and r['next_market']=='otc']
    only_observed=[r for r in exits if not (r['vendor_delisted'] or r['suspended'] or r['scheduled_removal'])]
    assert {r['ticker'] for r in only_observed}=={'SMFL','FXCO'}
    assert all(r['venue_evidence'] for r in only_observed)
    terminals=[r for r in full if r['market']=='stocks' and not r['next_market']]
    count=lambda group,key:sum(bool(r[key]) for r in group)
    stats=dict(master=master.checksum,snapshot=pub['snapshot'],periods=len(full),histories=len(summary),
               vendor_delistings=count(full,'vendor_delisted'),terminal_vendor_dates=count(terminals,'vendor_delisted'),
               listed_to_otc=len(exits),otc_vendor_dates=count(exits,'vendor_delisted'),
               finra_otc_dates=count(full,'finra_otc'),
               before_first_otc_trade=sum(bool(r['finra_otc']) and r['finra_otc']<r['first_trade'] for r in full),
               first_otc_trade_after_venue_start=sum(x['change']=='listed_to_otc' and x['first_trade']>x['start'] for x in full),
               returns_to_exchange=sum(x['change']=='otc_to_listed' for x in full),
               form25_links=count(full,'form_25'),suspensions=count(full,'suspended'),
               sec_orders=count(full,'sec_order'),
               moves_without_separate_date=len(only_observed),
               scheduled_removals=count(full,'scheduled_removal'),otc_scheduled_removals=count(exits,'scheduled_removal'),
               linked_sec_files=len(set(x['source'] for x in full if x['source'])),
               otc_suspensions=count(exits,'suspended'),adjacent_dates_rejected=len(ignored))
    assert len(exits)==json.loads((root/'audit-summary.json').read_text())['changes']['listed_to_otc'] and len(rows)==len(master.listings)
    if otc:assert len(otc)==stats['finra_otc_dates']==len(exits)
    print(stats)
    from data_pipeline.listing_events import _index
    _index(master,rows)
    if publish:
        assert len(read_csv(dest/'details.csv'))==len(read_csv(dest/'selected.csv'))
        target=save_listing_evidence(build_data,master,rows)
        assert load_listing_evidence(build_data,master)=={(r.security_id,r.start):r for r in rows}
        stats['ledger']=str(target)
        stats['ledger_sha256']=sha(target)
    out=root if publish else dest
    for name,data in [('listing-events',full),('listing-summary',summary),('tickers-2940-final',tickers),
                      ('rejected-listing-dates',ignored)]:
        save(out/(name+'.csv'),data)
    if publish:
        for name in ('details','linked','skipped'):
            (out/f'form25-{name}.csv').write_bytes((dest/f'{name}.csv').read_bytes())
        stats['vendor_input']=str(before/'listing-status.csv')
        stats['vendor_sha256']=sha(before/'listing-status.csv')
        stats['screened_filings']=len(read_csv(dest/'details.csv'))
        (out/'listing-totals.json').write_text(json.dumps(stats,indent=2)+'\n')

if __name__=='__main__':
    publish='--publish' in sys.argv
    compile_ledger(link(parse(partial=not publish)),publish=publish)
