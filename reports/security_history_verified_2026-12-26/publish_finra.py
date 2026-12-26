"""Verify final OTC distribution terms independently and publish a dated crosswalk."""
from check_finra import *
from math import isclose
import re, shutil
FURL="https://otce.finra.org/otce/dailyList"
dates={235455:'2022-05-27',238079:'2022-06-27',241910:'2022-08-05',249466:'2022-11-29',
       250483:'2022-12-12',274477:'2023-12-08',281035:'2024-03-13',286646:'2024-06-20',
       289746:'2024-06-28',295657:'2024-11-15',301511:'2025-03-06',302167:'2025-03-21',
       308384:'2025-06-16',315474:'2025-10-07',328203:'2026-05-15',339533:'2026-12-03'}
assumed={241910,249466,289746,308384,339533}
# FINRA defers to the primary exchange on these notices.
home={235455,274477,286646,295657,301511}
excluded={308864:'Name correction only.',309971:'Change back to the normal ticker, with no change in shares.',
          310883:'Restricted beneficial interest. No independent market price.',
          310879:'Contingent right with no fixed payment.',332183:'Non-transferable contingent right.',
          335709:'Final liquidation. The terminal prints still include apparent redemption value. No continuing security. The cash is flagged without an artificial second payment.',
          340530:'Restricted membership interest. No independent market price.',
          315363:'CUSIP change only. GIA to QTIH 1 for 3 was effective on the October 24 opening.'}
def num(x):return Decimal(str(x))
def same(a,b):
    return isclose(float(a),float(b),rel_tol=1e-10,abs_tol=1e-16)
def verify_actions(leads):
    actions={(r['audit'],r['ex_date']):r for r in read_csv(root/'actions.csv')}
    terms=defaultdict(list)
    for x in read_csv(root/'audited-events.csv'):
        if x['disposition']=='adjust':terms[x['audit'],x['ex_date']].append(x)
    results=[]
    for r in leads:
        if not r['code'].startswith('D'):continue
        i=int(r['id'])
        row=dict(notice=i,source=FURL,issued=r['issued'],ticker=r['old'],successor=r['new'],event=r['reason'],
                finra_ex=r['ex'],record=r['record'],payable=r['pay'],local_path='',applied_date='',
                shares='',usd='',basis='',reference='',decision='')
        results.append(row)
        if str(r['active'])=='0':
            row.update(decision='Cancelled notice. Do not duplicate any replacement event.')
            continue
        if not r['inside']:
            row.update(decision='Outside a continuing price path. No pair of pre-event and post-event quotes.')
            continue
        if i in excluded:
            row.update(decision=excluded[i])
            continue
        if r['reason']=='Ex Rights':
            row.update(decision='Subscription right. Exercise is a separate choice.')
            continue
        d=r['ex'] or dates[i]
        k=r['inside'],d
        shares=Decimal(1)
        if r['stock']:shares+=num(r['stock'])/100
        for split in (r['reverse'],r['forward']):
            if split:
                a,b=split.split(':')
                shares*=num(a)/num(b)
        if r['reverse'] and r['forward'] and shares==1:
            row.update(decision='Reverse and forward legs cancel for continuing holders. Small positions may have received cash.')
            continue
        assert k in actions,(i,k)
        a=actions[k]
        legs=terms[k]
        cash=num(r['gross'] or r['cash'] or '0')
        rule='FINRA ex-date'
        if not r['ex']:
            rule=('Primary exchange' if i in home else 'Inferred from record date' if i in assumed
                  else 'Vendor date consistent with record date')
        why='Confirmed amount or share change.'
        if i==284375:
            cash=num('11.322413')
            assert str(cash) in r['note'] and shares==num('0.1')
            why='Cash distributed per prior share. One remaining share per ten.'
        if i in (278916,281001,281003):
            v=re.search(r'\$([0-9.]+)',r['note'])[1]
            assert abs(num(v)-cash)<num('0.00000006')
            cash=num(v)
            why='Higher precision in the final description.'
        if i in (240629,314878):
            cash*=num('0.25') if i==240629 else 50
            why='Use the dividend amount per pre-split share.'
        if r['gross']:why='Use the gross ADR amount before tax and depositary deductions.'
        if i==240625:why='Split leg. The same-day EFSH dividend is confirmed separately.'
        if i!=240629:assert same(shares,a['shares']),(i,shares,a['shares'])
        if i!=240625 and not same(cash,a['cash_usd']):
            paid=[x for x in legs if x['cash']]
            assert paid and all(x['currency']=='CAD' for x in paid) and same(sum(num(x['cash']) for x in paid),cash),(i,k,cash,a['cash_usd'])
            why='Compare the original CAD amount before USD translation.'
        if a['residual_value']:
            why+=' Cash reinvested at the ex-session closing value of the remaining shares.'
        if i==232777:why='Corrected the dates to the FINRA and issuer terms. Paid $0.28.'
        if i==246612:why='One per 40,000 followed by 100 for one. The remaining basis is one per 400 for continuing shares.'
        assert shares!=1 or cash>0,(i,k)
        row.update(local_path=k[0],applied_date=d,shares=a['shares'] if shares!=1 else '',usd=a['cash_usd'] if cash else '',basis=rule,
                    reference=a['sources'],decision=why)
    assert len({r['notice'] for r in results})==len(results)
    dup=Counter((x['local_path'],x['applied_date']) for x in results if x['applied_date'])
    assert {k:v for k,v in dup.items() if v>1}=={('EFSH','2022-08-03'):2}
    save(root/'otc-review.csv',results)
    print('FINRA dividend and capital changes',Counter(x['basis'] for x in results))
    return results


def transitions(events):
    by_symbol=defaultdict(list)
    for r in events:
        if r['dailyListEventCode']=='SA' and r['oldSymbolCode'] and r['exDate']:
            by_symbol[r['oldSymbolCode']].append(r)
    last={}
    output=[]
    for r in read_csv(root/'markets.csv'):
        key=r['audit'];before=last.get(key)
        last[key]=r
        if r['move']!='listed_to_otc':continue
        assert before['venue']=='stocks' and r['venue']=='otc'
        possible=[t for t in by_symbol[r['ticker']] if before['last_bar']<day(t['exDate'])<=r['first_bar']
                  and not re.search('(?i)postpon|cancel',t['commentText'] or '')]
        dates={day(t['exDate']) for t in possible}
        if len(dates)>1:
            # The later MMVVF announcement corrected the closed January 9
            # session to January 10. See Nasdaq ECA2024-632.
            assert r['ticker']=='MMVVF' and {t['OTCDailyListID'] for t in possible}=={298015,298020}
        selected=max(possible,key=lambda t:(t['dailyListDatetime'],t['OTCDailyListID'])) if dates else None
        output.append(dict(audit=key,former=before['ticker'],last_exchange=before['last_bar'],ticker=r['ticker'],
                start=r['start_date'],first_otc=r['first_bar'],finra_otc=day(selected['exDate']) if selected else '',
                notice=selected['OTCDailyListID'] if selected else '',source=FURL if selected else '',
                candidates='|'.join(sorted(dates))))
    save(root/'otc-transitions.csv',output)
    print('Exchange to OTC transitions',len(output),Counter((bool(x['finra_otc']),x['finra_otc']==x['first_otc']) for x in output))
    return output


def document_links():
    rows=[]
    for r in read_csv(root/'additional-links.csv'):
        if not re.search(r'FINRA [0-9]+',r['why']):continue
        rows.append(dict(notice=re.search(r'FINRA (\d+)',r['why'])[1],source=FURL,old=r['x'],new=r['y'],date=r['right'],
                         status='Integrated',reference=r['proof'],reason=r['why']))
    rows.append(dict(notice='244222',source=FURL,old='LPTV',new='LPTVD',date='2022-09-21',status='Integrated',
                     reference=json.load(open(root/'additional-sources.json'))['fin_lp'],
                     reason='Temporary OTC quote. The exchange code LPTV resumed September 22 per FINRA 244333.'))
    assert len(rows)==19
    excluded=[]
    for r in read_csv(work/'finra-possible.csv'):
        candidate=r['candidate']
        name=r['ticker']
        if r['kind']=='direct':
            if candidate=='SNRE':
                assert name=='SRNEQ'
                why='The named issuer resumed as SRNE. SNRE market observations are Sunrise Communications months later.'
            else:
                assert candidate.endswith('V')
                why='When-issued or temporary pre-issuance contract. Keep the regular security separate.'
        elif name=='BNY' or candidate in ('CTS','SA','SE','CSD','ATI','B','FG','X','RES','GBLP'):
            why='Incidental text match. This code refers to a different issuer, series or service.'
        elif candidate in ('DSTRF','LEAS','PVVLF','SEZNL','HLTC','CBAN'):
            why='Other party, separate units or parallel line. Its quoted life overlaps the existing predecessor or successor.'
        else:
            why='Separate instrument. A share, preferred, right, unit and warrant have different entitlements.'
        prev=r['side']=='previous'
        excluded.append(dict(notice=r['id'],source=FURL,old=candidate if prev else name,
                             new=name if prev else candidate,date=r['ex'],status='Separate',reference='',reason=why))
    save(root/'otc-links.csv',sorted(rows+excluded,key=lambda r:(r['date'],r['notice'])))
    return len(rows),len(excluded)

def publish():
    events,counts=selected()
    results=verify_actions(read_csv(work/'finra-leads.csv'))
    verified=transitions(events)
    assert all(x['notice'] and x['last_exchange']<x['finra_otc']<=x['first_otc'] for x in verified)
    assert len({x['notice'] for x in verified})==len(verified)
    added,unlinked=document_links()
    shutil.copyfile(work/'finra-blocks.csv',root/'otc-blocks.csv')
    blocks=read_csv(root/'otc-blocks.csv')
    cross=json.load(open(root/'additional-sources.json'))
    rows=[r for r in results if r['basis']]
    summary=dict(source=FURL,api=source,from_date=blocks[0]['first'],to_date=blocks[-1]['last'],
        method='Each listed calendar day in the period was read. Counts agree with the reported total for every request. Keep the last version of each dividend and identify cancellations. Match dates and security histories before comparing shares, combined same-date legs, currencies and gross cash.',
        limitations='This is an independent secondary check. Not every non-US payout or settlement is quoted ex in the US market. Capital actions outside a continuing quote history are identified separately. Rights, restricted noncash benefits and terminal payoffs require separate portfolio assumptions.',
        rules={'record_date':cross['record_day'],'otc_transfer':'Matched by symbol with eligibility after the final exchange trade and at or before the first OTC trade.',
               'MMVVF':'298020 corrects 298015. January 9, 2025 was a US market holiday. https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2024-632',
               'WLGSF':'Addition 311674 on August 26, 2025. No FINRA reverse split found through the final date. The previously announced 1 for 250 has not been applied to the OTC data.'},
        blocks=len(blocks),days=sum(int(r['dates']) for r in blocks),published=sum(counts.values()),distinct=len(events),types=counts,
        reviewed_notices=len(results),matched_notices=len(rows),separate_dates=len({(r['local_path'],r['applied_date']) for r in rows}),
        basis=Counter(r['basis'] for r in rows),nonmatching_terms=0,integrated_windows=added,excluded_candidates=unlinked,
        matched_moves=len(verified),before_first_trade=sum(x['finra_otc']<x['first_otc'] for x in verified))
    assert summary['published']==sum(int(b['records']) for b in blocks)
    assert not [r for r in events if active(r) and ('WLGSF' in (r['oldSymbolCode'],r['newSymbolCode'])) and r['dailyListEventCode']!='SA']
    (root/'otc-coverage.json').write_text(json.dumps(summary,indent=2,sort_keys=True)+'\n')

if __name__=='__main__':publish()

