"""Cross-check event leads with dated symbol assignments, including days that changed identifiers."""
from inventory import *
from datetime import datetime, timedelta
import re
def run():
    base=work.parent/'security-history-final-2026-12-26'
    all_news={p.stem:json.loads(p.read_text()) for p in (base/'alerts-index').glob('*.json')}
    direct={p.stem[:8]+str(int(p.stem[8:])) for p in (base/'eca').glob('*.txt')}
    names=defaultdict(list)
    paths=defaultdict(list)
    acts=defaultdict(list)
    for r in read_csv(work/'timeline.csv'):
        names[r['ticker']].append(r)
        paths[r['audit']].append(r)
    for r in read_csv(work/'actions.csv'):
        acts[r['audit']].append(r)
    rows=[]
    for ref,info in sorted(all_news.items(),key=lambda z:(z[0][3:7],int(z[0][8:]))):
        if info.get('state')!='checked':continue
        dates={datetime.strptime(d,'%B %d, %Y').date() for d in info['dates']}
        head=[s for s in info['headline_symbols'] if len(s)>1 and s not in ('LLC','INC','ADS','ADR')]
        short=[s for s in info['headline_symbols'] if len(s)==1]
        one_only=not head and bool(short)
        nameset=set(head or short)
        typed=[field for field in ('split','transfer','dividend','demerger','other') if info[field]]
        near={}
        for ticker in nameset:
            for t in names[ticker]:
                days=[d for d in dates if date.fromisoformat(t['first'])-timedelta(days=10)<=d<=date.fromisoformat(t['last'])+timedelta(days=10)]
                if days:
                    near[t['audit']]=t
        found=[]
        share_changes=[]
        cash_terms=[]
        priced=[]
        for k,r in near.items():
            for a in acts[k]:
                d=date.fromisoformat(a['ex_date'])
                # Bulletin dates include publication and completion. Require a
                # close date match before counting an event as a possible hit.
                if not any(abs((d-b).days)<=4 for b in dates):continue
                if float(a['shares'])!=1:share_changes.append((k,d,float(a['shares'])))
                if float(a['cash_usd'])>0:cash_terms.append((k,d,float(a['cash_usd'])))
                if float(a['distribution_usd'])>0:priced.append((k,d,float(a['distribution_usd'])))
                found.append(a)
        lineages=[]
        still_quoted=[]
        ended=[]
        for k,t in near.items():
            begin,end=paths[k][0]['first'],paths[k][-1]['last']
            if min(dates).isoformat()<end and end>(max(dates)+timedelta(days=12)).isoformat() or end=='2026-12-24':
                still_quoted.append(k)
            else:ended.append(k)
            for x in paths[k][1:]:
                if any(abs((date.fromisoformat(x['first'])-d).days)<=4 for d in dates):
                    lineages.append(k)
        def fmt(values):return '|'.join(f'{k} {d} {v:.10g}' for k,d,v in sorted(values))
        def join(values):return '|'.join(sorted(set(values)))
        rows.append(dict(ref=ref,source='https://www.nasdaqtrader.com/TraderNews.aspx?id='+ref,in_prior_sources=ref in direct,
            tickers=join(nameset),matching=join(near),symbols=join(info['symbols']),through=join(still_quoted),ended=join(ended),handoff=join(lineages),
            lead=join(typed),dates=join([str(d) for d in dates]),amounts=join([s.rstrip(',.') for s in info['amounts'] if s!='13' or 'NDAQ' not in info['symbols']]),
            notices_ratio=join(info['ratios']),shares=fmt(share_changes),cash=fmt(cash_terms),priced=fmt(priced)))
    save(work/'eca-leads.csv',rows)
    issues=[r for r in rows if (
        'dividend' in r['lead'] or 'demerger' in r['lead']
        or r['through'] and ('other' in r['lead'] or r['notices_ratio'] and not r['shares']
            or 'split' in r['lead'] and not r['shares'] or r['amounts'] and not r['shares']))]
    save(work/'eca-priority.csv',issues)
    print('Terms read',len(rows),'unavailable',len(all_news)-len(rows),'direct',len(direct),'price path candidates',len(issues),
          'dividends',len([r for r in issues if 'dividend' in r['lead']]),'split leads',len([r for r in issues if 'split' in r['lead'] and not r['shares']]))
    return all_news, rows, issues

ADDITIONAL={
    "ECA2022-14": "https://www.btcs.com/wp-content/uploads/2023/01/IRS-Form-8937-Bividend-2022.pdf#page=1",
    "ECA2022-165": "https://www.sec.gov/Archives/edgar/data/25743/000119312522192325/d324523dex99a5e.htm",
    "ECA2022-396": "https://www.sec.gov/Archives/edgar/data/1828096/000119312522277024/d400294dex991.htm",
    "ECA2022-113": "https://www.sec.gov/Archives/edgar/data/1802450/000110465922063660/tm2216266d1_ex99-1.htm",
    "ECA2022-106": "https://www.sec.gov/Archives/edgar/data/912958/000162828023005401/tigo-20221231.htm",
    "ECA2023-592": "https://www.sec.gov/Archives/edgar/data/1905511/000149315223037778/form6-k.htm",
    "ECA2023-774": "https://www.sec.gov/Archives/edgar/data/1814067/000121390023095919/ea190137ex99-1_lixiang.htm",
    "ECA2024-1": "https://www.sec.gov/Archives/edgar/data/1635077/000168316825002351/aclarion_i10k-123124.htm",
    "ECA2024-4": "https://www.sec.gov/Archives/edgar/data/1624326/000149315224006906/form8-k.htm",
    "ECA2024-631": "https://www.sec.gov/Archives/edgar/data/1951067/000119312525000645/d883835d424b3.htm",
    "ECA2025-4": "https://www.sec.gov/Archives/edgar/data/908311/000090831125000004/cmct-20250106.htm",
    "ECA2025-171": "https://www.sec.gov/Archives/edgar/data/2020737/000149315226013844/form10-k.htm",
    "ECA2025-717": "https://www.sec.gov/Archives/edgar/data/1928581/000149315225029159/ex99-2.htm",
    "ECA2024-591": "https://infomemo.theocc.com/infomemos?number=55640#page=1",
}

def publish(stats,rows,issues):
    limits={2026:999,2025:732,2024:640,2023:782,2022:501}
    expected={f'ECA{year}-{i}' for year,high in limits.items() for i in range(1,high+1)}
    assert expected==set(stats),(sorted(expected-set(stats)),set(stats)-expected)
    checked={r['ref'] for r in rows}
    notes=json.loads((work/'notice-verdicts.json').read_text())
    assert not set(notes)-checked
    selected={r['ref'] for r in issues} | set(notes)
    missing=selected-set(notes)
    review=[]
    for row in rows:
        key=row['ref']
        if key not in selected:continue
        if key in missing:
            assert row['dates'] and row['dates'][:10]>'2026-12-24',(row['ref'],row['tickers'],row['dates'])
            notes[key]='After the final December 24 session.'
        target=dict(ref=key,source=row['source'],additional_source=ADDITIONAL.get(key,''),
                    decision=notes[key],headline_matches=row['tickers'],notice_dates=row['dates'],
                    possible_paths=row['matching'],nearby_transitions=row['handoff'],nearby_shares=row['shares'],
                    nearby_gross_cash=row['cash'],nearby_distributions=row['priced'])
        review.append(target)
    assert len(review)==len(selected)
    save(root/'notice-review.csv',review)
    check=dict(
        authority='https://www.nasdaqtrader.com/Trader.aspx?id=TraderNews',
        series='Nasdaq Equity Corporate Actions Alert',
        approach='Searched each year from 1 through its stated upper bound. Extracted dates, candidate symbols and event words. Checked leads against saved histories. This is supplementary evidence and does not establish exhaustive coverage of Nasdaq or other exchanges.',
        selection='Review all flagged dividends and distributions. For continuing price histories, also review alerts for possible non-redemption terms, contingent payments, or ratios, split terms and dollar amounts without a nearby share change. Additional cases include merger terms and alerts with terminal trades.',
        caution='Matching uses headline tokens, symbol ranges within 10 days, and existing events within four days of any bulletin date. Nearby entries can be unrelated. Use the reviewed decision, dated ledger and source terms for actual adjustments.',
        through='2026-12-24',
        upper_bounds=limits,
        searched=len(expected),parsed=len(checked),listed=len(review),future_only=len(missing),
        no_identifiable_bulletin=sorted(expected-checked))
    (root/'notice-coverage.json').write_text(json.dumps(check,sort_keys=True,indent=2)+'\n')
    print('Reviewed',len(review),'including',len(missing),'outside the date range')

if __name__=='__main__':
    import sys
    result=run()
    if '--publish' in sys.argv:publish(*result)

