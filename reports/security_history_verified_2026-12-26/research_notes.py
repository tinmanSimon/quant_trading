"""Make one row per permanent ID, with a second file for specific event dates."""
from inventory import read_csv, root, json, save, defaultdict, Counter
from pathlib import Path


def build():
    holdings=read_csv(root/'published/histories.csv')
    by_key={r['audit']:r for r in holdings}
    labels=defaultdict(list)
    inputs=read_csv(root/'tickers-2940-final.csv')
    for row in inputs:
        for sid in row['security_ids'].split(' | '):
            labels[sid].append(row['ticker'])
    assert len(inputs)==2940 and len(labels)==2844
    (root/'downloaded-tickers.txt').write_text(', '.join(r['ticker'] for r in inputs)+'\n')
    assert set(r['ticker'] for r in inputs)==set(
        r['ticker'] for r in read_csv(root.parent/'massive_combined_2026-12-25/downloads/massive-downloaded.csv'))
    by_tf={}
    for tf in ('1d','15m'):
        available={r['symbol'] for r in read_csv(root/f'rebuild/{tf}-verified.csv')}
        chosen=sorted(set(labels).intersection(available))
        by_tf[tf]=len(chosen)
        (root/f'downloaded-ids-{tf}.txt').write_text(', '.join(chosen)+'\n')
    assert by_tf=={'1d':2844,'15m':2843}
    flags=[]
    def flag(a,day,kind,note,file,source):
        flags.append(dict(audit=a,security_id=by_key[a]['security_id'],path=by_key[a]['path'],
                          date=day,issue=kind,interpretation=note,report=file,source=source))
    for r in read_csv(root/'otc-review.csv'):
        if r['basis']=='Inferred from record date':
            flag(r['local_path'],r['applied_date'],'Estimated OTC ex-date',
                 'Check the record and settlement dates. FINRA notice '+r['notice']+'.','otc-review.csv',r['source'])
    for r in read_csv(root/'priced-distributions.csv'):
        if r['method']=='regular open reinvestment':
            flag(r['audit'],r['ex_date'],'Opening valuation',
                 'Uses regular opening prices for the parent and '+r['child']+'. Retrospective before the prints.',
                 'priced-distributions.csv',r['source'])
        if r['audit']=='EU' and r['child']=='VUECF':
            flag(r['audit'],r['ex_date'],'Estimated date and restricted shares',r['note'],
                 'priced-distributions.csv',r['source'])
    for r in read_csv(root/'actions.csv'):
        if r['residual_value']:
            flag(r['audit'],r['ex_date'],'Closing valuation',
                 'Liquidation with surviving shares. Earlier decisions during this session can reflect the closing valuation.',
                 'actions.csv',r['sources'])
    for r in read_csv(root/'audited-events.csv'):
        if r['disposition']=='disclose':
            flag(r['audit'],r['ex_date'],'Disclosure only',r['notes'],'audited-events.csv',r['source'])
    for r in read_csv(root/'suspended-prints.csv'):
        flag(r['audit'],r['timestamp'][:10],'Suspended print',
             'The original print remains in the raw evidence but was filtered out of the processed bars.',
             'suspended-prints.csv',r['source'])
    for r in read_csv(root/'daily-vs-grouped-final.csv'):
        if float(r['open_amount']) or float(r['close_amount']):
            note=('Combined OTC and exchange trading day. Native daily close retained.' if r['ticker']=='CETY'
                  else 'Minor difference in price precision. Native open retained.')
            flag(r['audit'],r['d'],'Cross-source difference',note,'daily-vs-grouped-final.csv','')
    for r in read_csv(root/'vendor-revisions.csv'):
        from ast import literal_eval
        before,after=literal_eval(r['before']),literal_eval(r['after'])
        changed=[f'{field} from {a} to {b}' for field,a,b in zip(
            ('open','high','low','close','volume'),before,after) if a!=b]
        flag(r['audit'],r['timestamp'][:10],'Vendor revision','Daily '+', '.join(changed)+'.',
             'vendor-revisions.csv','')
    for r in read_csv(root/'continuity-checks.csv'):
        if r['timeframe']=='1d':
            day=r['warning'].split('warning on ')[-1][:10]
            flag(r['audit'],day,'Large move at verified ratio',
                 'Review prior close and first print alongside the published terms.','continuity-checks.csv',r['reference'])
    for h in holdings:
        if h['bars']=='0':
            flag(h['audit'],h['first'],'Daily only',h['daily_days']+' daily bars without usable intraday bars.',
                 'history-audit.csv','')
    categories=Counter(r['issue'] for r in flags)
    assert categories=={'Daily only':3,'Large move at verified ratio':5,'Disclosure only':72,
                       'Estimated OTC ex-date':5,'Opening valuation':11,'Closing valuation':9,
                       'Estimated date and restricted shares':1,'Suspended print':1,'Cross-source difference':4,
                       'Vendor revision':329}
    save(root/'review-dates.csv',sorted(flags,key=lambda r:(r['audit'],r['date'],r['issue'])))
    notes=defaultdict(Counter)
    for r in flags:notes[r['audit']][r['issue']]+=1
    feeds={r['security_id']:r for r in read_csv(root/'feed-coverage.csv')}
    listing={r['security_id']:r for r in read_csv(root/'listing-summary.csv')}
    gaps=Counter(r['symbol'] for r in read_csv(root/'session-price-differences.csv'))
    quality={r['security_id']:r for r in read_csv(root/'session-quality.csv')}
    assert len(feeds)==len(holdings)==len(listing)==8087 and len(quality)==8084
    catalog=[]
    for h in holdings:
        sid=h['security_id']
        key=h['audit']
        f=feeds[sid]
        q=quality.get(sid,{})
        l=listing[sid]
        assert l['audit']==f['audit']==key and (not q or q['audit']==key)
        row=dict(audit=key,security_id=sid,path=h['path'],downloaded_tickers=' | '.join(labels.get(sid,())),
                 first_trade=l['first_trade'],last_trade=l['last_trade'],last_market=h['last_market'],
                 vendor_delistings=l['vendor_delistings'],exchange_suspensions=l['exchange_suspensions'],
                 finra_otc_dates=l['finra_otc_dates'],first_otc_trades=l['first_otc_trades'],
                 listed_again=l['listed_again'],terminal_vendor_date=l['terminal_vendor_date'],
                 otc_days=h['otc_days'],ticker_changes=h['ticker_changes'],
                 share_changes=f['shares'],cash_dates=f['cash'],in_kind=f['other_distributions'],
                 review_notes=' | '.join(f'{k} ({v})' for k,v in sorted(notes.get(key,{}).items())),
                 zero_price_quarters_excluded=h['invalid_minutes'],suspended_quarters_excluded=f['excluded_suspended_bars'],
                 daily_dates_without_15m=h['no_minutes'],intraday_dates_without_daily=h['no_daily'],
                 daily_vs_regular_gap_over_5pct=gaps[sid],
                 **{t+'_rows':f[t+'_rows'] for t in ('1d','15m','1h','4h')},
                 regular_sessions=q.get('with_quotes',''),full_regular_sessions=q.get('complete_sessions',''),
                 partial_1h=q.get('one_hour_partial',''),partial_4h=q.get('four_hour_partial',''))
        catalog.append(row)
    save(root/'holdings.csv',catalog)
    result=dict(holdings=len(catalog),downloaded_inputs=len(inputs),links=sum(len(x) for x in labels.values()),
                resolved=by_tf,dates=len(flags),issues=categories,histories_with_notes=len(notes))
    print(result,flush=True)
    (root/'research-notes.json').write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':build()
