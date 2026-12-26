"""Close the evidence review before assigning the permanent security identifiers.

All interval ends in this audit are inclusive US session dates. An audit key
identifies a proposed continuous path within this extract only.
"""
from inventory import *
from pathlib import Path
from decimal import Decimal
import hashlib,shutil

def unique(values):
    return ' | '.join(dict.fromkeys(str(x) for x in values if x))
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
def audit():
    names=read_csv(work/'checked-names.csv')
    inputs={r['ticker']:r for r in read_csv(before/'downloads/massive-downloaded.csv')}
    assert len(inputs)==2940==len(names)
    assert set(inputs)=={r['ticker'] for r in names}==symbols(before/'downloads/massive-downloaded.txt')
    timetable=read_csv(work/'timeline.csv')
    by=defaultdict(list)
    for r in timetable:by[r['audit']].append(r)
    phases=defaultdict(list)
    for r in read_csv(work/'venue-periods.csv'):
        path=phases[r['audit']]
        phase=by[r['audit']][int(r['pos'])-1]
        assert phase['ticker']==r['ticker'] and phase['first']<=r['start_date']<=r['end_date']<=phase['last']
        assert not path or path[-1]['end_date']<r['start_date']
        assert r['venue'] in ('otc','stocks') and int(r['daily_bars'])+int(r['minutes_only'])>0
        r['move']=''
        r['effective']=''
        r['evidence']=''
        previous=path[-1] if path else None
        if previous and previous['venue']!=r['venue']:
            if r['venue']=='otc':
                r['move']='listed_to_otc'
                reported=[d for t in by[r['audit']] for d in t['delisting_records'].split('|') if previous['end_date']<d<=r['start_date']]
                r['effective']=min(reported) if reported else r['start_date']
                r['evidence']='reported' if reported else 'first OTC session after listed trading'
            else:
                r['move']='otc_to_listed'
                r['effective']=r['start_date']
                r['evidence']='first listed session after OTC trading'
        elif previous and previous['ticker']!=r['ticker']:
            r['move']='ticker_change'
            r['effective']=r['start_date']
            r['evidence']='next ticker interval'
        path.append(r)
    assert set(by)==set(phases)
    all_venues=[row for seq in phases.values() for row in seq]
    save(root/'markets.csv',all_venues)
    act=defaultdict(list)
    for r in read_csv(work/'actions.csv'):
        a=r['audit'];assert a in by
        assert by[a][0]['first']<=r['prior_date']<r['ex_date']<=r['day']<=by[a][-1]['last']
        assert 0<Decimal(r['cash_factor'])<=1 and Decimal(r['shares'])>0
        act[a].append(r)
    counts=defaultdict(Counter)
    for r in read_csv(work/'day-counts.csv'):
        counts[r['audit']].update({k:int(float(r[k] or 0)) for k in ('daily_days','bars','intraday_days','no_minutes','no_daily')})
    assert set(counts)==set(by)
    assert all(cnt['daily_days']>0 for cnt in counts.values())
    actions=read_csv(work/'audited-events.csv')
    invalid=Counter()
    by_ticker=defaultdict(list)
    for r in timetable:by_ticker[r['ticker']].append(r)
    for r in read_csv(root/'invalid-intraday.csv'):
        l=[x['audit'] for x in by_ticker[r['symbol']] if x['first']<=r['d']<=x['last']]
        assert len(l)<=1
        if l:invalid[l[0]]+=1
    details={}
    for k,history in by.items():
        p=phases[k]
        assert [x['pos'] for x in p if not x['pos'].isdigit()]==[]
        for row in history:
            v=[x for x in p if x['pos']==row['n']]
            assert v[0]['start_date']==row['first'] and v[-1]['end_date']==row['last'],row
        exits=[r['effective'] for r in p if r['move']=='listed_to_otc']
        returns=[r['effective'] for r in p if r['move']=='otc_to_listed']
        final=history[-1]
        terminal=[d for d in final['delisting_records'].split('|') if d and d>final['last']]
        c=counts[k]
        days=sum(int(t['daily_bars']) for t in p)
        assert days==c['daily_days'] and sum(int(t['minutes_only']) for t in p)==c['no_daily']
        tickers=[r['ticker'] for r in history]
        splits=sum(Decimal(a['shares'])!=1 for a in act[k])
        dividends=sum(Decimal(a['cash_usd'])>0 for a in act[k])
        otc=[r for r in p if r['venue']=='otc']
        details[k]=dict(audit=k,path=' > '.join(tickers),first=history[0]['first'],last=history[-1]['last'],
            first_name=history[0]['first_name'],last_name=history[-1]['last_name'],local_inputs=unique(h['local'] for h in history),
            ticker_changes=sum(a!=b for a,b in zip(tickers,tickers[1:])),shares=splits,cash=dividends,
            **dict(c),invalid_minutes=invalid[k],otc_days=sum(int(r['daily_bars']) for r in otc),
            first_otc=otc[0]['start_date'] if otc else '',left_exchange=unique(exits),listed_after_otc=unique(returns),
            final_reported_end=unique(terminal),last_market=p[-1]['venue'])
    save(root/'history-audit.csv',[v for k,v in sorted(details.items())])
    output=[]
    for r in names:
        u=inputs[r['ticker']]
        keys=r['audit'].split(' | ')
        holdings=[details[k] for k in keys]
        assert len(keys)==int(r['paths'])==len(set(keys))
        reasons=[]
        if int(r['multiple_issues']):reasons.append('Separate issues using the same ticker')
        if int(r['linked']):reasons.append('Linked dated ticker intervals')
        if not reasons:reasons.append('Single issue with no documented ticker continuation in this universe')
        if any(h['otc_days'] for h in holdings):reasons.append('OTC retained')
        if any(not h['bars'] for h in holdings):reasons.append('Daily only for at least one issue')
        e=dict(ticker=r['ticker'],decision='. '.join(reasons)+'.',first_time_massive=u['first_time_massive'],
            downloaded_15m=u['downloaded_15m'],**{s:v for s,v in r.items() if s!='ticker'})
        for k in ('shares','cash','daily_days','bars','no_minutes','no_daily','invalid_minutes','otc_days'):
            e['path_'+k]=sum(h[k] for h in holdings)
        for k in ('first_otc','left_exchange','listed_after_otc','final_reported_end'):
            e[k]=unique(h[k] for h in holdings)
        output.append(e)
    save(root/'tickers-2940.csv',output)
    # Persist the evidence and provenance for decisions independently of any later ID assignment.
    files=['timeline.csv','link-decisions.csv','audited-events.csv','actions.csv','remaining.csv','native.csv','missing-daily.csv',
           'day-counts.csv','ecb.csv','sparse-dates.csv','overlaps.csv']
    for name in files:shutil.copyfile(work/name,root/name)
    rows=read_csv(root/'history-audit.csv')
    scope={t['audit'] for t in timetable if t['downloaded']=='1'}
    first=Counter(r['disposition'] for r in actions)
    support=Counter(r['move'] for r in all_venues if r['move'])
    stats=dict(inputs=len(output),reused_downloaded=sum(int(t['multiple_issues']) for t in names),linked_downloaded=sum(int(t['linked']) for t in names),
          download_paths=len(scope),all_paths=len(rows),all_windows=len(timetable),symbols=len(by_ticker),
          reused_across_all=sum(len({r['audit'] for r in rr})>1 for rr in by_ticker.values()),
          multi_ticker_paths=sum(int(t['ticker_changes'])>0 for t in rows),otc_paths=sum(bool(t['first_otc']) for t in rows),
          changes=support,records=first,unavailable_15m=[t['audit'] for t in rows if int(t['bars'])==0])
    for name in ('shares','cash','daily_days','bars','no_minutes','no_daily','invalid_minutes','otc_days'):
        stats[name]=sum(int(r[name]) for r in rows)
    if (root/'id-corrections.csv').exists():
        files.extend(['id-corrections.csv','additional-links.csv','additional-sources.json',
                      'distribution-sources.json','priced-distributions.csv','distribution-scope.csv',
                      'split-crosscheck.csv','payout-review.csv','excluded-links.csv','temporary-tickers.csv'])
        marks={(e['audit'],e['ex_date']):Decimal(e['distribution_usd']) for ee in act.values()
               for e in ee if Decimal(e['distribution_usd'])>0}
        assert marks=={(e['audit'],e['ex_date']):Decimal(e['value_usd']) for e in read_csv(root/'priced-distributions.csv')}
        stats['in_kind']=len(marks)
    for extra in ('additional-entitlements.csv','action-corrections.csv','notice-review.csv','notice-coverage.json',
                  'otc-review.csv','otc-coverage.json','otc-links.csv','otc-transitions.csv','otc-blocks.csv'):
        if (root/extra).exists():files.append(extra)
    stats['sha256']={name:digest(root/name) for name in files+['tickers-2940.csv','history-audit.csv','markets.csv','sources.json','invalid-intraday.csv']}
    (root/'audit-summary.json').write_text(json.dumps(stats,indent=2,sort_keys=True)+'\n')
    print({k:v for k,v in stats.items() if k!='sha256'})
if __name__=='__main__':audit()
