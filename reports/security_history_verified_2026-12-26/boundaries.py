"""Audit every change of ticker for adjusted opening and closing discontinuities."""
from inventory import *
from math import prod
from collections import defaultdict

def run():
    con=duckdb.connect()
    con.execute("set threads=5; set memory_limit='5GB'")
    snapshot=json.loads((root/'published/published.json').read_text())['snapshot']
    data=json.loads((build_data/'corporate_actions'/f'{snapshot}.json').read_text())['snapshot']
    actions=defaultdict(list)
    for x in data['events']:
        actions[x['security_id']].append(x)
    sources={
    "TENK": "https://www.sec.gov/Archives/edgar/data/1851484/000149315224026883/forms-4a.htm",
    "NOVV": "https://www.sec.gov/Archives/edgar/data/1983324/000149315223036606/formf-4a.htm",
    "BHST": "https://bioharvest.com/bioharvest-sciences-inc-announces-completion-of-consolidation/",
    "LYT": "https://www.sec.gov/Archives/edgar/data/1816319/000121390025091894/ea025884601ex99-1_lytus.htm",
    "SLSN": "https://www.sec.gov/Archives/edgar/data/883107/000199937125007401/slsn-8k_060625.htm",
    "SEV_2023": "https://www.sec.gov/Archives/edgar/data/1840416/000117184325000135/exh_991.htm",
    "APXI": "https://www.sec.gov/Archives/edgar/data/2013873/000121390025061545/ea0226094-07.htm",
    "TRCA": "https://www.sec.gov/Archives/edgar/data/1960208/000114036123052639/ef20014019_20-f.htm",
    "PBTS": "https://www.otcfilingwatch.com/filing/finra-337188"
}
    table=con.execute("""with t as(
     select audit,symbol as security_id,lag(ticker) over w previous_ticker,ticker,
       lag(market) over w prior_venue,market,lag(day) over w prior_day,day,lag(close) over w previous_close,
       open,close,s first_regular_slot,n regular_bars,volume
     from read_parquet(?) window w as(partition by audit order by day))
    select *,day-prior_day as days_since_close,open/previous_close-1 open_change,close/previous_close-1 close_change
      from t where ticker!=previous_ticker
      order by greatest(open/previous_close,previous_close/open) desc""",[str(work/'native_comparison.parquet')])
    fields=[r[0] for r in table.description]
    handoffs=[]
    for row in table.fetchall():
        x=dict(zip(fields,row))
        a=[z for z in actions[x['security_id']] if str(x['prior_day'])<z['effective_at'][:10]<=str(x['day'])]
        x.update(events=' | '.join(z['event_type'] for z in a),date_of_event=' | '.join(z['effective_at'][:10] for z in a),
                 share_factor=prod(z['share_ratio'] or 1 for z in a),
                 price_factor=prod(z['price_factor'] or 1 for z in a),
                 **{'over_twofold':(x['open_change']>1+1e-10 or x['open_change']<-.5-1e-10),
                 'additional_reference':sources.get(x['audit'],'') if abs(x['open_change'])>.5 else ''})
        handoffs.append(x)
    expected=read_csv(root/'history-audit.csv')
    assert len(handoffs)==sum(int(x['ticker_changes']) for x in expected)
    assert len({r['security_id'] for r in handoffs})==sum(int(x['ticker_changes'])>0 for x in expected)
    save(root/'rename-boundaries.csv',handoffs)
    def stat(cond):
        h=[x for x in handoffs if cond(x)]
        return dict(total=len(h),over_twofold=sum(x['over_twofold'] for x in h),
                    with_actions=sum(x['price_factor']!=1 for x in h),
                    with_share_changes=sum(x['share_factor']!=1 for x in h),
                    no_regular_slot=sum(x['first_regular_slot'] is None for x in h))
    result=dict(all=stat(lambda r:True),both_listed=stat(lambda x:x['market']==x['prior_venue']=='stocks'),
                either_OTC=stat(lambda x:'otc' in (x['market'],x['prior_venue'])))
    print(result)
    (root/'rename-summary.json').write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':run()
