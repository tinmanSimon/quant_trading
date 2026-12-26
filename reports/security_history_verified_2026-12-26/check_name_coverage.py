"""Count actual *live* bars while each of the 2,940 input ticker names was active.

Keep separate the total bars on the selected security and the count under
the requested ticker. Reused names may contribute several ID rows.
"""
from inventory import read_csv,save,json,root,before,Counter,defaultdict,duckdb
from pathlib import Path
from hashlib import sha256

def run():
    names=read_csv(root/'tickers-2940-final.csv')
    old={r['pasted_ticker']:r for r in read_csv(before/'downloads/skipped-254-15m.csv')}
    assert len(names)==2940 and len(old)==254
    assert {r['ticker'] for r in names}=={r['ticker'] for r in read_csv(before/'downloads/massive-downloaded.csv')}
    assert set(old)<={r['ticker'] for r in names}
    by_id={r['security_id']:r for r in read_csv(root/'holdings.csv')}
    links={(r['ticker'],sid) for r in names for sid in r['security_ids'].split(' | ')}
    assert len(links)==3086
    ids={s for t,s in links}
    assert len(ids)==2844
    con=duckdb.connect()
    con.execute("set timezone='UTC'; set threads=5; set memory_limit='4GB';set preserve_insertion_order=false")
    con.execute("""create temp table periods as select security_id as symbol,ticker,start::date as first_day,
           "end"::date as last_day from read_csv(?,all_varchar=true)""",[str(root/'published/security-master.csv')])
    tables={}
    stats={}
    for tf in ('1d','15m','1h','4h'):
        ledger=root/f'live/verification/{tf}-verified.csv'
        assert sha256(ledger.read_bytes()).digest()==sha256((root/f'rebuild/{tf}-verified.csv').read_bytes()).digest()
        feed=[r for r in read_csv(ledger) if r['symbol'] in ids]
        paths=[str(Path('data/processed/dataset=ohlcv/provider=massive')/('symbol='+r['symbol'])/
                        ('timeframe='+tf)/('year='+r['first_utc'][:4])/(r['dataset_id']+'.parquet')) for r in feed]
        day="timestamp::date" if tf!='15m' else """((timestamp AT TIME ZONE 'America/New_York') +
             if(timestamp>=TIMESTAMPTZ '2026-12-07 02:00:00+00',interval '3 hour',interval '0 hour'))::date"""
        q=con.execute(f"""with hist as (select symbol,{day} as trading_day,count(*) as n
                   from read_parquet(?,hive_partitioning=false) group by all)
               select h.symbol,p.ticker,min(trading_day),max(trading_day),sum(n),count(*)
               from hist h left join periods p on h.symbol=p.symbol and trading_day between p.first_day and p.last_day
               group by h.symbol,p.ticker""",[paths])
        m={}
        seen=Counter()
        for sid,ticker,start,end,n,days in q.fetchall():
            assert ticker and (ticker,sid) not in m
            seen[sid]+=n
            m[ticker,sid]=(n,days,str(start),str(end))
        assert dict(seen)=={r['symbol']:int(r['rows']) for r in feed}
        tables[tf]=m
        named=set(m.keys()) & links
        represented={t for t,s in named}
        stats[tf]=dict(distinct_holdings=len(seen),full_history_bars=sum(seen.values()),named_links=len(named),
                names_with_bars=len(represented),bars_under_input_name=sum(m[x][0] for x in named),
                missing=[r['ticker'] for r in names if r['ticker'] not in represented],
                recovered_local=sum(k in represented and v['reason']=='Local name or separated histories' for k,v in old.items()),
                recovered_daily_only=sum(k in represented and v['reason']=='Daily only' for k,v in old.items()))
        print(tf,stats[tf],flush=True)

    per_id=[]
    per_ticker=[]
    for r in names:
        key=r['ticker']
        held=r['security_ids'].split(' | ')
        out=dict(ticker=key,previous_15m_skip=old.get(key,{}).get('reason',''),holdings=len(held),path=r['path'],
                 security_ids=r['security_ids'])
        for tf,t in tables.items():
            out[tf+'_bars_under_name']=sum(t.get((key,sid),(0,))[0] for sid in held)
            out[tf+'_bars_full_histories']=sum(int(by_id[sid][tf+'_rows']) for sid in held)
        per_ticker.append(out)
        for sid in held:
            hist=by_id[sid]
            line=dict(ticker=key,security_id=sid,path=hist['path'],review_key=hist['audit'])
            for tf,t in tables.items():
                for label,value in zip(('bars_under_name','dates_under_name','first','last'),t.get((key,sid),(0,0,'',''))):
                    line[tf+'_'+label]=value
                line[tf+'_bars_full_history']=hist[tf+'_rows']
            per_id.append(line)
    assert stats['1d']['names_with_bars']==2940
    for tf in ('15m','1h','4h'):
        assert stats[tf]['missing']==['AEBIV'] and stats[tf]['named_links']==3085
        assert stats[tf]['recovered_local']==171 and stats[tf]['recovered_daily_only']==82
    assert len(per_id)==3086 and len(per_ticker)==2940
    usable=[r['ticker'] for r in per_ticker if r['15m_bars_under_name']]
    assert len(usable)==len(set(usable))==2939
    (root/'downloaded-tickers-15m.txt').write_text(', '.join(usable)+'\n')
    save(root/'bars-by-name-and-id.csv',per_id)
    save(root/'bars-by-name.csv',per_ticker)
    save(root/'previously-skipped-254.csv',[r for r in per_ticker if r['ticker'] in old])
    (root/'name-coverage.json').write_text(json.dumps(stats,indent=2)+'\n')

if __name__=='__main__':run()
