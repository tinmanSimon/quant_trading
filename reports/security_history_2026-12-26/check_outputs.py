"""Reconcile each exact SID and time grid with saved build receipts and warnings."""
from inventory import build_data, read_csv, save, root
from collections import Counter, defaultdict
from datetime import date
import json,re,hashlib
from pathlib import Path
from dashboard.components.security_histories import alias_selection
from data_pipeline.security_master import load_master

SOURCE={
    "GIA":"https://www.sec.gov/Archives/edgar/data/1844505/000162828025046240/ex991qtirelistingreversest.htm",
    "SMIH":"https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-162",
    "XPOA":"https://www.sec.gov/Archives/edgar/data/1907982/000190798224000040/qbts-20221231.htm",
    "MCVT_2025":"https://www.sec.gov/Archives/edgar/data/1425355/000110465922089262/tm2223211d1_ex99-1.htm",
}
if (root/'additional-sources.json').is_file():
    SOURCE['TRCA']=json.loads((root/'additional-sources.json').read_text())['tract']
def verify():
    out=root/'rebuild'
    run=json.loads((out/'summary.json').read_text())
    pub=json.loads((root/'published/published.json').read_text())
    master=load_master(build_data,pub['master'])
    prices=json.loads((out/'price-validation.json').read_text())
    originals=json.loads((root/'preservation-after.json').read_text())
    assert originals==json.loads((root/'preservation-before.json').read_text())
    assert originals['catalog_changes']==originals['file_changes']==0
    assert prices['passed'] and not prices['failures']
    assert prices['snapshot']==run['snapshot']==pub['snapshot']
    names=read_csv(root/'published/tickers-2940-with-ids.csv')
    histories={r['security_id']:r for r in read_csv(root/'published/histories.csv')}
    assert set(histories)==set(master.by_id)
    all_names=set()
    for r in names:
        actual=set(master.matching(r['ticker']))
        assert actual==set(r['security_ids'].split(' | ')),r['ticker']
        all_names.update(actual)
    assert len(names)==2940 and len(all_names)==json.loads((root/'audit-summary.json').read_text())['download_paths']
    feed_inputs={(r['security_id'],r['tf']):r for r in read_csv(root/'published/inputs.csv')}
    grid={r['symbol']:r for r in read_csv(root/'expected-grid.csv')}
    exclusions=Counter()
    if (root/'suspended-prints.csv').is_file():
        exclusions.update(r['symbol'] for r in read_csv(root/'suspended-prints.csv'))
    marked=Counter(r['audit'] for r in read_csv(root/'actions.csv') if float(r.get('distribution_usd') or 0)>0)
    uncovered=defaultdict(list)
    for r in read_csv(root/'audited-events.csv'):
        if r['disposition']=='disclose':uncovered[r['audit']].append(r)
    result=dict(snapshot=run['snapshot'],security_master=pub['master'],periods=len(master.listings),
                names=len(names),downloaded_histories=len(all_names),histories=len(histories),
                daily_only=[v['audit'] for k,v in histories.items() if k not in grid],
                elapsed=prices['seconds'],files=0,rows=0,feeds={})
    adjustments=set()
    warnings=[]
    coverage={sid:dict(security_id=sid,audit=h['audit'],path=h['path'],download=int(sid in all_names),
                     price_first=h['first'],price_last=h['last'],shares=h['shares'],cash=h['cash'],
                     other_distributions=marked[h['audit']],excluded_suspended_bars=exclusions[sid],
                     reported_actions=len(uncovered.get(h['audit'], ()))) for sid,h in histories.items()}
    for tf in ('1d','15m','1h','4h'):
        meta=run['feeds'][tf]
        native='1d' if tf=='1d' else '15m'
        expected=histories if tf=='1d' else grid
        count={'1d':'daily_days','15m':'all_bars','1h':'one_hour','4h':'four_hours'}[tf]
        verified=read_csv(out/f'{tf}-verified.csv')
        report=json.loads(Path(meta['report_path']).read_text())
        assert not report['stopped'] and not meta['failed'] and not meta['invalid']
        assert meta['saved']+meta['reused']==meta['verified']==meta['requested']==len(verified)==len(expected)
        assert meta['rows']==prices['feeds'][tf]['rows'] and not prices['feeds'][tf]['not_saved']
        assert report['snapshot_checksums']==[pub['snapshot']]
        assert prices['feeds'][tf]['pipeline_id']==report['pipeline_id']==meta['pipeline_id']
        assert prices['feeds'][tf]['tickers']==len(verified)==len(set(r['dataset_id'] for r in verified))
        assert not json.loads((out/f'{tf}-failures.json').read_text())
        assert not json.loads((out/f'{tf}-invalid.json').read_text())
        by={r['symbol']:r for r in report['results']}
        assert set(by)==set(expected)=={r['symbol'] for r in verified}
        assert sum(int(x['rows']) for x in verified)==meta['rows']
        selected,missing,reused,incomplete=alias_selection(master,[r['ticker'] for r in names],expected)
        assert set(selected)==set(expected)&all_names
        assert set(missing)=={r['ticker'] for r in names if set(master.matching(r['ticker'])).isdisjoint(expected)}
        types=Counter()
        gaps=Counter()
        split=set()
        for row in coverage.values():
            row[tf+'_rows']=0
            if tf in ('1h','4h'):
                row[tf+'_full_calendar_unobserved_15m']=0
                row[tf+'_full_calendar_empty_intervals']=0
                row[tf+'_partial_intervals']=0
        for line in verified:
            sid=line['symbol']
            hist=histories[sid]
            fills=coverage[sid]
            item=by[sid]
            key=hist['audit']
            parent=feed_inputs[sid,native]
            assert line['parent_ids']==parent['raw_id']
            assert item['input_rows']==int(parent['rows'])
            assert item['dataset_id']==line['dataset_id']
            withheld=exclusions[sid] if tf=='15m' else 0
            assert int(line['rows'])==int(expected[sid][count])-withheld==item['rows'],(tf,key)
            fills[tf+'_rows']=item['rows']
            contract=json.loads(item['adjustment_json'])
            adjustments.add(item['adjustment_json'])
            assert contract['security_master']==pub['master'] and contract['snapshot_checksum']==pub['snapshot']
            assert contract['basis']=='split_and_cash_dividend_adjusted'
            outside=0
            removed=0
            for message in item['warnings']:
                if 'during SEC trading suspension' in message:
                    removed+=int(re.search(r'^Excluded (\d+) 15m bar',message)[1])
                    types['suspension_exclusions']+=1
                elif message.startswith('Excluded '):
                    outside=int(re.search(r'^Excluded (\d+) 15m bars outside',message)[1])
                    types['extended_hours']+=1
                elif message.startswith('Aggregated available'):
                    m=re.search(r'in (\d+) incomplete .*? intervals; omitted (\d+) empty intervals \((\d+) missing 15m bars',message)
                    partial,empty,missing_bars=map(int,m.groups())
                    gaps.update(dict(partial_intervals=partial,empty_intervals=empty,missing_bars=missing_bars))
                    fills[tf+'_full_calendar_empty_intervals']=empty
                    fills[tf+'_partial_intervals']=partial
                    fills[tf+'_full_calendar_unobserved_15m']=missing_bars
                    types['sparse_intervals']+=1
                elif 'split continuity warning' in message:
                    split.add(key)
                    types['large_move_at_confirmed_ratio']+=1
                    warnings.append(dict(audit=key,security_id=sid,path=hist['path'],timeframe=tf,
                                         warning=message,reference=SOURCE[key]))
                elif 'other corporate actions reported but not adjusted' in message:
                    assert key in uncovered
                    types['report_only_actions']+=1
                else:raise ValueError((tf,key,message[:180]))
            assert removed==(exclusions[sid] if 'suspension_filter' in meta else 0)
            if tf in ('1h','4h'):
                assert outside+removed==int(grid[sid]['all_bars'])-int(grid[sid]['regular'])
        # CREV first printed at noon, outside the intraday check's
        # tolerance near the open. The TRCA conversion warns on daily only.
        target=set(SOURCE) - ({'TRCA'} if tf!='1d' else set())
        assert split==target and types['report_only_actions']==len(uncovered),(tf,split,target)
        result['feeds'][tf]=dict(pipeline=meta['pipeline_id'],securities=len(expected),rows=meta['rows'],
            downloaded_histories=len(selected),unavailable_names=missing,reused_names=len(reused),
            missing_histories=[histories[s]['audit'] for s in set(incomplete)],
            warnings=types,interval_counts=gaps,output_index_sha256=hashlib.sha256((out/f'{tf}-verified.csv').read_bytes()).hexdigest())
        result['files']+=len(expected)
        result['rows']+=meta['rows']
        print(tf,len(expected),meta['rows'],len(selected),len(reused),missing,types,gaps)
    assert len(adjustments)==1
    assert result['feeds']['1h']['interval_counts']['missing_bars']==result['feeds']['4h']['interval_counts']['missing_bars']
    result['adjustment']=json.loads(adjustments.pop())
    save(root/'feed-coverage.csv',list(coverage.values()))
    save(root/'continuity-checks.csv',warnings)
    (root/'checked-outputs.json').write_text(json.dumps(result,indent=2)+'\n')
    print(result['files'],'files,',result['rows'],'bars. All checks passed.')
if __name__=='__main__':verify()
