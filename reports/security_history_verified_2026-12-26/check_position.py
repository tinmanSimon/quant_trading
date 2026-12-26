"""Execute the user's ticker-change scenario including a native-engine account."""
from inventory import build_data,root,json,read_csv
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,UTC,date
from math import isclose

from research import Research,UnifiedStrategy
from data_pipeline.security_master import load_master
from data_pipeline.storage.validation_cache import ValidationCache
from dashboard.components.security_histories import dated_names

def measure():
    pub=json.loads((root/'published/published.json').read_text())
    feeds=json.loads((root/'rebuild/summary.json').read_text())
    master=load_master(build_data,pub['master'])
    assert pub['snapshot']==feeds['snapshot']
    sid,=master.resolve(['AACI_2025','XRPN'])
    assert len(master.matching('AACI'))==3
    label='live' if build_data.resolve()==Path('data').resolve() else 'stage'
    out=dict(snapshot=pub['snapshot'],security_id=sid,feeds={})
    with TemporaryDirectory() as tmp:
        app=Research(build_data,Path(tmp)/'runs')
        app.pipeline.store.validation_cache=ValidationCache(Path(tmp)/'cache')
        app.pipeline.store.lock_timeout=600
        def account(names,tf,start,end,*,engine='native',average=True):
            pid=feeds['feeds'][tf]['pipeline_id']
            strategy=UnifiedStrategy(execution_timeframe=tf,
                factors=[dict(id='avg',name='sma',lookback=2)] if average else [],
                rules=[dict(name='enter',role='entry',condition=dict(op='gt',factor='avg',value=0)
                       if average else dict(op='always'))])
            with app.pipeline.read_session():
                run=app.backtest(names,strategies=[strategy],start=datetime.fromisoformat(start).replace(tzinfo=UTC),
                                 end=datetime.fromisoformat(end).replace(tzinfo=UTC),
                                 provider='massive',layer='processed',pipeline_ids={tf:pid},
                                 research_mode='adjusted_price',calendar='XNYS',workers=1,
                                 execution_engine=engine,allocation_mode='holding_slots',
                                 initial_available_holdings=len(master.resolve(names)),resume=False,reuse_snapshot=False)
            m=run.manifest
            assert m['corporate_action_adjustment']['snapshot_checksum']==pub['snapshot']
            assert app.load_run(run.run_id).manifest==m
            assert not m.get('stale_positions')
            frame=run.results[0]
            trades=dated_names(frame.trades,m).select('symbol','ticker','decision_timestamp','timestamp','price').to_dicts()
            pos=frame.open_positions.select('symbol','quantity','entry_price','last_price','market_value').to_dicts()
            return dict(engine=engine,pipeline=pid,trades=trades,positions=pos,periods=m['security_history'])
        for tf in ('1d','15m','1h','4h'):
            result=account(['AACI_2025','XRPN'],tf,'2025-10-27','2025-11-06')
            trade,=result['trades']
            position,=result['positions']
            assert trade['symbol']==position['symbol']==sid and trade['ticker']=='AACI'
            assert [r['ticker'] for r in result['periods'][sid]]==['AACI','XRPN']
            assert position['quantity']>0 and isclose(position['last_price'],10.26,abs_tol=1e-10)
            assert isclose(position['market_value'],position['quantity']*10.26,abs_tol=1e-7)
            out['feeds'][tf]=result
            print(tf,trade['ticker'],trade['timestamp'],position,flush=True)
        other=account(['XRPN'],'1d','2025-10-27','2025-11-06',engine='python')
        assert other['positions']==out['feeds']['1d']['positions'] and other['trades']==out['feeds']['1d']['trades']
        out['daily_python_equals_native']=True
        multiple=account(['AACI_2024','AACI_2025','AACI_2026'],'1d','2026-03-30','2026-04-03',average=False)
        assert len(multiple['positions'])==len(multiple['trades'])==3
        assert {t['ticker'] for t in multiple['trades']}=={'RZLV','XRPN','AACI'}
        assert {t['symbol'] for t in multiple['positions']}==set(master.matching('AACI'))
        print('Three concurrently held securities',multiple['positions'],flush=True)
        out['separate_issues']=multiple
    (root/f'position-{label}.json').write_text(json.dumps(out,indent=2,default=str)+'\n')

if __name__=='__main__':measure()
