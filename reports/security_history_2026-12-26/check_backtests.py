"""Exercise actual permanent-ID account behavior in temporary, independent runs."""
from datetime import datetime, UTC, date
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import csv
from collections import Counter

from data_pipeline.security_master import load_master
from data_pipeline.storage.validation_cache import ValidationCache
from research import Research, UnifiedStrategy
from dashboard.components.security_histories import dated_names

from inventory import root as ROOT, build_data
OUTPUT = ROOT / "rebuild"


def dt(day):
    return datetime.fromisoformat(day).replace(tzinfo=UTC)


def signals(*, test_exit=False):
    rules = [dict(name="buy", role="entry", condition=dict(op="always"))]
    factors = []
    if test_exit:
        factors = [dict(id="average", name="sma", lookback=2)]
        rules.append(dict(name="sell", role="exit", condition=dict(op="lt", factor="average", value=10.291)))
    return UnifiedStrategy(execution_timeframe="1d", factors=factors, rules=rules)


def all_feeds(feeds):
    rules = []
    for tf in feeds:
        rules.append(dict(name="has_"+tf, role="entry" if tf==feeds[-1] else "filter", timeframe=tf,
                          depends_on=[rules[-1]["name"]] if rules else [],
                          condition=dict(op="gt", factor=tf, value=0)))
    return UnifiedStrategy(execution_timeframe=feeds[-1],
                           factors=[dict(id=tf, name="close", timeframe=tf) for tf in feeds], rules=rules)


def verify(include_all):
    summary=json.loads((OUTPUT/'summary.json').read_text())
    pub=json.loads((ROOT/'published/published.json').read_text())
    master=load_master(build_data,pub['master'])
    assert summary['snapshot']==pub['snapshot']
    sid,=master.resolve(['AACI_2025','XRPN'])
    assert len(master.matching('AACI'))==3
    assert master.security_on('AACI',date(2025,10,29))==master.security_on('XRPN',date(2025,10,30))==sid
    assert master.security_on('AACI',date(2026,3,27))!=sid
    assert master.security_on('META',date(2022,1,7))!=master.security_on('META',date(2022,6,9))
    assert master.resolve(['FB'])==master.resolve(['META'],start=date(2022,6,9))
    assert len(master.resolve(['FISV','FI']))==1
    result=dict(snapshot=pub['snapshot'],security_master=pub['master'],security_id=sid)
    with TemporaryDirectory() as tmp:
        app=Research(build_data,Path(tmp)/"runs")
        app.pipeline.store.lock_timeout=600
        app.pipeline.store.validation_cache=ValidationCache(Path(tmp)/'cache')

        def run(names,strategy,start,end,feeds=('1d',),**options):
            ids={tf:summary["feeds"][tf]["pipeline_id"] for tf in feeds}
            resolved=master.resolve(names,start=dt(start).date(),end=dt(end).date())
            with app.pipeline.read_session():
                r=app.backtest(names,strategies=[strategy],start=dt(start),end=dt(end),layer="processed",
                               provider="massive",calendar="XNYS",pipeline_ids=ids,research_mode="adjusted_price",
                               workers=1,execution_engine="python",resume=False,reuse_snapshot=False,
                               allocation_mode="holding_slots",initial_available_holdings=len(resolved),
                               **options)
            assert app.load_run(r.run_id).manifest==r.manifest
            assert r.manifest["tickers"]==list(resolved)
            assert r.manifest["corporate_action_adjustment"]["snapshot_checksum"]==pub['snapshot']
            assert r.manifest["corporate_action_adjustment"]["security_master"]==master.checksum
            for tf,frame in {r.manifest["timeframe"]:r.manifest,**r.manifest.get("additional_feeds",{})}.items():
                with (OUTPUT/f"{tf}-verified.csv").open() as f:
                    published={x['symbol']:x['dataset_id'] for x in csv.DictReader(f)}
                assert ids[tf]==frame['pipeline_id']
                assert all(len(revs)==1 and published[k]==revs[0]['dataset_id'] for k,revs in frame['sources'].items())
            return r

        hold=run(['AACI_2025','XRPN'],signals(),'2025-10-27','2025-11-06')
        assert hold.manifest['tickers']==[sid] and not hold.manifest.get('stale_positions')
        table=hold.results[0]
        trades=dated_names(table.trades,hold.manifest).select('symbol','ticker','timestamp','price').to_dicts()
        positions=table.open_positions.select('symbol','quantity','entry_price','last_price','market_value').to_dicts()
        print('Holding',trades,positions,flush=True)
        assert len(trades)==len(positions)==1 and trades[0]['ticker']=='AACI'
        assert positions[0]['symbol']==sid and positions[0]['last_price']==10.26
        result['hold']=dict(trades=trades,positions=positions,price_date='2025-11-05',stale=False,
                            history=hold.manifest['security_history'][sid])
        cross=run(['XRPN'],signals(test_exit=True),'2025-10-28','2025-11-01')
        trades=dated_names(cross.results[0].trades,cross.manifest).select(
            'symbol','ticker','decision_timestamp','timestamp','price').to_dicts()
        print("SMA",trades,flush=True)
        assert [x['symbol'] for x in trades]==[sid,sid]
        assert [x['ticker'] for x in trades]==['AACI','XRPN']
        assert trades[-1]['timestamp'].date()==date(2025,10,31)
        assert trades[-1]['decision_timestamp'].date()==date(2025,10,30)
        assert cross.results[0].open_positions.height==0
        result['sell']=dict(trades=trades,signal="Two-day SMA below 10.291",last_aaci_close=10.29,first_xrpn_close=10.29)
        if include_all:
            order=run(['AACI_2025'],signals(),'2025-10-30','2025-11-01')
            fill,=order.results[0].trades.select('symbol','decision_timestamp','timestamp','price').to_dicts()
            assert fill['symbol']==sid and fill['decision_timestamp'].date()==date(2025,10,29)
            assert fill['timestamp'].date()==date(2025,10,30) and fill['price']==10.29
            fill['decision_ticker']=master.listing_on(sid,fill['decision_timestamp'].date()).ticker
            fill['fill_ticker']=master.listing_on(sid,fill['timestamp'].date()).ticker
            assert (fill['decision_ticker'],fill['fill_ticker'])==('AACI','XRPN')
            result['overnight_order']=fill
            print("Order crossing rename",fill,flush=True)
            feeds=('1d','4h','1h','15m')
            r=run(['AAPL','DFS'],all_feeds(feeds),'2024-06-04','2024-06-08',feeds)
            trades=dated_names(r.results[0].trades,r.manifest).select('symbol','ticker','timestamp','price').to_dicts()
            assert {t['ticker'] for t in trades}=={'AAPL','DFS'}
            assert set(r.manifest['pipeline_ids'])==set(feeds)
            result['joint']=dict(trades=trades,feeds=r.manifest['pipeline_ids'])
            print("Joint",trades,flush=True)
            rename=run(['FB','META'],all_feeds(feeds),'2022-06-07','2022-06-11',feeds)
            fb,=master.resolve(['FB'])
            assert rename.manifest['tickers']==[fb]
            assert [r['ticker'] for r in rename.manifest['security_history'][fb]]==['FB','META']
            assert all(set(f['sources'])=={fb} for f in rename.manifest['additional_feeds'].values())
            t,=dated_names(rename.results[0].trades,rename.manifest).select('symbol','ticker','timestamp','price').to_dicts()
            assert t['ticker']=='FB' and t['symbol']==fb
            pos,=rename.results[0].open_positions.select('symbol','quantity','last_price').to_dicts()
            assert pos['symbol']==fb and not rename.manifest.get('stale_positions')
            result['four_feed_rename']=dict(trade=t,position=pos,history=rename.manifest['security_history'][fb],
                                            feeds=rename.manifest['pipeline_ids'])
            print("All feeds through a rename",t,pos,flush=True)
    name="backtests" if include_all else "rename-test"
    (ROOT/f"{name}.json").write_text(json.dumps(result,indent=2,default=str)+"\n")

if __name__=="__main__":
    verify('--all' in sys.argv)

