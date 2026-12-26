"""Reopen the activated catalog, check read-back and record production evidence."""
from promote import (root,work,INITIAL,LIVE,MASTER,SNAPSHOT,TRIAL,ThreadPoolExecutor,load,digest,receipts,baseline,
                     original_unchanged,check_rows,verify_sidecars,read_csv,DataPipeline,contained_path)
from datetime import datetime,UTC
from pathlib import Path
import json

def checksums():
    a=load(root/'activation.json')
    assert all(a[k]==v for k,v in load(root/'rehearsal.json').items())
    manifest=root/'transfer-checksums.csv'
    assert a['master']==MASTER and a['snapshot']==SNAPSHOT and digest(manifest)==a['files_sha256']
    files=read_csv(manifest)
    def verify(r):
        path=contained_path(LIVE,r['path'])
        assert digest(path)==r['sha256'],r['path']
        return path.stat().st_size
    with ThreadPoolExecutor(max_workers=5) as pool:
        size=sum(pool.map(verify,files))
    assert len(files)==48525 and size==a['copied_bytes']
    verify_sidecars(LIVE)
    result=dict(files=len(files),bytes=size,different=0,manifest=a['files_sha256'])
    (root/'live-checksums.json').write_text(json.dumps(result,indent=2)+'\n')
    print(result,flush=True)

def readback():
    a=load(root/'activation.json')
    previous=receipts(INITIAL,trial=True)
    revised=receipts(root)
    assert a['catalog_sha256']==digest(work/'verified-catalog.parquet')
    assert a['trial_catalog_sha256']==digest(work/'trial-catalog.parquet')
    assert len(revised)==48510 and len(previous)==56734
    original=load(root/'preservation-before.json')
    assert load(root/'preservation-after.json')==original
    assert load(root/'prior-snapshots.json')==load(root/'prior-snapshots-checked.json')
    old_snapshot=load(INITIAL/'published/published.json')['snapshot']
    storage=DataPipeline(LIVE)
    storage.store.lock_timeout=600
    with storage.store._session(create=False) as con:
        original_unchanged(con,expected=98789)
        files=check_rows(con,revised,MASTER,SNAPSHOT)
        check_rows(con,previous,TRIAL,old_snapshot,active=False)
        for filename,n,enabled in (('verified-catalog.parquet',48510,True),('trial-catalog.parquet',56734,False)):
            count,changes=con.execute("""select count(*), countif(
                a.metadata_json is distinct from b.metadata_json or a.relative_path is distinct from b.relative_path
                or a.active is distinct from $2 or a.dataset_id is null) from read_parquet($1) b
                left join datasets a using(dataset_id)""",[str(work/filename),enabled]).fetchone()
            assert (count,changes)==(n,0)
    assert len(files)==48510
    check=load(root/'live/price-validation.json')
    staged=load(root/'rebuild/price-validation.json')
    assert check['passed'] and not check['failures'] and check['snapshot']==SNAPSHOT
    assert check['feeds']==staged['feeds'] and check['sessions']==staged['sessions']==1251
    proof=load(root/'live/verification/summary.json')
    assert proof['snapshot']==SNAPSHOT and set(proof['feeds'])==set(check['feeds'])
    for tf,record in proof['feeds'].items():
        assert record['verified']==record['requested']==check['feeds'][tf]['tickers']
        assert record['rows']==check['feeds'][tf]['rows'] and not record['invalid'] and not record['failed']
        assert digest(root/f'live/verification/{tf}-verified.csv')==digest(root/f'rebuild/{tf}-verified.csv')
    pos=load(root/'position-live.json')
    assert pos==load(root/'position-stage.json')
    assert load(root/'backtests.json')==load(root/'backtests-stage.json')
    assert load(root/'ui-live-backtest.json')==load(root/'ui-stage-backtest.json')
    for tf in ('1d','15m','1h','4h'):
        screen=load(root/f'ui-live-{tf}.json')
        assert screen['snapshot']==SNAPSHOT and screen['pipeline']==check['feeds'][tf]['pipeline_id']
        assert screen['preview'] and screen['permanent_ids']
        if tf in ('1d','4h'):
            assert screen['bulk'].startswith(('2,844' if tf=='1d' else '2,843')+' securities from 2,940')
    assert screen['preserved_snapshot']=='d708fcbe2e34'
    assert load(root/'live-checksums.json')['different']==0
    report=dict(verified_utc=datetime.now(UTC).isoformat(),snapshot=SNAPSHOT,security_master=MASTER,
                previous_records_preserved=original['files'],old_raw=original['layers']['raw'],
                old_processed=original['layers']['processed'],inactive_provisional=len(previous),
                new_raw=len(revised)-sum(r['tickers'] for r in check['feeds'].values()),
                processed=sum(r['tickers'] for r in check['feeds'].values()),
                rows=sum(r['rows'] for r in check['feeds'].values()),feeds=check['feeds'],sessions=check['sessions'],
                controlled_rename=pos['security_id'],all_stage_and_live_backtests_match=True,
                old_snapshots_readable=True,ui_verified=True,passed=True)
    (root/'verified-live.json').write_text(json.dumps(report,indent=2)+'\n')
    print(report,flush=True)

if __name__=='__main__':
    import sys
    if not __debug__:raise RuntimeError('Assertions required')
    if '--files' in sys.argv:checksums()
    else:readback()
