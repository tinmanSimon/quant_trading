"""One-time audited transfer of verified revisions. No deletes or file replacements.

The source is an isolated build catalog containing selected original vendor files
and exactly one reviewed ID generation. The only existing rows whose active flag
can change are the provisional ID rows this review itself created after the
protected baseline. The files and catalog history of that trial remain available.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, UTC
from hashlib import file_digest,sha256
import json
import os
from pathlib import Path
import tempfile
import shutil

from inventory import work,root,read_csv,save
from data_pipeline import DataPipeline
from data_pipeline.storage.store import _sync_directory
from data_pipeline.storage.layout import contained_path
from data_pipeline.security_master import HISTORY_PREFIX, is_security_id, load_master
from data_pipeline.listing_events import load_listing_evidence
from data_pipeline.corporate_actions import SnapshotStore

INITIAL=root.parent/'security_history_2026-12-26'
LIVE=Path('data').resolve()
STAGED=(work/'corrected').resolve()
TRIAL='3b5b4f95bba46562c4b46847945be556f410a6488e1b0314dd881e409eccffee'
MASTER='d671700f172e3a0fa12f4c7b4663db2e80adc25603ec283c2fcc179e131f2b94'
SNAPSHOT='9be574eb86032b4c2c9ba0e50ee4fec1629447db2c2f2183d1c283f168136651'
if not __debug__ or root.name!='security_history_verified_2026-12-26' or STAGED==LIVE:
    raise RuntimeError('Run the final review in an isolated build with assertions enabled.')

def digest(path):
    with path.open('rb') as f:return file_digest(f,'sha256').hexdigest()

def load(path):
    return json.loads(path.read_text())

def baseline():
    old=work/'before.csv'
    prior=load(root/'preservation-before.json')
    assert digest(old)==prior['baseline_sha256'] and prior['files']==98789 and prior==load(root/'preservation-after.json')
    return old

@dataclass(frozen=True)
class Receipt:
    layer:str
    symbol:str
    tf:str
    pipeline:str
    digest:str
    rows:int
    parents:tuple

def receipts(folder,*,trial=False):
    base=folder/'published'
    info=load(base/'published.json')
    assert info['master']==(TRIAL if trial else MASTER) and (trial or info['snapshot']==SNAPSHOT)
    assert digest(base/'inputs.csv')==info['inputs_sha256']
    for name,key in info['sha256'].items():assert digest(base/name)==key
    result={}
    for r in read_csv(base/'inputs.csv'):
        assert r['raw_id'] not in result and is_security_id(r['security_id'])
        result[r['raw_id']]=Receipt('raw',r['security_id'],r['tf'],'',r['raw_sha256'],int(r['rows']),())
    assert len(result)==sum(info['counts'].values())
    for feed_dir in (('rebuild','filtered') if trial else ('rebuild',)):
        out=folder/feed_dir
        job=load(out/'summary.json')
        assert job['snapshot']==info['snapshot']
        assert set(job['feeds'])==({'15m'} if feed_dir=='filtered' else {'15m','1h','4h','1d'})
        for tf,s in job['feeds'].items():
            data=read_csv(out/f'{tf}-verified.csv')
            expected='1d' if tf=='1d' else '15m'
            assert len(data)==info['counts'][expected]==s['verified']==s['requested'] and not (s['failed'] or s['invalid'])
            for r in data:
                assert r['dataset_id'] not in result
                parents=tuple(r['parent_ids'].split())
                assert len(parents)==1 and result[parents[0]].layer=='raw' and result[parents[0]].tf==expected
                assert result[parents[0]].symbol==r['symbol']
                result[r['dataset_id']]=Receipt('processed',r['symbol'],tf,s['pipeline_id'],r['sha256'],int(r['rows']),parents)
    return result

def original_unchanged(db,*,expected):
    # All fields including the active flag and full metadata of every protected
    # row must survive the transaction. Only protected rows are compared here.
    count,changed=db.execute("""SELECT count(*), count(*) FILTER(WHERE
        d.active IS DISTINCT FROM b.active::boolean OR d.relative_path IS DISTINCT FROM b.relative_path OR
        sha256(d.metadata_json) IS DISTINCT FROM b.metadata_hash OR d.layer IS DISTINCT FROM b.layer OR
        d.symbol IS DISTINCT FROM b.symbol OR d.provider IS DISTINCT FROM b.provider OR
        d.timeframe IS DISTINCT FROM b.timeframe OR d.pipeline_id IS DISTINCT FROM coalesce(b.pipeline_id,'')
        OR d.first_timestamp IS DISTINCT FROM b.first_timestamp::timestamptz OR
        d.last_timestamp IS DISTINCT FROM b.last_timestamp::timestamptz)
        FROM read_csv(?,all_varchar=true) b LEFT JOIN datasets d USING(dataset_id)""",[str(baseline())]).fetchone()
    assert count==expected and not changed,(count,changed)

def check_rows(db,receipts,master,snap,*,active=True,table='datasets'):
    assert table in ('datasets','incoming')
    files={}
    cur=db.execute(f"""SELECT dataset_id,layer,dataset,provider,symbol,timeframe,pipeline_id,active,relative_path,
        metadata_json,first_timestamp,last_timestamp FROM {table}
        WHERE starts_with(symbol,'SID_') AND active=? ORDER BY dataset_id""",[active])
    while rows:=cur.fetchmany(1024):
        for key,layer,dataset,provider,symbol,tf,pipe,enabled,path,body,first,last in rows:
            r=receipts[key]
            assert enabled==active and dataset=='ohlcv' and provider=='massive'
            assert (layer,symbol,tf,pipe)==(r.layer,r.symbol,r.tf,r.pipeline)
            assert Path(path).suffix=='.parquet' and Path(path).parts[0]==layer and Path(path).stem==key
            obj=json.loads(body)
            assert all(obj[k]==v for k,v in (('dataset_id',key),('relative_path',path),('layer',layer),
                    ('row_count',r.rows),('checksum_sha256',r.digest),('pipeline_id',pipe)))
            assert tuple(obj['parent_ids'])==r.parents
            assert datetime.fromisoformat(obj['first_timestamp'])==first and datetime.fromisoformat(obj['last_timestamp'])==last
            assert obj['request']['symbol']==symbol and obj['request']['timeframe']==tf and obj['request']['provider']==provider
            if layer=='raw':
                assert obj['quality']['provider_version']==HISTORY_PREFIX+master and obj['request']['price_adjustment']=='unadjusted'
            else:
                assert obj['processors_json']=='sha256:'+pipe
                contract=json.loads(obj['adjustment_json'])
                assert contract['snapshot_checksum']==snap and contract['security_master']==master
            assert path not in files
            files[path]=r.digest
    assert len(files)==len(receipts),(len(files),len(receipts))
    return files

def check_trial(db,old):
    original_unchanged(db,expected=98789)
    assert len(old)==56734
    assert not db.execute("""SELECT count(*) FROM read_csv(?,all_varchar=true) WHERE starts_with(symbol,'SID_')""",
                         [str(baseline())]).fetchone()[0]
    assert not db.execute("""SELECT count(*) FROM datasets d WHERE d.active AND NOT starts_with(d.symbol,'SID_')
        AND EXISTS(SELECT 1 FROM unnest(CAST(json_extract(d.metadata_json,'$.parent_ids') AS VARCHAR[])) p(id)
                   JOIN datasets m ON m.dataset_id=p.id WHERE starts_with(m.symbol,'SID_'))""").fetchone()[0]
    pub=load(INITIAL/'published/published.json')
    files=check_rows(db,old,TRIAL,pub['snapshot'])
    print('Protected rows unchanged. Verified provisional receipts',len(files),flush=True)
    return files

def evidence_checks():
    pub=load(root/'published/published.json')
    assert pub['master']==MASTER and pub['snapshot']==SNAPSHOT
    assert pub['counts']=={'1d':8087,'15m':8084}
    for path,sha in load(root/'audit-summary.json')['sha256'].items():assert digest(root/path)==sha
    checks=load(root/'checked-outputs.json')
    assert checks['snapshot']==SNAPSHOT and checks['security_master']==MASTER
    assert checks['files']==32339 and checks['downloaded_histories']==2844 and checks['names']==2940
    assert checks['histories']==8087 and checks['periods']==10579
    assert set(checks['daily_only'])=={'AEBIV','WSML@1','WSTN@1'}
    changes=read_csv(root/'rename-boundaries.csv')
    assert len(changes)==1969 and len({r['security_id'] for r in changes})==1509
    assert len(read_csv(root/'tickers-2940-final.csv'))==2940
    approved=load(root/'checked-inputs.json')
    assert approved['1d']['discrepancies']==approved['15m']['discrepancies']==0
    assert approved['regular_hours']['no_regular_bars']==approved['regular_hours']['duplicate_slots']==0
    raw=load(root/'checked-source-bars.json')
    assert raw['exact'] and not raw['mismatches'] and not raw['individual_bar_tolerance']
    assert raw['counts']=={'1d':6464312,'15m':154541742,'overlap':1326,'quarantined':17395}
    assert raw['checked_native_files']==23232 and raw['revision_files']==329
    correction=load(root/'quote-refresh.json')
    assert (correction['master'],correction['snapshot'])==(MASTER,SNAPSHOT)
    assert digest(root/'published/published.json')==correction['published']
    assert digest(root/'initial-publication/published.json')==correction['initial']
    assert correction['corrections']['changed_bars']=={'1d':329}
    assert correction['corrections']['rechecked']=={'1d':329,'15m':329}
    effects=load(root/'refresh-effects.json')
    assert effects['snapshot']==SNAPSHOT and effects['updated_daily']==329
    assert effects['unchanged_daily']==7758 and effects['unchanged_intraday_files']==dict.fromkeys(('15m','1h','4h'),8084)
    assert effects['corrected_fields']=={'volume':329,'high':1,'low':3}
    assert not any(effects[k] for k in ('adjustment_discrepancies','changed_dates','changed_other_sessions'))
    grouped=load(root/'daily-vs-grouped-final.json')
    assert grouped['price_over_one_cent']==grouped['volume_differences']==1
    assert grouped['sessions']==6464312 and grouped['differing']==380
    assert all(r['ticker']=='CETY' or (max(abs(float(r[k])) for k in
        ('open_amount','close_amount','high_amount','low_amount'))<=.000050000001 and float(r['volume_diff'])==0)
        for r in read_csv(root/'daily-vs-grouped-final.csv'))
    traces=load(root/'original-bar-trace.json')
    assert traces['combined_1d']['refreshed']==329 and traces['downloaded_1d']['refreshed']==1
    for tf,expected in [('1d',1524529),('15m',32199040)]:
        counts=traces['downloaded_'+tf]
        assert counts['bars']==counts['exact']+counts.get('refreshed',0)==expected
        combined=traces['combined_'+tf]
        assert combined['exceptions']==1+combined.get('refreshed',0)
    unexpected=[x for x in read_csv(root/'original-bar-exceptions.csv') if x['resolution']!='refreshed']
    assert len(unexpected)==2 and all(r['ticker']=='CABR' and r['timestamp'].startswith('2025-11-12') for r in unexpected)
    action=load(root/'checked-actions.json')
    assert action['snapshot']==SNAPSHOT and not action['mismatches']
    assert (action['totals']['share_changes'],action['totals']['cash_entitlements'],action['totals']['priced_in_kind'])==(2655,45999,78)
    assert action['totals']['reinvested_liquidations']==9
    assert sum(action['records'].values())==49580
    assert len(read_csv(root/'actions.csv'))==48701
    terms=load(root/'checked-factor-paths.json')
    assert terms['net_events']==48701 and not terms['discrepancies']
    for tf,n in (('1d',6464312),('15m',154541741)):
        assert terms[tf]['bars']==n and terms[tf]['max_relative_error']<1e-12
    prices=load(root/'rebuild/price-validation.json')
    assert prices['passed'] and not prices['failures'] and prices['snapshot']==SNAPSHOT
    grid=read_csv(root/'expected-grid.csv')
    assert len(grid)==len({r['symbol'] for r in grid})==8084
    expected_1h=sum(int(r['one_hour']) for r in grid)
    expected_4h=sum(int(r['four_hours']) for r in grid)
    assert (expected_1h,expected_4h)==(39193515,12275979)
    native=load(root/'session-price-totals.json')
    assert native['regular_15m_slots']==sum(int(r['regular']) for r in grid)
    assert native['paired']+native['no_regular_15m']==6464312
    for tf,expected in [('1d',6464312),('15m',154541741),('1h',expected_1h),('4h',expected_4h)]:
        assert prices['feeds'][tf]['rows']==checks['feeds'][tf]['rows']==expected
        assert digest(root/'rebuild'/f'{tf}-verified.csv')==checks['feeds'][tf]['output_index_sha256']
        windows=load(root/f'precision-{tf}.json')
        assert windows['rows']==expected and not windows['screening_mismatches']
        assert windows['files']==checks['feeds'][tf]['securities']
        turns=load(root/f'moving-averages-{tf}.json')
        assert turns['ticker_changes']==1969 and turns['security_ids']==1509
        assert turns['timeframe']==tf and not turns['stream_batch_differences']
        for n in (2,20):
            assert not windows[f'sma{n}_deviations_over_1ppm'] and not turns[f'sma_{n}']['over_1ppm']
            assert windows[f'sma{n}_maximum_relative_error']<1e-6
    assert load(root/'session-quality.json')['securities']==8084
    assert load(root/'research-notes.json')['resolved']=={'1d':2844,'15m':2843}
    assert load(root/'ui-stage-4h.json')['snapshot']==load(root/'ui-stage-backtest.json')['snapshot']==SNAPSHOT
    bt=load(root/'backtests.json')
    assert bt['snapshot']==SNAPSHOT and bt['security_master']==MASTER and bt['four_feed_rename']
    assert len(bt['joint']['feeds'])==4 and len(bt['hold']['positions'])==1
    pos=load(root/'position-stage.json')
    assert pos['snapshot']==SNAPSHOT and pos['daily_python_equals_native']
    assert set(pos['feeds'])==set(checks['feeds']) and len(pos['separate_issues']['positions'])==3

def sidecars():
    # A closed list. Never transfer caches, database files or other build state.
    out={}
    pub=load(root/'published/published.json')
    listings=load(root/'listing-totals.json')
    assert listings['master']==MASTER and listings['histories']==8087
    assert listings['snapshot']==SNAPSHOT and listings['sec_orders']==21
    assert listings['finra_otc_dates']==listings['listed_to_otc']==840
    assert listings['before_first_otc_trade']==60 and listings['returns_to_exchange']==262
    archive=load(root/'archived-evidence.json')
    def include(rel,check=None):
        path=contained_path(STAGED,rel)
        assert path==STAGED/rel and path.is_file()
        result=digest(path)
        assert check is None or result==check,(rel,check,result)
        assert rel not in out
        out[rel]=result
    include(f'corporate_actions/{SNAPSHOT}.json')
    include(f'metadata/listing_status/{SNAPSHOT}.csv',pub['sha256']['listing-status.csv'])
    home='metadata/security_masters'
    include(f'{home}/{MASTER}.json',MASTER)
    include(f'{home}/allocations/{pub["evidence"]}.json',pub['sha256']['allocation.json'])
    include(f'{home}/evidence/{MASTER}.zip',archive['sha256'])
    include(f'{home}/listings/{MASTER}.json',listings['ledger_sha256'])
    correction=load(root/'quote-refresh.json')
    assert correction['archive']==f'{home}/corrections/{MASTER}/{correction["sha256"]}.zip'
    include(correction['archive'],correction['sha256'])
    for tf,feed in load(root/'rebuild/summary.json')['feeds'].items():
        pipe=feed['pipeline_id']
        include(f'metadata/pipelines/{pipe}.json',pipe)
        p=Path(feed['report_path']).resolve()
        assert p.parent==STAGED/'processing_reports' and p.suffix=='.json'
        include(p.relative_to(STAGED).as_posix())
    assert len(out)==15
    return out

def verify_sidecars(target):
    master=load_master(target,MASTER)
    ledger=load_listing_evidence(target,master)
    assert len(ledger)==len(master.listings)==10579
    assert sum(bool(v.finra_notice) for v in ledger.values())==840
    snap=SnapshotStore.load(target/'corporate_actions'/f'{SNAPSHOT}.json')
    assert snap.checksum==SNAPSHOT and snap.security_master==MASTER
    assert set(master.by_id)=={r.security_id for r in snap.coverage}

def copy_one(entry):
    rel,checksum=entry
    src=contained_path(STAGED,rel)
    dst=contained_path(LIVE,rel)
    assert src==STAGED/rel and dst==LIVE/rel and src!=dst and src.is_file()
    if not dst.exists():
        dst.parent.mkdir(parents=True,exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=dst.parent,prefix='.review-') as staged:
            with src.open('rb') as f:shutil.copyfileobj(f,staged,1024*1024)
            staged.flush()
            os.fsync(staged.fileno())
            staged.seek(0)
            assert file_digest(staged,'sha256').hexdigest()==checksum
            try:
                os.link(staged.name,dst)
            except FileExistsError:pass
            _sync_directory(dst.parent)
    # Publication is idempotent and can never overwrite an existing file.
    if digest(dst)!=checksum:raise ValueError(f'Checksum mismatch for {rel}')
    return dst.stat().st_size

def transfer(files):
    count=0
    size=0
    with ThreadPoolExecutor(max_workers=5) as pool:
        for n in range(0,len(files),1000):
            group=list(files.items())[n:n+1000]
            size+=sum(pool.map(copy_one,group))
            count+=len(group)
            if count%5000==0 or count==len(files):
                print('Copied or verified',count,'of',len(files),'bytes',size,flush=True)
    return size

def write_export(db,path):
    # The catalog-level snapshot is confined to this review's own records.
    temp=path.with_name(path.name+'.partial')
    db.execute("""COPY (SELECT * FROM datasets WHERE starts_with(symbol,'SID_') AND active
             ORDER BY dataset_id) TO ? (FORMAT parquet,compression zstd)""",[str(temp)])
    if not path.exists():os.link(temp,path)
    # A retry cannot replace the catalog evidence of a different trial.
    assert not db.execute("""SELECT count(*) FROM read_parquet(?) a FULL JOIN read_parquet(?) b USING(dataset_id)
             WHERE a.metadata_json IS DISTINCT FROM b.metadata_json OR a.active IS DISTINCT FROM b.active OR
             a.relative_path IS DISTINCT FROM b.relative_path""",[str(temp),str(path)]).fetchone()[0]
    temp.unlink()

def swap(db,old_file,export,old,new,*,commit):
    db.execute('BEGIN TRANSACTION')
    try:
        db.execute("CREATE TEMP TABLE incoming AS SELECT * FROM read_parquet(?)",[str(export)])
        db.execute("CREATE TEMP TABLE trial AS SELECT * FROM read_parquet(?)",[str(old_file)])
        check_rows(db,new,MASTER,SNAPSHOT,table='incoming')
        check_trial(db,old)
        assert not db.execute("""SELECT count(*) FROM trial t LEFT JOIN datasets d USING(dataset_id)
              WHERE d.metadata_json IS DISTINCT FROM t.metadata_json OR d.active IS DISTINCT FROM TRUE""").fetchone()[0]
        assert not db.execute("""SELECT count(*) FROM incoming i JOIN datasets d USING(dataset_id)""").fetchone()[0]
        assert not db.execute("""SELECT count(*) FROM incoming i JOIN datasets d USING(relative_path)""").fetchone()[0]
        # Exactly as in the store's revision switch, retain every previous row
        # and its unchanged metadata. Limit this operation to the initial trial.
        db.execute("UPDATE datasets SET active=false WHERE dataset_id IN (SELECT dataset_id FROM trial)")
        db.execute("INSERT INTO datasets BY NAME SELECT * FROM incoming")
        original_unchanged(db,expected=98789)
        assert db.sql("SELECT count(*) FROM datasets d JOIN trial t USING(dataset_id) WHERE NOT d.active").fetchone()[0]==len(old)
        assert db.sql("SELECT count(*) FROM datasets d JOIN incoming i USING(dataset_id) WHERE d.active").fetchone()[0]==len(new)
        check_rows(db,new,MASTER,SNAPSHOT)
        check_rows(db,old,TRIAL,load(INITIAL/'published/published.json')['snapshot'],active=False)
        db.execute('COMMIT' if commit else 'ROLLBACK')
    except BaseException:
        db.execute('ROLLBACK')
        raise
    print('Committed' if commit else 'Rehearsed and rolled back','the catalog transfer.',flush=True)

def activate(commit):
    evidence_checks()
    old=receipts(INITIAL,trial=True)
    new=receipts(root)
    assert len(new)==48510 and not set(old).intersection(new)
    old_file=work/'trial-catalog.parquet'
    export=work/'verified-catalog.parquet'
    stage=DataPipeline(STAGED)
    live=DataPipeline(LIVE)
    stage.store.lock_timeout=600
    live.store.lock_timeout=600
    with stage.store._session(create=False) as db:
        data=check_rows(db,new,MASTER,SNAPSHOT)
        write_export(db,export)
    verify_sidecars(STAGED)
    extras=sidecars()
    with live.store._session(create=False) as db:
        check_trial(db,old)
        write_export(db,old_file)
    files={**data,**extras}
    assert len(files)==len(data)+len(extras)
    manifest=root/'transfer-checksums.csv'
    save(manifest,[dict(path=name,sha256=key) for name,key in sorted(files.items())])
    record=dict(master=MASTER,snapshot=SNAPSHOT,previous=TRIAL,protected=98789,
                new_catalog_records=len(new),provisional_to_history=len(old),sidecars=len(extras),
                catalog_sha256=digest(export),trial_catalog_sha256=digest(old_file),
                files_sha256=digest(manifest))
    if commit:
        approved=load(root/'rehearsal.json')
        assert record==approved
        record['copied_bytes']=transfer(files)
        verify_sidecars(LIVE)
    with live.store._session(create=False) as db:
        swap(db,old_file,export,old,new,commit=commit)
        if not commit:check_trial(db,old)
    if commit:
        record['activated_utc']=datetime.now(UTC).isoformat()
        receipts_live=load(root/'rebuild/summary.json')
        for s in receipts_live['feeds'].values():
            s['report_path']=str(LIVE/'processing_reports'/Path(s['report_path']).name)
        (root/'live-build.json').write_text(json.dumps(receipts_live,indent=2)+'\n')
    out=root/('activation.json' if commit else 'rehearsal.json')
    out.write_text(json.dumps(record,indent=2)+'\n')
    print(record)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--commit',action='store_true',help='Activate after a successful rehearsal.')
    activate(parser.parse_args().commit)

