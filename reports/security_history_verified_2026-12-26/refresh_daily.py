"""Apply the December 21 vendor refresh in an isolated catalog.

Reuse only unmodified catalog rows. Each revised ID is constructed again from
the source windows, clipping the superseded quote to the other trading dates.
Require agreement on every earlier/later bar and every date, open and close.
"""
import os
os.environ.setdefault('POLARS_MAX_THREADS','2')
from inventory import work,root,build_data,read_csv,save,Counter,defaultdict,json,duckdb,date
from pathlib import Path
from datetime import datetime,UTC
from hashlib import file_digest
import shutil
import sys
import ast
import zipfile
import polars as pl
from data_pipeline import DataPipeline,DataQuery
from data_pipeline.security_master import load_master
from data_pipeline.security_history import HistorySource,assemble
from data_pipeline.schemas import validate_ohlcv
sys.path.insert(0,str(Path('scripts').resolve()))
from publish_security_histories import publish_one,frame_hash,encode,freeze,save_table

src=(work/'staged').resolve()
dest=(work/'corrected').resolve()
initial=root/'initial-publication'
ready=root/'refreshed-publication'
day='2026-12-21'
stamp=datetime.fromisoformat(day).replace(tzinfo=UTC)
cols=['open','high','low','close','volume']
if not __debug__ or root.name!='security_history_verified_2026-12-26' or dest==Path('data').resolve():
    raise RuntimeError('Use the isolated review workspace with assertions enabled.')

def sha(p):
    with p.open('rb') as f:return file_digest(f,'sha256').hexdigest()

def load(p):
    return json.loads(p.read_bytes())

def split_source(row,ref):
    if not row['start']<=day<=row['end'] or row['ticker']!=ref['ticker']:
        return [row]
    # The supplemental windows do not actually have December 21 bars.
    # Clip them too so future interpretation stays unambiguous.
    out=[]
    if row['start']<day:out.append(dict(row,end='2026-12-20'))
    if row['dataset_id']:
        assert row['source_symbol']==ref['ticker']
        out.append(dict(row,start=day,end=day,dataset_id='',file=ref['file'],sha256=ref['sha256']))
    if row['end']>day:out.append(dict(row,start='2026-12-22'))
    return out

def prepare():
    base=root/'published'
    info=load(base/'published.json')
    assert load(base/'plan.json')=={k:v for k,v in info.items() if k!='inputs_sha256'}
    assert sha(base/'inputs.csv')==info['inputs_sha256']
    assert all(sha(base/k)==v for k,v in info['sha256'].items())
    assert not initial.exists()
    ready.mkdir(exist_ok=True)
    for f in base.iterdir():
        if f.name not in {'published.json','plan.json','inputs.csv','plan.csv','source-windows.csv'}:
            freeze(ready/f.name,f.read_bytes())
    # Retain exact admission, article and fetched evidence before repricing.
    for name in ('vendor-revisions.csv','vendor-revisions.json','refetched-bars.csv'):
        freeze(ready/name,(root/name).read_bytes())
    master=load_master(src,info['master'])
    delta={r['security_id']:r for r in read_csv(ready/'vendor-revisions.csv')}
    ref={r['security_id']:r for r in read_csv(ready/'refetched-bars.csv') if int(r['different'])}
    assert len(delta)==329 and set(delta)==set(ref)
    assert all(r['date']==day and r['tf']=='1d' and r['different']==r['old']==r['fresh']=='1' for r in ref.values())
    assert load(ready/'vendor-revisions.json')['changed_bars']=={'1d':329}
    assert not {r['file'] for r in ref.values()} & {r['file'] for r in read_csv(root/'native.csv')}
    windows=[]
    pieces=defaultdict(list)
    paths={r['dataset_id']:src/r['relative_path'] for r in read_csv(work/'before.csv') if r['layer']=='raw'}
    for r in read_csv(base/'source-windows.csv'):
        sid=r['security_id']
        if sid not in ref or r['tf']!='1d':
            windows.append(r)
            continue
        for row in split_source(r,ref[sid]):
            windows.append(row)
            path=(paths[row['dataset_id']] if row['dataset_id'] else
                work/('native-rechecks' if row['file']==ref[sid]['file'] else 'native-evidence')/row['file'])
            pieces[sid].append(HistorySource(path,row['sha256'],row['source_symbol'],row['ticker'],
                date.fromisoformat(row['start']),date.fromisoformat(row['end']),row['dataset_id']))
    save_table(ready/'source-windows.csv',windows)
    assert sum(s.path.parent.name=='native-rechecks' for group in pieces.values() for s in group)==329
    assert duckdb.execute("""select count(*) from read_parquet(?) where timeframe='1d'
        and json_extract_string(metadata_json,'$.quality.omitted_bars') is distinct from '[]'""",
        [str(work/'vendor-base.parquet')]).fetchone()[0]==0

    rows=read_csv(base/'inputs.csv')
    plan=read_csv(base/'plan.csv')
    assert len(rows)==len(plan)==16171
    revised=[]
    changes=Counter()
    for r,p in zip(rows,plan):
        assert all(r[k]==v for k,v in p.items())
        sid=r['security_id']
        if sid not in delta or r['tf']!='1d':continue
        d=delta[sid]
        assert d['tf']=='1d' and d['audit']==r['audit'] and d['timestamp']==stamp.isoformat()
        old_path=src/r['path']
        assert sha(old_path)==r['raw_sha256']
        old=pl.read_parquet(old_path,hive_partitioning=False)
        assert frame_hash(old)==r['ohlcv_sha256']
        data=assemble(master,sid,'1d',pieces[sid])
        new=data.frame
        validate_ohlcv(new)
        assert len(new)==len(old)==int(r['rows']) and not data.duplicates and not data.invalid
        assert old.select('timestamp','symbol','open','close').equals(new.select('timestamp','symbol','open','close'))
        assert old.filter(pl.col('timestamp')!=stamp).equals(new.filter(pl.col('timestamp')!=stamp))
        for frame,version in [(old,'before'),(new,'after')]:
            values=frame.filter(pl.col('timestamp')==stamp).select(cols)
            assert values.height==1 and values.row(0)==ast.literal_eval(d[version])
        changes.update(k for k,a,b in zip(cols,ast.literal_eval(d['before']),ast.literal_eval(d['after'])) if a!=b)
        p['ohlcv_sha256']=r['ohlcv_sha256']=frame_hash(new)
        revised.append((r,data))
    assert changes=={'volume':329,'low':3,'high':1} and len(revised)==329
    save_table(ready/'plan.csv',plan)
    receipt={k:v for k,v in info.items() if k!='inputs_sha256'}
    receipt['sha256']={name:sha(ready/name) for name in (*info['sha256'],'vendor-revisions.csv','vendor-revisions.json','refetched-bars.csv')}
    freeze(ready/'plan.json',encode(receipt))
    print('Preflight',changes,flush=True)
    target=DataPipeline(dest)
    with target.store._session() as db:
        assert db.sql('SELECT count(*) FROM datasets').fetchone()[0]<=329
    existing={(i.request.symbol,i.request.timeframe):i for i in target.list_datasets(DataQuery(layer='raw',timeframe='1d'))}
    for i in range(0,len(revised),24):
        with target.store._processing_session():
            for r,assembled in revised[i:i+24]:
                r.update(publish_one(target,r['security_id'],'1d',master,assembled,existing))
    save_table(ready/'inputs.csv',rows)
    freeze(ready/'published.json',encode(dict(**receipt,inputs_sha256=sha(ready/'inputs.csv'))))
    print('Stored',len(revised),'reconstructed daily parents.',flush=True)
    revise_reference()


def revise_reference():
    with duckdb.connect() as con:
        con.execute("set timezone='UTC'; set threads=6;set memory_limit='4GB'")
        con.execute("""create temp table refreshed as
            select p.symbol,p.timestamp::date as trade_date,p.open,p.high,p.low,p.close,p.volume,r.audit
            from read_parquet(?) p join read_csv(?,all_varchar=true) r on p.symbol=r.ticker
            where p.timestamp::date=DATE '2026-12-21'""",
            [str(work/'native-rechecks/*-1d-*.parquet'),str(ready/'vendor-revisions.csv')])
        checked=con.execute("""select count(*), countif(a.op=r.open and a.cl=r.close and a.vol<>r.volume)
            from read_parquet(?) a join refreshed r on a.ticker=r.symbol and a.d=r.trade_date::varchar
                and a.audit=r.audit""",[str(work/'audit-bars.parquet')]).fetchone()
        assert checked==(329,329),checked
        con.execute("""copy (select a.* replace (coalesce(r.high,a.hi) as hi,coalesce(r.low,a.lo) as lo,
            coalesce(r.volume,a.vol) as vol) from read_parquet($1) a left join refreshed r
            on a.ticker=r.symbol and a.d=r.trade_date::varchar and a.audit=r.audit)
            to $2 (format parquet,compression zstd)""",[str(work/'audit-bars.parquet'),str(work/'audit-bars-revised.parquet')])
        print('Independently refreshed',checked[0],'sessions.',flush=True)


def stage():
    assert not initial.exists()
    assert load(root/'rebuild/price-validation.json')['passed']
    old=DataPipeline(src)
    new=DataPipeline(dest)
    old.store.lock_timeout=600
    export=work/'unchanged.parquet'
    with old.store._session(create=False) as con:
        con.execute("""COPY (SELECT d.* FROM datasets d WHERE active AND NOT
            (d.timeframe='1d' AND (d.layer='processed' OR d.symbol IN
             (SELECT security_id FROM read_csv($1,all_varchar=true)))) ORDER BY dataset_id)
             TO $2 (FORMAT parquet,compression zstd)""",[str(ready/'vendor-revisions.csv'),str(export)])
    with new.store._session() as con:
        files=con.execute("SELECT relative_path FROM read_parquet(?)",[str(export)]).fetchall()
        assert len(files)==17443+16171-329+3*8084,len(files)
        if con.sql('SELECT count(*) FROM datasets').fetchone()[0]==329:
            con.execute('insert into datasets by name select * from read_parquet(?)',[str(export)])
        assert con.sql('SELECT count(*) FROM datasets').fetchone()[0]==len(files)+329
        assert con.execute("""select count(*) from datasets d join read_csv(?,all_varchar=true) r on d.dataset_id=r.raw_id
            where d.symbol=r.security_id and d.active and d.layer='raw' and d.timeframe=r.tf and
            d.relative_path=r.path and json_extract_string(d.metadata_json,'$.checksum_sha256')=r.raw_sha256""",
            [str(ready/'inputs.csv')]).fetchone()[0]==16171
    for (rel,) in files:
        assert Path(rel).parts[0] in ('raw','processed') and Path(rel).suffix=='.parquet'
        target=dest/rel
        target.parent.mkdir(exist_ok=True,parents=True)
        if not target.exists():os.link(src/rel,target)
        assert target.samefile(src/rel)
    print('Reused unchanged revisions',len(files),flush=True)
    for folder in ('corporate_actions','metadata/security_masters','metadata/listing_status','metadata/pipelines','processing_reports'):
        for f in (src/folder).rglob('*'):
            if not f.is_file():continue
            target=dest/f.relative_to(src)
            target.parent.mkdir(exist_ok=True,parents=True)
            if not target.exists():shutil.copy2(f,target)
            assert sha(target)==sha(f)
    # First build remains readable in its original catalog and in these manifests.
    (root/'published').rename(initial)
    ready.rename(root/'published')
    (root/'rebuild').rename(root/'initial-build')
    for f in ('checked-actions.json','checked-inputs.json','checked-source-bars.json','original-bar-exceptions.csv',
              'original-bar-trace.csv','original-bar-trace.json','expected-grid.csv','precision-1d.json',
              'moving-averages-1d.csv','moving-averages-1d.json'):
        shutil.copyfile(root/f,initial/f)
    print('Ready to run the full daily feed',flush=True)

def merge():
    baseline=root/'initial-build'
    final=root/'rebuild'
    original=load(baseline/'summary.json')
    daily=load(root/'repricing/summary.json')
    assert set(daily['feeds'])=={'1d'} and original['snapshot']==daily['snapshot']
    assert daily['feeds']['1d']['pipeline_id']==original['feeds']['1d']['pipeline_id']
    assert daily['feeds']['1d']['saved']==daily['feeds']['1d']['verified']==8087
    final.mkdir(exist_ok=True)
    for tf,record in original['feeds'].items():
        folder=root/'repricing' if tf=='1d' else baseline
        if tf=='1d':
            original['feeds']['1d']=daily['feeds']['1d']
        else:
            report=Path(record['report_path'])
            new_report=dest/'processing_reports'/report.name
            assert sha(report)==sha(new_report)
            record['report_path']=str(new_report)
        for f in folder.glob(tf+'-*'):
            freeze(final/f.name,f.read_bytes())
    freeze(final/'summary.json',json.dumps(original,indent=2).encode()+b'\n')
    print('Combined verified receipts for',list(original['feeds']))

def archive():
    base=root/'published'
    info=load(base/'published.json')
    supplement=work/'quote-refresh.zip'
    inputs={p.name:p for p in (work/'native-rechecks').glob('*.parquet')}
    assert len(inputs)==659
    for r in read_csv(base/'refetched-bars.csv'):
        assert sha(inputs[r['file']])==r['sha256']
    assert sha(inputs[day+'.parquet'])==load(base/'vendor-revisions.json')['grouped']
    for name in ('refetched-bars.csv','vendor-revisions.csv','vendor-revisions.json','daily-vs-grouped.csv',
                 'daily-vs-grouped.json','check_last_week.py','check_grouped.py','check_vendor_revisions.py',
                 'refresh_daily.py'):
        inputs['review/'+name]=root/name
    for folder in (initial,base):
        for f in folder.iterdir():
            if f.is_file():inputs[folder.name+'/'+f.name]=f
    checks={k:sha(p) for k,p in sorted(inputs.items())}
    if not supplement.exists():
        with zipfile.ZipFile(supplement,'x',compression=zipfile.ZIP_DEFLATED) as z:
            for k,p in sorted(inputs.items()):z.write(p,k)
    with zipfile.ZipFile(supplement) as z:
        assert sorted(z.namelist())==sorted(inputs)
        for k,d in checks.items():
            with z.open(k) as f:assert file_digest(f,'sha256').hexdigest()==d
    digest=sha(supplement)
    path=Path('metadata/security_masters/corrections')/info['master']/(digest+'.zip')
    (dest/path).parent.mkdir(parents=True,exist_ok=True)
    if not (dest/path).exists():shutil.copyfile(supplement,dest/path)
    assert sha(dest/path)==digest
    data=dict(master=info['master'],snapshot=info['snapshot'],date=day,files=len(inputs),
              corrections=load(base/'vendor-revisions.json'),archive=path.as_posix(),sha256=digest,
              initial=sha(initial/'published.json'),published=sha(base/'published.json'),
              reviewed_daily=sha(work/'audit-bars-revised.parquet'))
    freeze(root/'quote-refresh.json',encode(data))
    print('Archived refresh',digest)

if __name__=='__main__':
    commands={'prepare':prepare,'stage':stage,'archive':archive,'merge':merge}
    for cmd in sys.argv[1:]:commands[cmd]()
