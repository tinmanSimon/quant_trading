"""Make an isolated build catalog containing only verified copies of the input vendor data."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import file_digest
from pathlib import Path
import json,shutil
from inventory import work,root,read_csv
from data_pipeline import DataPipeline
from data_pipeline.security_master import load_master
from data_pipeline.storage.layout import contained_path

initial=root.parent/'security_history_2026-12-26'
stage=work/'staged'
source=Path('data').resolve()

def copy(item):
    rel=item['relative_path']
    origin=contained_path(source,Path(rel))
    dest=contained_path(stage.resolve(),Path(rel))
    dest.parent.mkdir(parents=True,exist_ok=True)
    if not dest.exists():
        with origin.open('rb') as f, dest.open('xb') as g:
            shutil.copyfileobj(f,g)
    with dest.open('rb') as f:
        if file_digest(f,'sha256').hexdigest()!=item['sha256']:
            raise ValueError(f'Input checksum mismatch for {rel}')

def prepare():
    base=json.loads((initial/'published/published.json').read_text())
    target=DataPipeline(stage)
    live=DataPipeline(source)
    master=load_master(source,base['master'])
    selected=[r for r in read_csv(work/'before.csv') if r['active']=='true' and r['layer']=='raw'
                and r['provider']=='massive' and r['timeframe'] in ('15m','1d')]
    export=work/'vendor-base.parquet'
    with live.store._session(create=False) as con:
        con.execute("""COPY (SELECT d.* FROM datasets d JOIN read_csv($1,all_varchar=true) b USING(dataset_id)
          WHERE d.layer='raw' AND d.active AND d.provider='massive' AND d.timeframe in ('15m','1d')
          AND sha256(d.metadata_json)=b.metadata_hash AND d.relative_path=b.relative_path AND b.active='true'
          ORDER BY dataset_id) TO $2 (FORMAT parquet,compression zstd)""",[str(work/'before.csv'),str(export)])
    with target.store._session() as con:
        if con.sql('SELECT count(*) FROM datasets').fetchone()[0]==0:
            con.execute('INSERT INTO datasets SELECT * FROM read_parquet(?)',[str(export)])
        n=con.sql('SELECT count(*) FROM datasets').fetchone()[0]
        if n!=len(selected):
            raise ValueError('Use a clean new staging directory. Vendor inputs changed or the build was already started.')
        print('Isolated catalog',n,flush=True)
    with ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(copy,selected))
    master.save(stage)
    print('Copied and verified',len(selected),'source datasets. Preceding master',master.checksum)
if __name__=='__main__': prepare()
