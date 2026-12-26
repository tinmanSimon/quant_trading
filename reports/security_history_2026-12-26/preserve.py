"""Read-only check of every source and previous revision frozen before the ID review."""
from inventory import read_csv,work,root
import duckdb,json,hashlib,sys
from collections import Counter
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
def check(r):
    path=Path('data')/r['relative_path']
    with path.open('rb') as f:
        return (hashlib.file_digest(f,'sha256').hexdigest()==r['sha256'],f.tell())
def main(label):
    files=read_csv(work/'before.csv')
    with duckdb.connect('data/metadata/catalog.duckdb',read_only=True) as db:
        changed=db.execute("""select b.dataset_id from read_csv(?,all_varchar=true) b left join datasets d using(dataset_id)
          where sha256(d.metadata_json) is distinct from b.metadata_hash or d.active is distinct from b.active::boolean or
            d.relative_path is distinct from b.relative_path or d.layer is distinct from b.layer or d.symbol is distinct from b.symbol
            or d.provider is distinct from b.provider or d.timeframe is distinct from b.timeframe
            or d.pipeline_id is distinct from coalesce(b.pipeline_id,'')
            or d.first_timestamp is distinct from b.first_timestamp::timestamptz or d.last_timestamp is distinct from b.last_timestamp::timestamptz
        """,[str(work/'before.csv')]).fetchall()
    failures=[]
    size=0
    with ThreadPoolExecutor(max_workers=5) as pool:
        for i in range(0,len(files),1000):
            batch=files[i:i+1000]
            for r,(ok,n) in zip(batch,pool.map(check,batch),strict=True):
                if not ok:failures.append(r['dataset_id'])
                size+=n
    result=dict(files=len(files),layers=Counter(r['layer'] for r in files),total_bytes=size,catalog_changes=len(changed),file_changes=len(failures),examples=dict(catalog=changed[:10],files=failures[:10]),baseline_sha256=hashlib.sha256((work/'before.csv').read_bytes()).hexdigest())
    print(result,flush=True)
    (root/f'preservation-{label}.json').write_text(json.dumps(result,indent=2)+'\n')
    assert not changed and not failures
if __name__=='__main__':main(sys.argv[1])
