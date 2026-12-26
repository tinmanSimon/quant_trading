"""Audit the entire effect of the December 21 refresh on the four outputs."""
from inventory import read_csv,root,work,save,Counter,json
from datetime import datetime,UTC
from hashlib import sha256
from pathlib import Path
from ast import literal_eval
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

FIELDS=('open','high','low','close','volume')

def values(base,item):
    path=work/base/'processed/dataset=ohlcv/provider=massive'/('symbol='+item['symbol'])/'timeframe=1d'/(
        'year='+item['first_utc'][:4])/(item['dataset_id']+'.parquet')
    data=path.read_bytes()
    assert sha256(data).hexdigest()==item['sha256']
    tab=pq.ParquetFile(pa.BufferReader(data)).read(use_threads=False)
    assert tab['symbol'].unique().to_pylist()==[item['symbol']]
    assert tab.num_rows==int(item['rows'])
    return tab['timestamp'].cast(pa.int64()).to_numpy(),np.stack([tab[k].to_numpy() for k in FIELDS])

def verify():
    a,b=root/'initial-build',root/'rebuild'
    original,final=[json.loads((f/'summary.json').read_text()) for f in (a,b)]
    assert original['snapshot']==final['snapshot']
    applied={r['security_id']:r for r in read_csv(root/'vendor-revisions.csv')}
    assert len(applied)==329
    preserved={}
    for tf in ('15m','1h','4h'):
        assert (a/f'{tf}-verified.csv').read_bytes()==(b/f'{tf}-verified.csv').read_bytes()
        preserved[tf]=len(read_csv(b/f'{tf}-verified.csv'))
    tables=[{r['symbol']:r for r in read_csv(x/'1d-verified.csv')} for x in (a,b)]
    assert tables[0].keys()==tables[1].keys() and len(tables[0])==8087
    changed=[]
    unchanged=0
    revisions=Counter()
    for sid,old in tables[0].items():
        new=tables[1][sid]
        for field in ('symbol','rows','first_utc','last_utc'):assert old[field]==new[field]
        if sid not in applied:
            assert old['parent_ids']==new['parent_ids']
            if old['sha256']!=new['sha256']:
                # Parquet metadata may change independently from the values.
                for x,y in zip(values('staged',old),values('corrected',new)):
                    assert np.array_equal(x,y)
            unchanged+=1
            continue
        assert old['parent_ids']!=new['parent_ids']
        dates,x=values('staged',old)
        dates2,y=values('corrected',new)
        assert np.array_equal(dates,dates2)
        idx,=np.nonzero((x!=y).any(axis=0))[0]
        revision=applied[sid]
        stamp=datetime.fromtimestamp(int(dates[idx])/1000,UTC).isoformat()
        assert stamp==revision['timestamp']
        before=np.array(literal_eval(revision['before']))
        after=np.array(literal_eval(revision['after']))
        assert np.array_equal(before!=after,x[:,idx]!=y[:,idx])
        assert np.allclose(x[:,idx]/before,y[:,idx]/after,rtol=1e-13,atol=0.)
        different=[k for i,k in enumerate(FIELDS) if x[i,idx]!=y[i,idx]]
        revisions.update(different)
        changed.append(dict(security_id=sid,ticker=revision['ticker'],session=stamp[:10],
                     changed=' '.join(different),old_parent=old['parent_ids'],new_parent=new['parent_ids'],
                     old_dataset=old['dataset_id'],new_dataset=new['dataset_id']))
    assert len(changed)==329 and unchanged==7758
    assert revisions==dict(volume=329,low=3,high=1)
    result=dict(snapshot=original['snapshot'],unchanged_intraday_files=preserved,
        unchanged_daily=unchanged,updated_daily=len(changed),corrected_fields=revisions,
        changed_other_sessions=0,changed_dates=0,adjustment_discrepancies=0)
    save(root/'refresh-effects.csv',changed)
    (root/'refresh-effects.json').write_text(json.dumps(result,indent=2)+'\n')
    print(result,flush=True)

if __name__=='__main__':verify()
