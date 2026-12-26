"""Validate refreshed observations at every dated daily-volume discrepancy."""
from inventory import *
import numpy as np
from hashlib import sha256
from pathlib import Path
import pyarrow.parquet as pq
import datetime

def compare():
    fresh=work/'native-rechecks'
    base=read_csv(root/'daily-vs-grouped.csv')
    changes={r['ticker']:r for r in base if r['d']=='2026-12-21' and float(r['volume_diff'])>0}
    assert len(changes)==329
    group_file=fresh/'2026-12-21.parquet'
    lookup={r['ticker']:r for r in pq.ParquetFile(group_file).read().to_pylist() if r['ticker'] in changes}
    assert len(lookup)==329
    manifest={(r['audit'],r['tf']):r for r in read_csv(root/'published/inputs.csv')}
    def extract(path,daily):
        tab=pq.ParquetFile(path).read()
        dt=datetime.datetime(2026,12,21,tzinfo=datetime.timezone.utc)
        if not daily:dt+=datetime.timedelta(hours=2)
        return {r['timestamp']:tuple(r[k] for k in ('open','high','low','close','volume')) for r in tab.to_pylist()
                if dt<=r['timestamp']<dt+datetime.timedelta(days=1)}
    examined=[]
    delta=[]
    for sym,r in sorted(changes.items()):
        group=lookup[sym]
        now=tuple(group[k] for k in ('op','hi','lo','cl','vol'))
        assert now==tuple(float(r['grouped_'+k]) for k in ('open','high','low','close','volume')),(sym,now)
        for tf in ('1d','15m'):
            m=manifest[r['audit'],tf]
            path,=fresh.glob(f'{sym}-{tf}-*.parquet')
            old=extract(build_data/m['path'],tf=='1d')
            new=extract(path,tf=='1d')
            if tf=='1d':
                assert len(new)==len(old)==1
                assert list(new.values())==[now],(sym,new,now)
                assert list(old.values())[0][0]==now[0] and list(old.values())[0][3]==now[3]
            slots=[]
            for t in sorted(old.keys() | new.keys()):
                if old.get(t)!=new.get(t):
                    slots.append(t)
                    delta.append(dict(audit=r['audit'],security_id=m['security_id'],ticker=sym,tf=tf,
                        timestamp=t.isoformat(),before=str(old.get(t)),after=str(new.get(t))))
            examined.append(dict(ticker=sym,audit=r['audit'],security_id=m['security_id'],tf=tf,date=r['d'],
                            old=len(old),fresh=len(new),different=len(slots),file=path.name,sha256=sha256(path.read_bytes()).hexdigest()))
    save(root/'refetched-bars.csv',examined)
    save(root/'vendor-revisions.csv',delta)
    summary=dict(rechecked=Counter(r['tf'] for r in examined),changed_bars=Counter(r['tf'] for r in delta),
            changed_histories=Counter(r['tf'] for r in examined if r['different']),
            grouped=sha256(group_file.read_bytes()).hexdigest())
    print(summary)
    (root/'vendor-revisions.json').write_text(json.dumps(summary,indent=2)+'\n')

if __name__=='__main__':compare()
