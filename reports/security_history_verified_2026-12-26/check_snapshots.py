"""Ensure prior corporate-action snapshots are still usable and unmodified."""
from inventory import root, json
from data_pipeline.corporate_actions import SnapshotStore
from pathlib import Path
from hashlib import sha256
import sys

def verify(stage):
    out=[]
    old=json.loads((root/'prior-snapshots.json').read_text()) if stage=='after' else None
    for short in ('9179bec7f445','d708fcbe2e34'):
        p,=Path('data/corporate_actions').glob(f'{short}*.json')
        snap=SnapshotStore.load(p)
        assert snap.checksum==p.stem and snap.security_master is None
        row=dict(checksum=snap.checksum,coverage=len(snap.coverage),events=len(snap.events),
                 reference_date=str(snap.reference_date),file_sha256=sha256(p.read_bytes()).hexdigest())
        out.append(row)
        print(short,len(snap.coverage),len(snap.events),flush=True)
    target=root/'prior-snapshots.json'
    if old is not None:
        assert old==out
        target=root/'prior-snapshots-checked.json'
    if target.exists():
        assert json.loads(target.read_text())==out
    else:
        target.write_text(json.dumps(out,indent=2)+'\n')

if __name__=='__main__':
    phase=sys.argv[1]
    assert phase in ('before','after')
    verify(phase)
