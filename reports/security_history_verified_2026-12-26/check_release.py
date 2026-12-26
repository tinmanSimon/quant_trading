"""Final read-only checks on links, supporting reports and lists, then export SHA-256 receipts."""
from pathlib import Path
from hashlib import file_digest
import re
import csv
import json

root=Path(__file__).resolve().parent
repo=root.parents[1]

def load(name):
    return json.loads((root/name).read_bytes())

def items(name):
    with (root/name).open(newline='') as f:
        return list(csv.DictReader(f))

def sha(p):
    with p.open('rb') as f:
        return file_digest(f,'sha256').hexdigest()

def verify():
    summary=load('verified-live.json')
    assert summary['passed'] and summary['rows']==212475547
    assert summary['snapshot']==load('activation.json')['snapshot']
    assert load('preservation-after.json')==load('preservation-before.json')
    for f in ('README.md','REVIEW.md'):
        urls=re.findall(r'\[[^\]]+\]\(([^)]+)\)',(root/f).read_text())
        for url in urls:
            if url.startswith(('http://','https://','#')):continue
            local=(root/url.split('#')[0]).resolve()
            assert local.is_relative_to(repo) and local.is_file(),local
    for name in ('9be574eb8603','d708fcbe2e34'):
        assert (root/f'process-data-{name}.png').read_bytes().startswith(b'\x89PNG')
    base=items('tickers-2940-final.csv')
    names=items('bars-by-name.csv')
    assert len(base)==len(names)==2940
    assert {r['ticker'] for r in base}=={r['ticker'] for r in names}
    links=items('bars-by-name-and-id.csv')
    assert len(links)==3086
    holdings=items('holdings.csv')
    assert len(holdings)==8087 and len({r['security_id'] for r in holdings})==len(holdings)
    for tf,n in [('1d',2844),('15m',2843),('1h',2843),('4h',2843)]:
        live=summary['feeds'][tf]
        assert live['tickers']==sum(int(r[tf+'_rows'])>0 for r in holdings)
        assert live['rows']==sum(int(r[tf+'_rows']) for r in holdings)
        source='1d' if tf=='1d' else '15m'
        tickers='downloaded-tickers'+('' if tf=='1d' else '-15m')+'.txt'
        text=[v.strip() for v in (root/tickers).read_text().split(',')]
        assert set(text)=={r['ticker'] for r in links if int(r[tf+'_bars_under_name'])}
        assert len(text)==len(set(text))==(2940 if tf=='1d' else 2939)
        selected=[v.strip() for v in (root/f'downloaded-ids-{source}.txt').read_text().split(',')]
        assert len(selected)==len(set(selected))==n
        assert set(selected)=={r['security_id'] for r in links if int(r[tf+'_bars_full_history'])}
        assert load(f'ui-live-{tf}.json')['pipeline']==live['pipeline_id']
    assert len(items('review-dates.csv'))==load('research-notes.json')['dates']==440
    assert len(items('previously-skipped-254.csv'))==254
    assert len(items('rename-boundaries.csv'))==1969
    assert len(items('otc-transitions.csv'))==840
    files=[f for f in sorted(root.rglob('*')) if f.is_file() and f.suffix in
           ('.csv','.md','.json','.txt','.py','.png') and f.name!='SHA256SUMS']
    lines=[f'{sha(f)}  {f.relative_to(root)}\n' for f in files]
    (root/'SHA256SUMS').write_text(''.join(lines))
    print(len(lines),'checksums. All list, name, count and reference checks passed.')

if __name__=='__main__':
    if not __debug__:raise RuntimeError('Assertions required')
    verify()
