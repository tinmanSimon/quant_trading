"""Public ECB reference rates. For research only, no bank or tax adjustments."""
from inventory import work,save
from io import BytesIO,TextIOWrapper
from zipfile import ZipFile
from datetime import date
import requests,csv
url='https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip'
try:
    p=requests.get(url,timeout=40)
    p.raise_for_status()
except requests.RequestException as e:raise SystemExit(type(e).__name__)
with ZipFile(BytesIO(p.content)) as z:
    with z.open('eurofxref-hist.csv') as f:
        rows=[{k:r[k] for k in ('Date','USD','CAD','CHF')} for r in csv.DictReader(TextIOWrapper(f,encoding='utf-8-sig')) if '2021-12-15'<=r['Date']<='2026-12-24']
assert len(rows)>900 and len(rows)==len(set(r['Date'] for r in rows)) and all(all(0<float(r[k])<3 for k in ('USD','CAD','CHF')) for r in rows)
print(len(rows),rows[0],rows[-1])
save(work/'ecb.csv',rows)
