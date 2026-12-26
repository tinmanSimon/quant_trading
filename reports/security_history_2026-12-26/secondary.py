"""Secondary cross-check only. Read public symbol-change tables, retain in-scope ticker pairs and dates."""
import time, requests
from datetime import datetime
from bs4 import BeautifulSoup
from inventory import read_csv,save,work
tickers={r['ticker'] for r in read_csv(work/'universe.csv')}
matches=[]
with requests.Session() as session:
    for year in range(2022,2027):
        url=f'https://stockanalysis.com/actions/changes/{year}/'
        try:
            page=session.get(url,timeout=20)
            page.raise_for_status()
        except requests.RequestException as e:
            print(year,type(e).__name__,e.response.status_code if e.response is not None else 'unavailable');continue
        parsed=BeautifulSoup(page.content,'lxml')
        rows=parsed.select('table tbody tr')
        for r in rows:
            cols=[col.get_text(' ',strip=True) for col in r.select('td')]
            if len(cols)<3:continue
            d,x,y=cols[:3]
            if x not in tickers and y not in tickers:continue
            try:d=datetime.strptime(d,'%b %d, %Y').date().isoformat()
            except ValueError:continue
            matches.append(dict(day=d,old=x,new=y,source=url))
        print(year,len(rows),len(matches),len(page.content),flush=True)
        time.sleep(1.0)
if matches:save(work/'secondary.csv',matches)
