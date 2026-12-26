"""Public corporate event history as corroboration only. Retain short dated facts."""
from bs4 import BeautifulSoup
import requests,re,time
from inventory import *
from datetime import datetime
urls=json.load(open(root/'sources.json'))
def fetch(year):
    dst=work/f'public-history-{year}.csv'
    if dst.exists():return read_csv(dst)
    u=urls['tl'+str(year)[2:]]
    doc=requests.get(u,timeout=25)
    doc.raise_for_status()
    soup=BeautifulSoup(doc.content,'lxml')
    table=soup.select_one('.article-body') or soup.select_one('article') or soup
    content=' '.join(table.stripped_strings)
    content=re.sub(r'\s+',' ',content)
    matches=re.findall(r'(?:^| )(\d\d?/\d\d?/20\d\d) ([A-Za-z0-9.\-/]+)\s*[-–—]\s*(.*?)(?= +\d\d?/\d\d?/20\d\d |$)',content)
    rows=[]
    for d,old,details in matches:
        day=datetime.strptime(d,'%m/%d/%Y').date().isoformat()
        change=re.search(r'(?:ticker|symbol) (?:symbol )?change(?:d)? to:? (?:the symbol )?([A-Z][A-Z.\-/0-9]{0,8})',details)
        if change:rows.append(dict(day=day,old=old,new=change[1].rstrip('.'),source=u))
    print(year,len(content),len(matches),len(rows),flush=True)
    if not rows:print(content[:370]);return []
    save(dst,rows)
    return rows
if __name__=='__main__':
    combined=[]
    for y in range(2022,2027):
        try:combined.extend(fetch(y))
        except requests.RequestException as e:print(y,type(e).__name__,e.response.status_code if e.response is not None else '');break
        time.sleep(1)
    if combined:save(work/'trade-ref.csv',combined)
