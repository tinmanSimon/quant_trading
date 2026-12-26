"""Review public exchange notices named in the reference search. Only brief
excerpts for local comparison. No public text copied into the registry.
"""
import re, json,requests,time,sys,hashlib
from bs4 import BeautifulSoup
from inventory import read_csv,save,work,root,Counter,defaultdict
def refs():
    for path in sorted(work.glob('*-notices.json')):
        for k,r in json.load(open(path)).items():
            for i in r['picks']:
                if re.match('https://(?:[a-z]+[.])?nasdaqtrader.com/TraderNews.aspx[?]id=(?:ECA|DTN)[0-9]{4}-[0-9]+$',i['url'],re.I):
                    yield k,i['url'].rsplit('=',1)[1]
def fetch():
    directory=work/'terms'
    directory.mkdir(exist_ok=True)
    total=Counter()
    with requests.Session() as session:
        for i,k in enumerate(sorted(set(k.upper() for s,k in refs()))):
            f=directory/(k+'.json')
            if f.exists():continue
            u='https://www.nasdaqtrader.com/TraderNews.aspx?id='+k
            time.sleep(.48)
            try:
                doc=session.get(u,timeout=12)
                doc.raise_for_status()
                body=BeautifulSoup(doc.content,'lxml')
                text=' '.join(body.stripped_strings)
                text=re.sub(r'\s+',' ',text)
                useful=re.findall(r'.{0,31}(?:[Cc]onsideration:|[Cc]onversion [rR]atio|[Ee]xchange [rR]ate:|[Ee]xchange [rR]atio:|will be exchanged|will be converted|split ratio|split on|split of|will receive|will change|each (?:outstanding|pre-business|common|Class A|share)|result of (?:this|the) (?:business combination|merger)).{0,215}',text,flags=re.I)
                total['ok' if useful else 'inspect']+=1
                f.write_text(json.dumps(dict(id=k,url=u,title=body.title.get_text(strip=True) if body.title else '',data=useful,sha256=hashlib.sha256(doc.content).hexdigest())))
            except requests.RequestException as e:
                total['error']+=1
                print(k,type(e).__name__,e.response.status_code if e.response is not None else '',flush=True)
                if total['error']>=5:break
            if (i%30==0):print(i,total,flush=True)
    print(total)
if __name__=='__main__':fetch()
