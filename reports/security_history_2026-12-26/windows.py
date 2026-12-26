"""Reconcile local daily and 15m source dates with candidate security boundaries and identifiers."""
from inventory import work,root,before,read_csv,symbols,save
from observations import sql
from reviewed_windows import CUTS,REUSE,SPECIAL,RETURNS
from collections import Counter,defaultdict
import json,sys,duckdb,re
from datetime import date
def build():
    raw={r['local']:r for r in read_csv(work/'universe.csv')}
    days={}
    with duckdb.connect() as db:
        db.execute('set threads=6;')
        table=db.execute(f"""select symbol,d,op,cl from '{work}/days-*.parquet' where symbol in (select unnest(?)) order by symbol,d,filename""".replace("from '"+str(work)+"/days-*.parquet'","from read_parquet('"+str(work)+"/days-*.parquet',filename=true)"),[sorted(CUTS)]).fetchall()
        for s,d,op,cl in table: days.setdefault(s,{})[str(d)]=(op,cl)
    parts=[]
    for s,r in raw.items():
        spec=CUTS.get(s)
        if not spec:
            parts.append({**r,'part':s,'cut':''})
            continue
        limits=[spec] if isinstance(spec,str) else spec
        for i,(start,end) in enumerate(zip(['']+limits,limits+['9999-12-31'])):
            sub=[d for d in days[s] if start<=d<end]
            assert sub, (s,start,end)
            parts.append({**r,'part':s+'@'+str(i+1),'cut':start,'first':sub[0],'last':sub[-1],
                 'first_open':days[s][sub[0]][0],'last_close':days[s][sub[-1]][1]})
    save(work/'pieces.csv',parts)
    fields=['name','cik','composite_figi','share_class_figi','market','primary_exchange','type']
    with sql() as db:
        db.execute(f"""create view parts as select * from read_csv('{work}/pieces.csv',all_varchar=true);
        create temp table sightings as select distinct part,records.* exclude(source) from records join parts using(ticker) where d between first and last;
        copy (select part,local,ticker,first,last,first_open,last_close,downloaded,cut,refs.* exclude(part) from parts left join (select part,min(d) first_seen,max(d) last_seen,count(distinct d) refs,arg_min(name,d) first_name,arg_max(name,d) last_name,arg_min(market,d) first_market,arg_max(market,d) last_market,{','.join("string_agg(distinct "+k+",'|' order by "+k+") as "+k for k in fields)} from sightings group by part) refs using(part) order by part) to '{work}/parts.csv' (format csv,header);
        copy (select * from sightings order by part,d) to '{work}/sightings.parquet' (format parquet,compression zstd);""")
    parts=read_csv(work/'parts.csv')
    print(len(parts),Counter(r['downloaded'] for r in parts),'no match',sum(not r['refs'] for r in parts),'conflicts',sum('|' in r['share_class_figi'] for r in parts))
    results=[]
    for r in parts:
        s=r['local']
        if s not in CUTS:continue
        reason= 'Distinct dated listings and a break in trading.'
        ref='https://massive.com/docs/rest/stocks/tickers/all-tickers'
        if s in SPECIAL:
            reason=SPECIAL[s][1]
            ref='https://www.nasdaqtrader.com/TraderNews.aspx?id='+SPECIAL[s][2]
        if s in RETURNS:reason='Same share class reappeared. Check the intervening ticker.'
        results.append({**r,'reason':reason,'reference':ref})
    save(root/'additional-windows.csv',results)
if __name__=='__main__':build()
