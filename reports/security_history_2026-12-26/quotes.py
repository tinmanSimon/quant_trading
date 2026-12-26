"""Cross-check raw daily bars against the grouped endpoint, without overwriting either source."""
from references import work,root,days,read_csv,save
from pathlib import Path
import duckdb,sys,json
from collections import Counter
def table(db):
    n=len(list((work/'grouped').glob('*.parquet')))
    db.execute(f"""set threads=6;set timezone='UTC';set memory_limit='8GB';
    create view quotes as select ticker,substr(filename,-18,10)::date d,otc,op,hi,lo,cl,vol,ms from read_parquet('{work}/grouped/*.parquet',filename=true);
    create view uni as select * from read_csv('{work}/universe.csv',all_varchar=true);
    create view raw as select b.symbol,u.ticker,b.d,b.op,b.hi,b.lo,b.cl,b.vol from '{work}/days-1d.parquet' b join uni u on u.local=b.symbol;
    """)
    return n
def audit(db):
    n=table(db)
    print('sessions',n,flush=True)
    db.execute(f"""copy (select * from quotes qualify count(*) over (partition by ticker,d)>1 order by ticker,d,otc) to '{work}/duplicate-daily.csv' (format csv,header);
    create temp table native as select r.symbol,r.ticker,r.d,g.otc,r.op open_raw,g.op open_check,r.hi high_raw,g.hi high_check,r.lo low_raw,g.lo low_check,r.cl close_raw,g.cl close_check,r.vol volume_raw,g.vol volume_check,
     (case when g.cl is null then 'no_match' when g.cl!=r.cl then 'close' when g.op!=r.op or g.hi!=r.hi or g.lo!=r.lo then 'ohl' when g.vol!=r.vol then 'volume' else 'equal' end) result
     from raw r left join quotes g using(ticker,d);
     copy (select * from native where result!='equal' order by ticker,d) to '{work}/quote-delta.csv' (format csv,header);
     copy (select symbol,min(d) filter(otc) otc_first,max(d) filter(otc) otc_last,count(*) filter(otc) otc_bars,min(d) filter(not otc) listed_first,max(d) filter(not otc) listed_last,count(*) filter(not otc) exchange_bars,countif(result='no_match') no_match from native group by 1 order by 1) to '{work}/market-days.csv' (format csv,header);
     copy (select u.local,q.ticker,q.d,q.otc,q.cl,q.op,q.vol from quotes q join uni u on q.ticker=u.ticker and q.d between u.first::date and u.last::date anti join raw r on r.ticker=q.ticker and r.d=q.d order by local,d) to '{work}/daily-holes.csv' (format csv,header);
    """)
    counts=dict(db.sql("select result,count(*) from native group by 1").fetchall())
    print('counts',counts)
    print('duplicate',read_csv(work/'duplicate-daily.csv')[:2])
    holes=read_csv(work/'daily-holes.csv')
    print('missing inside',len(holes),Counter(r['local'] for r in holes).most_common(10))
    print(db.sql("select result, count(distinct symbol),max(abs(close_check/close_raw-1)),max(abs(volume_check/volume_raw-1)),min(d),max(d) from native where result!='equal' group by 1").fetchall())
    print(db.sql("select n.symbol, min(n.d),max(n.d),count(*) from native n where result='no_match' group by 1 order by count(*) desc limit 8").fetchall())
    assert n==len(days())
    (root/'market-confirmation.json').write_text(json.dumps(dict(sessions=n,comparisons=counts,additional_bars_inside_dates=len(holes),duplicate_observations=len(read_csv(work/'duplicate-daily.csv'))),indent=2)+'\n')
if __name__=='__main__':
    with duckdb.connect() as db:audit(db)
