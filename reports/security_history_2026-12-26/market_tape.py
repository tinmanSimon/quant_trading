"""One row per trade date and venue, keeping reported price and listing evidence distinct.

Every quote is attached to a security reference only by exact date, market and case-sensitive
symbol. A missing reference never establishes a change of identity by itself.
"""
from references import work,root,days,read_csv,save
from pathlib import Path
import duckdb,sys,json,os
from collections import Counter
import pyarrow as pa
def init(db):
    db.execute(f"""set threads=6;set timezone='UTC';set memory_limit='8GB'; set temp_directory='{work}/temp';set preserve_insertion_order=false;""")
    calendar=pa.table({'d':days(),'i':list(range(len(days())))})
    db.execute('create temp table cal as from calendar')
def build(db,mode):
    init(db)
    glob=str(work/'sessions'/('*-'+mode+'.parquet'))
    files=sorted((work/'sessions').glob('*-'+mode+'.parquet'))
    dates={f.name[:10] for f in files}
    print(mode,'missing',len(set(days())-dates),'files',len(files),flush=True)
    if len(files)!=1251 and 'partial' not in sys.argv:raise RuntimeError('incomplete dates')
    tp='true' if mode=='otc' else 'false'
    db.execute(f"""create view q as select ticker,substr(filename,-18,10) d,otc,op,hi,lo,cl,vol,ms from read_parquet('{work}/grouped/*.parquet',filename=true) where otc={tp};
        create view obs as select *, regexp_extract(filename,'([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})-',1) d from read_parquet('{glob}',filename=true);
        copy (with x as (select *,row_number() over(partition by ticker,d order by composite_figi nulls last,cik nulls last,name) rn,count(*) over(partition by ticker,d) n from obs)
        select d,i,ticker,name,cik,composite_figi,share_class_figi,market,primary_exchange,type,n as n_refs
        from x inner join cal using(d) where rn=1 order by ticker,d) to '{work}/{mode}-ref.tmp' (format parquet,compression zstd);
        copy (select q.d,cal.i,q.ticker,'{mode}' market,q.op,q.hi,q.lo,q.cl,q.vol,r.name,r.cik,r.composite_figi,r.share_class_figi,r.primary_exchange,r.type,r.n_refs
        from q inner join cal using(d) left join read_parquet('{work}/{mode}-ref.tmp') r using(ticker,d)
        order by q.ticker,q.d) to '{work}/{mode}-tape.tmp' (format parquet,compression zstd);
    """)
    for kind in ['ref','tape']:
        path=work/f'{mode}-{kind}.tmp'
        print(mode,kind,db.sql(f"select count(*),count(distinct ticker),countif(n_refs is null),countif(n_refs>1),min(d),max(d) from read_parquet('{path}')").fetchone(),flush=True)
        os.replace(path,work/f'{mode}-{kind}.parquet')
def use(db):
    init(db)
    db.execute(f"""create view tape as select * from '{work}/*-tape.parquet';
    create view refs as select * from '{work}/*-ref.parquet';
    create view parts as select * from read_csv('{work}/parts.csv',all_varchar=true);
    create view local as select * from read_csv('{work}/universe.csv',all_varchar=true);""")
def cross(db):
    use(db)
    db.execute(f"""create temp table td as select distinct ticker,d,market,n_refs,primary_exchange,name,share_class_figi,composite_figi,cik,type from tape t semi join parts p using(ticker);
    create temp table orig as select ticker,d::varchar d,symbol from read_parquet('{work}/days-*.parquet') b join local l on l.local=b.symbol group by all;
    create temp table missing as select orig.ticker,orig.d from orig anti join td using(ticker,d);
    insert into td select r.ticker,r.d,r.market,r.n_refs,r.primary_exchange,r.name,r.share_class_figi,r.composite_figi,r.cik,r.type from refs r semi join missing using(ticker,d);
    delete from td where ticker='CETY' and d='2023-03-23' and market='otc';
    create temp table localrefs as select p.part,p.downloaded,p.first,p.last,orig.symbol,orig.ticker,orig.d,td.* exclude(ticker,d) from orig join parts p on orig.symbol=p.local and orig.d between p.first and p.last left join td on orig.ticker=td.ticker and orig.d=td.d;
    copy (select part,any_value(ticker) ticker,any_value(downloaded) downloaded,min(d) first_trade,max(d) last_trade,count(distinct d) trade_days,countif(n_refs is null) no_ref,countif(n_refs>1) multiple_refs,
    count(distinct name) name_count,count(distinct cik) ciks,count(distinct share_class_figi) classes,count(distinct composite_figi) composites,
    countif(market='otc') otc_days,min(d) filter(market='otc') first_otc,max(d) filter(market='otc') last_otc,
    string_agg(distinct primary_exchange,'|' order by primary_exchange) venues,string_agg(distinct type,'|' order by type) instruments,
    string_agg(distinct cik,'|' order by cik) issuer_ids,string_agg(distinct share_class_figi,'|' order by share_class_figi) share_ids,
    string_agg(distinct name,'|' order by name) company_names
    from localrefs group by part order by part) to '{work}/reference-coverage.csv' (format csv,header);
    copy (select * from localrefs where n_refs is null or n_refs>1 order by part,d) to '{work}/reference-empty.csv' (format csv,header);
    copy (select part,market,ticker,name,cik,composite_figi,share_class_figi,type,min(d) first_seen,max(d) last_seen,count(*) sessions from localrefs where n_refs=1 group by all order by part,first_seen) to '{work}/local-listings.csv' (format csv,header);""")
    print(db.sql(f"select downloaded,count(*),sum(trade_days),sum(no_ref),sum(multiple_refs),countif(classes>1),countif(ciks>1),countif(name_count>1) from '{work}/reference-coverage.csv' group by 1").fetchall())
    print(db.sql('select count(*) from orig anti join localrefs using(symbol,d)').fetchone())
if __name__=='__main__':
    for op in sys.argv[1:]:
        with duckdb.connect() as db:
            if op in ('stocks','otc'):build(db,op)
            elif op=='cross':cross(db)
