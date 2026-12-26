"""Consolidate dated references into local evidence, without assuming the current use of a ticker is historical."""
from inventory import work,root,before,read_csv,symbols,save
from references import snap,old,cached,FIELDS,days
from collections import defaultdict, Counter
import gzip,json,sys,duckdb,os
import pyarrow as pa,pyarrow.parquet as pq
from datetime import date
keys=['ticker','name','cik','composite_figi','share_class_figi','market','primary_exchange','type']
def gather():
    schema=pa.schema([(k,pa.string()) for k in ['d',*keys,'source']])
    def put(rows,writer):
        writer.write_table(pa.Table.from_pylist(rows,schema=schema))
    with pq.ParquetWriter(work/'records.tmp',schema,compression='zstd') as writer:
        for path in sorted(snap.glob('*.json.gz')):
            page=json.load(gzip.open(path))
            d=page['key'][2]
            put([dict(r,d=d,source='monthly') for r in page['results']],writer)
        allrows=[dict(row,d=r['date'],source='prior') for r in cached(old) for row in r.get('results',[])]
        for path in sorted(work.glob('*.jsonl')):
            if path.stem in ('events','monthly'):continue
            for r in cached(path):
                if 'key' not in r or r['key'][0] not in ('ticker','cik','search','composite_figi','share_class_figi'):continue
                for row in r.get('results',[]):allrows.append(dict(row,d=r['key'][2],source=path.stem))
        put(allrows,writer)
    os.replace(work/'records.tmp',work/'records.parquet')
def sql():
    db=duckdb.connect(':memory:')
    db.execute(f"""set threads=6;create view records as select * from '{work}/records.parquet';
    create view uni as select * from read_csv('{work}/universe.csv',all_varchar=true);
    create temp table obs as select distinct local,downloaded,first,last,d,records.* exclude(d,source) from records join uni using (ticker) where d between first and last;
    create temp table stats as select local,any_value(ticker) ticker,any_value(downloaded) downloaded,min(d) first_seen,max(d) last_seen,count(distinct d) refs, {','.join('string_agg(distinct '+k+",'|' order by "+k+') as '+k+',count(distinct '+k+') n_'+k for k in keys[1:])} from obs group by local;
    """)
    return db
def overview():
    with sql() as db:
        print(db.sql("select downloaded,count(*),countif(n_cik>1) cik_conflict,countif(n_composite_figi>1) figi_conflict,countif(n_type>1) type_conflict,countif(n_cik+n_composite_figi=0) no_id,countif(n_name>1) multiple_names from stats group by downloaded").fetchall())
        print(db.sql("select downloaded,count(*),countif(first_seen=first),countif(last_seen=last),countif(first_seen is null) from uni left join stats using(local,downloaded) group by downloaded").fetchall())
        db.execute(f"copy (select * from stats order by local) to '{work}/stats.csv' (format csv,header)")
        db.execute(f"""copy (select local,downloaded,first,last,first_seen,last_seen,cik,composite_figi,share_class_figi,type,market,name from stats join uni using(local,downloaded) where n_cik>1 or n_composite_figi>1 or n_share_class_figi>1 or n_type>1 order by local) to '{work}/review.csv' (format csv,header)""")
        db.execute(f"""copy (select local,d,ticker,name,cik,composite_figi,share_class_figi,type,market,primary_exchange from obs where local in (select local from stats where n_cik>1 or n_composite_figi>1 or n_share_class_figi>1 or n_type>1) qualify row_number() over (partition by local,name,cik,composite_figi,share_class_figi,type,market,primary_exchange order by d)=1 order by local,d) to '{work}/changes.csv' (format csv,header)""")
if __name__=='__main__':
    if 'reuse' not in sys.argv:gather()
    overview()
