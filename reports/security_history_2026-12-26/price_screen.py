"""Find changes of identity or price basis that a ticker-only series might hide."""
from inventory import work,root,before,read_csv,symbols,save
from collections import defaultdict, Counter
import json,sys,duckdb,os
from pathlib import Path
import pyarrow as pa
from datetime import date
def screen(work,prices,snapshot,output):
    events=json.load(open(snapshot))['snapshot']['events']
    actions=pa.Table.from_pylist([{'symbol':e['symbol'],'day':date.fromisoformat(e['effective_at'][:10]),'factor':e.get('price_factor') or 1.0,'kind':e['event_type']} for e in events])
    with duckdb.connect() as db:
        db.execute(f"""set threads=6;create temp table bars as select *,lag(d) over w prev_day,lag(cl) over w pc from '{prices}' window w as(partition by symbol order by d);
          create temp table factors as select b.symbol,b.d,product(a.factor) as k,string_agg(a.kind,',') kinds from bars b join actions a on b.symbol=a.symbol and a.day>b.prev_day and a.day<=b.d group by all;
          copy(with changes as(select symbol,prev_day,d,d-prev_day as gap,pc,op,coalesce(k,1.0) factor,op/pc/factor ratio,kinds from bars left join factors using(symbol,d) where prev_day is not null) select * from changes where gap>=21 or ratio>1.33 or ratio<0.75 or factor!=1 order by symbol,d) to '{output}' (header,format csv)""")
if __name__=='__main__':
    screen(work,work/'days-1d.parquet',next(Path('data/corporate_actions').glob('d708fcbe*.json')),work/'breaks.csv')
    stats={r['local']:r for r in read_csv(work/'stats.csv')}
    rows=[r for r in read_csv(work/'breaks.csv') if (float(r['ratio'])>1.65 or float(r['ratio'])<.60) and (int(stats.get(r['symbol'],{}).get('n_name',0))>1 or int(stats.get(r['symbol'],{}).get('n_share_class_figi',0))>1)]
    print(len(rows),len(set(r['symbol'] for r in rows)))
    save(work/'distortions.csv',rows)
    print(' '.join(r['symbol']+'-'+r['d'][2:7]+':'+str(round(float(r['ratio']),2)) for r in rows if int(stats[r['symbol']]['n_share_class_figi'])>1 or int(r['gap'])>=25)[:1150])
