"""Compare single-name unadjusted daily observations to Massive's grouped market endpoint."""
from inventory import duckdb,root,work,json,read_csv

def compare():
    revised=(work/'audit-bars-revised.parquet').exists()
    target='daily-vs-grouped-final' if revised else 'daily-vs-grouped'
    with duckdb.connect() as db:
        db.execute("set threads=6;set memory_limit='6GB';set preserve_insertion_order=false")
        db.execute("""create temp table compared as
            select p.audit,p.ticker,p.d,p.market,p.op,p.hi,p.lo,p.cl,p.vol,g.op as grouped_open,g.hi as grouped_high,
                g.lo as grouped_low,g.cl as grouped_close,g.vol as grouped_volume
            from read_parquet(?) p left join read_parquet(?) g
               on p.ticker=g.ticker and p.market=g.market and p.d=g.d""",
            [str(work/('audit-bars-revised.parquet' if revised else 'audit-bars.parquet')),str(work/'*-tape.parquet')])
        counts=db.sql('select count(*),count(grouped_close) from compared').fetchone()
        assert counts==(6464312,6464312),counts
        db.execute("""create temp table differences as select *,
             abs(op-grouped_open) open_amount,abs(cl-grouped_close) close_amount,
             abs(lo-grouped_low) low_amount,abs(hi-grouped_high) high_amount,
             abs(vol-grouped_volume) volume_diff
             from compared where (op,hi,lo,cl,vol) is distinct from
                 (grouped_open,grouped_high,grouped_low,grouped_close,grouped_volume)""")
        db.execute("""copy (select * from differences order by close_amount desc, open_amount desc,
            greatest(high_amount,low_amount) desc,volume_diff desc,ticker,d)
            to ? (format csv, header)""",[str(root/(target+'.csv'))])
        q=db.execute("""select count(*) differing,countif(open_amount>0) open_differences,
             countif(close_amount>0) close_differences,countif(high_amount>0) high_differences,
             countif(low_amount>0) low_differences,countif(volume_diff>0) volume_differences,
             countif(greatest(open_amount,close_amount,low_amount,high_amount)>0.00005) price_over_00005,
             countif(greatest(open_amount,close_amount,low_amount,high_amount)>0.01) price_over_one_cent,
             countif(volume_diff>1) volume_over_one from differences""")
        result=dict(sessions=counts[0],source='https://massive.com/docs/rest/stocks/aggregates/daily-market-summary',
                    **dict(zip([c[0] for c in q.description],q.fetchone())))
        print(result)
        assert len(read_csv(root/(target+'.csv')))==result['differing']
        (root/(target+'.json')).write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':compare()
