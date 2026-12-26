"""Residual overnight price discontinuities and other possible split dates.
Review large gaps against issuer evidence, never apply a mechanical gap filter.
"""
from inventory import *
import math
def screen(ledger=None):
  with duckdb.connect() as db:
    db.execute("set threads=6;set memory_limit='8GB'")
    if ledger:
        db.execute(f"""create temp table a as select audit,day::varchar eff, product(coalesce(shares,1)) mult,
            sum(coalesce(cash_usd,0)) cash from '{ledger}' where disposition='adjust' group by 1,2""")
    else:
        db.execute(f"""create temp table a as select audit,eff::varchar eff, product(distinct coalesce(shares,1)) mult,
            sum(coalesce(cash,0)) cash from '{work}/action-prices.csv' group by 1,2""")
    db.execute(f"""create temp table gaps as select b.audit,b.ticker,b.part,b.d,b.pc,b.op,b.cl,b.hi,b.lo,b.prev,b.previous,b.previous_part,b.market,coalesce(a.mult,1) mult,coalesce(a.cash,0) cash,
                   round(b.op/b.pc,6) raw_gap,round((b.op*coalesce(a.mult,1)+coalesce(a.cash,0))/b.pc,6) adj,
                   round((b.cl*coalesce(a.mult,1)+coalesce(a.cash,0))/b.pc,6) end_gap
              from '{work}/audit-bars.parquet' b left join a on a.audit=b.audit and a.eff=b.d where b.pc>0;
              copy (select * from gaps where adj not between 0.4 and 2.5 or end_gap not between 0.4 and 2.5 or previous_part!=part order by audit,d) to '{work}/gaps.csv' (header);""")
    for clause in ['adj>=2.5','adj>=5','adj<=0.4','adj<=0.2','previous_part!=part and (adj>=2.0 or adj<.5)']:
        rr=db.sql("select market,count(*),count(distinct audit),sum((pc>=0.02 and op>=0.02)::int) from gaps where "+clause+" group by 1").fetchall()
        print(clause,rr)
    rr=db.sql("""select audit,ticker,d,round(adj,2) from gaps where (market='stocks' or least(pc,op)>=.02) and (adj>=4 or adj<.14)
              and (adj>2 and end_gap>2 or adj<.5 and end_gap<.5) order by adj desc""").fetchall()
    print('sustained',len(rr),' '.join(s+':'+str(a) for k,s,d,a in rr[:48])[:580])
    db.execute(f"""copy (select g.audit,g.ticker,g.d,g.mult,g.adj,g.pc,g.op,g.cl,g.end_gap,g.market,
            arg_max(h.d,abs(ln(h.raw_gap))) near_day,arg_max(h.raw_gap,abs(ln(h.raw_gap))) near_gap from gaps g join gaps h on g.audit=h.audit
            and h.d::date between g.d::date-11 and g.d::date+11
            where g.mult!=1 and (g.adj<0.56 or g.adj>=1.8) and h.raw_gap>0 group by all order by g.ticker,g.d) to '{work}/near-gaps.csv' (header)""")
if __name__=='__main__':screen()

