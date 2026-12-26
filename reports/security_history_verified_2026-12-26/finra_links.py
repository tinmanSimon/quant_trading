"""Look for overlooked inter-market quotations and temporary OTC codes."""
from check_finra import *
import re
def candidates():
    events,_=selected()
    names=defaultdict(list)
    for r in read_csv(work/'timeline.csv'):
        names[r['ticker']].append(r)
    def overlaps(t,d,extra):
        return [r for r in names.get(t,()) if (date.fromisoformat(r['first'])-d).days<=extra and (d-date.fromisoformat(r['last'])).days<=extra]
    possible=[]
    excluded={'MC','INC','NSDQ','NASDAQ','AMEX','OTC','NYSE','US','LLC','THE','FROM','ON','TO','OTCQX','ADR','QX','FOR','AT','TY','SEE','CQ','NEW','BB','BY','IT','CUSIP','QT','NA','RE','EX','DT','W','A','NG','STOCK','MARKET','OR','MOVE','AS'}
    for r in events:
        if not active(r) or not r['exDate']:continue
        d=date.fromisoformat(day(r['exDate']))
        if d<date(2021,12,31) or d>date(2026,12,24):continue
        a,b=r['oldSymbolCode'],r['newSymbolCode']
        for left,right in ((a,b),(b,a)):
            if not right or not left or left==right:continue
            for row in overlaps(left,d,120):
                if not overlaps(right,d,120):
                    possible.append((r,d,row,right,'previous' if left==b else 'next','direct'))
        text=r['commentText'] or ''
        # A delisting can use an unrelated-looking OTC code. FINRA often
        # records the national ticker only in the addition or deletion note.
        if r['dailyListEventCode'] not in ('SA','SD'):continue
        for other in set(re.findall(r'(?<![A-Z])([A-Z][A-Z.]{0,6})(?![a-zA-Z])',text)):
            if other in excluded or other in (a,b) or not a:continue
            for left,right in ((a,other),(other,a)):
                for row in overlaps(left,d,220):
                    if not overlaps(right,d,220):
                        side='next' if (left==other)==(r['dailyListEventCode']=='SA') else 'previous'
                        possible.append((r,d,row,right,side,'reference'))
    leads=[]
    for r,d,row,other,side,kind in possible:
        leads.append(dict(id=r['OTCDailyListID'],ex=d.isoformat(),ticker=row['ticker'],key=row['audit'],first_=row['first'],last_=row['last'],name_=row['last_name'],candidate=other,side=side,kind=kind,comment=r['commentText']))
    save(work/'finra-candidates.csv',leads)
    sql=f"""with tape as (from '{work}/otc-tape.parquet' union all from '{work}/stocks-tape.parquet')
      select a.id,a.ticker,a.candidate,a.key,a.ex,a.side,a.kind,min(d) first_seen,max(d) last_seen,count(*) sessions,
        first(t.name order by d) candidate_name,a.name_ first_name,a.comment
        from read_csv_auto('{work}/finra-candidates.csv',all_varchar=true) a join tape t on t.ticker=a.candidate
        where d::date between ex::date-220 and ex::date+220
          and (side='next' and d>last_ or side='previous' and d<first_)
          and not exists(select 1 from read_csv_auto('{work}/timeline.csv',all_varchar=true) x where x.ticker=a.candidate and d between x.first and x.last)
        group by all order by 1"""
    with duckdb.connect() as db:
        db.execute(f"copy ({sql}) to '{work}/finra-possible.csv' (format csv, header)")
    print(len(leads),len(read_csv(work/'finra-possible.csv')))
if __name__=='__main__':candidates()

