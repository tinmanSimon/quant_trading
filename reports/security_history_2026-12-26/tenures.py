"""Find changes of symbol on the dates on which prices actually exist, across the full market.
Each contiguous window has its own identifier until evidence connects it to another one.
"""
from market_tape import *
from connections import norm,kind,clean,events,fields,ref_details,diff
from collections import defaultdict
from datetime import date
import bisect
def generate(db):
    use(db)
    if 'expand' in sys.argv:
        db.execute(f"create or replace view parts as select * from read_csv('{work}/extended.csv',all_varchar=true);")
    # Force previously verified reuse boundaries. Do not join remote quotes across a
    # local window. Extra observations are candidates for an extension, not appended by default.
    db.execute(f"""
    create temp table edges as
       select ticker,part,first,last,lag(last) over w ends_before,lead(first) over w starts_after
       from parts window w as(partition by ticker order by first);
    create temp table mapped as select t.*,p.part as label
    from tape t left join edges p on p.ticker=t.ticker and t.d>=p.first and t.d<=p.last;
    -- The grouped endpoint splits CETY into listed and OTC on the day of its uplisting.
    -- The single-symbol OHLCV file is the source of truth there.
    delete from mapped where ticker='CETY' and d='2023-03-23' and market='otc';
    """)
    # Assign all local quotes to their validated window and partition otherwise
    # unheld symbols at discontinuities in listing, identifiers, or coverage.
    db.execute(f"""copy (
      with outside as(
        select *,lag(i) over w as prior_i,lag(label) over w prior_label,
           lag(name) over w old_name,lag(market) over w old_market,
           lag(cik ignore nulls) over w old_cik,lag(share_class_figi ignore nulls) over w old_figi
        from mapped window w as(partition by ticker order by i)
      ), partitioned as(
        select *,case when label is not null then label
          else '$'||ticker||'@'||max(case when prior_i is null or prior_label is not null
                or (ticker='HR' and d='2022-07-21') or (ticker='XPER' and d='2022-10-03')
                or (ticker='SAFE' and d='2023-03-31')
                or (i-prior_i>=18 and (old_name is distinct from name or i-prior_i>130))
                or (share_class_figi!=old_figi and cik is distinct from old_cik and old_name!=name)
                or (i-prior_i>3 and share_class_figi!=old_figi)
                or (i-prior_i>4 and old_cik!=cik and old_name!=name)
                then d end) over(partition by ticker order by i) end part
         from outside
      ) select part,d,i,ticker,market,op,cl,name,cik,composite_figi,share_class_figi,type,primary_exchange
      from partitioned order by ticker,d) to '{work}/tagged.parquet' (format parquet,compression zstd);
      create view tagged as from '{work}/tagged.parquet';
      copy (select part,any_value(ticker) ticker,min(d) first_seen,max(d) last_seen,count(*) sessions,
        arg_min(op,d) first_open,arg_max(cl,d) last_close,arg_min(name,i) first_name,arg_max(name,i) last_name,
        arg_min(market,i) first_market,arg_max(market,i) last_market,arg_min(type,i) first_type,arg_max(type,i) last_type,
        arg_min(primary_exchange,i) first_exchange,arg_max(primary_exchange,i) last_exchange,
        string_agg(distinct name,'|' order by name) "name",string_agg(distinct cik,'|' order by cik) cik,
        string_agg(distinct composite_figi,'|' order by composite_figi) composite_figi,
        string_agg(distinct share_class_figi,'|' order by share_class_figi) share_class_figi,
        string_agg(distinct type,'|' order by type) "type",min(d) filter(market='otc') as otc_first,
        max(d) filter(market='otc') as otc_last,max(d) filter(market='stocks') as us_last,
        min(d) filter(market='stocks') as us_first
        from tagged group by part order by part)
        to '{work}/tenures.csv' (format csv,header);
    """)
def node_rows():
    local={r['part']:r for r in read_csv(work/('extended.csv' if 'expand' in sys.argv else 'parts.csv'))}
    nodes={}
    for r in read_csv(work/'tenures.csv'):
        p=local.get(r['part'])
        if p:
            for field in ('name','cik','composite_figi','share_class_figi','type'):
                r[field]='|'.join(sorted(fields(r[field])|fields(p[field])))
            for field in ('first_name','last_name','first_open','last_close'):
                if not r[field]:r[field]=p[field]
            r.update(first=p['first'],last=p['last'],local=p['local'],downloaded=p['downloaded'])
        else:r.update(first=r['first_seen'],last=r['last_seen'],local='',downloaded='')
        nodes[r['part']]=r
    for part,p in local.items():
        if part in nodes:continue
        row={k:p.get(k,'') for k in next(iter(nodes.values()))}
        row.update(first_type=p['type'],last_type=p['type'],sessions='0')
        nodes[part]=row
    if 'expand' in sys.argv:
        # A stray overlapping CABR quote appeared on the final CBRA OTC
        # trading day. As stated in Caring Brands' 10-K, Nasdaq opened on the
        # 13th. Preserve all earlier CBRA prints and keep the duplicate raw only.
        a=nodes['CABR']
        assert a['first']=='2025-11-12' and a['us_first']=='2025-11-13'
        a.update(first='2025-11-13',first_seen='2025-11-13',first_open='3.01',
                 sessions=str(int(a['sessions'])-1),first_market='stocks',first_exchange='XNAS',otc_first='',otc_last='')
    assert all(nodes)
    save(work/'nodes.csv',list(nodes.values()))
    return nodes
def classify(r):
    s=r['ticker']
    t=r['type']
    return kind(r['last_name'],t)
def proposals(nodes):
    # For performance, index plausible continuations by issuer, stock identifier, and issuer name.
    ends=defaultdict(set)
    starts=defaultdict(set)
    ids=defaultdict(set)
    sec=defaultdict(set)
    issuers=defaultdict(set)
    roots=defaultdict(set)
    byname=defaultdict(set)
    symbols=defaultdict(set)
    ds=days()
    for s,r in nodes.items():
        symbols[r['ticker']].add(s)
        if not r['first_open'] or not float(r['first_open'])>0:continue
        for value in fields(r['share_class_figi'])|fields(r['composite_figi']):
            ids[value].add(s)
        for value in fields(r['cik']):issuers[value].add(s)
        for n in fields(r['name']):
            k=norm(n)
            if len(k)>=3:roots[k].add(s)
            byname[clean(n)].add(s)
    candidates=defaultdict(set)
    for reason,values,cap in [('security',ids,30),('issuer',issuers,30),('name',byname,22),('stem',roots,16)]:
        for value,syms in values.items():
            if len(syms)>cap:continue
            for x in syms:
                for y in syms:
                    if x==y or nodes[x]['ticker']==nodes[y]['ticker']:continue
                    a,b=nodes[x],nodes[y]
                    gap=diff(b['first'],a['last'])
                    if -5<=gap<=(185 if reason=='security' else 56 if reason!='stem' else 16):candidates[x,y].add(reason)
    for (x,y,d),reasons in events().items():
        for k in symbols[x]:
            for l in symbols[y]:
                a,b=nodes[k],nodes[l]
                if -7<=diff(d,a['last'])<=55 and -7<=diff(b['first'],d)<=55:candidates[k,l].update(reasons)
    # Some delisted tickers acquire OTC suffixes, other evidence is still required.
    for s,r in nodes.items():
        if r['last_market']!='stocks':continue
        for postfix in ('Q','F','Y','D','Z'):
            for y in symbols[r['ticker']+postfix]:
                if nodes[y]['first_market']=='otc' and -3<=diff(nodes[y]['first'],r['last'])<60:candidates[s,y].add('suffix')
    for row in read_csv(work/'local-proposals.csv'):
        candidates[row['old'],row['new']].add('local')
    values=[]
    for (x,y),reasons in sorted(candidates.items()):
        a,b=nodes[x],nodes[y]
        if not a['last_close'] or float(a['last_close'])<=0 or not b['first_open']:continue
        k=kind(a['last_name'],a['last_type']);l=kind(b['first_name'],b['first_type'])
        if reasons<={'stem','issuer'} and (k!=l or (k=='E' and 'stem' not in reasons)):continue
        if not a['local'] and not b['local'] and not reasons&{'security','events','secondary','name'} and not ('issuer' in reasons and k==l and 0<diff(b['first'],a['last'])<=7):continue
        gap=diff(b['first'],a['last'])
        miss=bisect.bisect_left(ds,b['first'])-bisect.bisect_right(ds,a['last'])
        ratio=round(float(b['first_open'])/float(a['last_close']),6)
        pr=ref_details(a,b)
        values.append(dict(old=x,new=y,source=a['ticker'],target=b['ticker'],last=a['last'],first=b['first'],gap=gap,missed=miss,ratio=ratio,prev_kind=k,next_kind=l,prev_market=a['last_market'],market=b['first_market'],evidence='|'.join(sorted(reasons)),**pr,previous_name=a['last_name'],next_name=b['first_name']))
    save(work/'temporal-proposals.csv',values)
    print('nodes',len(nodes),'local',sum(bool(r['local']) for r in nodes.values()),'candidates',len(values))
    print(Counter((not r['old'].startswith('$'),not r['new'].startswith('$'),'security' in r['evidence']) for r in values))
if __name__=='__main__':
    if 'reuse' not in sys.argv:
        with duckdb.connect() as db:generate(db)
    proposals(node_rows())
