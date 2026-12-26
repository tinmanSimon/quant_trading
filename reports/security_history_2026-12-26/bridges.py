"""Find the trading intervals inside temporary changes, including OTC suffixes.
Only use a separate price history when the security and non-overlap are corroborated.
"""
from inventory import *
from connections import fields
from itertools import groupby
import pyarrow as pa
def bridge():
    claims={}
    for r in read_csv(work/'inside.csv'):
        if r['criteria']=='name' or r['part'] in ('MMEDV','MRP_WI@2'):continue
        claims[r['part'],r['dt'],r['dt2'],r['ticker']]=r['criteria']
    nodes={r['part']:r for r in read_csv(work/'nodes.csv')}
    external=set()
    if (work/'remote-inside.csv').exists():
        for r in read_csv(work/'remote-inside.csv'):
            p,k=r['parent'],r['part']
            t=nodes[k]['ticker']
            if 'same' in r['evidence'] or t in {'SEVCD','JUPGD','RTCJD','FTRKD','VRMTD','USCTD'}:
                claims[p,r['dt'],r['dt2'],t]=r['evidence']
                external.add(p)
    extra={'CEAD':['CEADD'],'SOBR':['SOBRD'],'WBUY':['WBUYF','WBUYD']}
    with duckdb.connect() as db:
        db.execute(f"create view tape as select * from '{work}/tagged.parquet'")
        for p,tickers in extra.items():
            for t in tickers:
                start,end=db.execute('select min(d),max(d) from tape where ticker=?',[t]).fetchone()
                a,b=db.execute('select max(d) filter(d<?),min(d) filter(d>?) from tape where part=?',[start,end,p]).fetchone()
                assert a and b
                claims[p,a,b,t]='issuer' if p=='WBUY' else 'share'
        assigned=pa.Table.from_pylist([dict(own=p,a=a,b=b,ticker=t,method=m) for (p,a,b,t),m in claims.items()])
        db.execute(f"""copy (select a.own,a.a,a.b,t.ticker,t.part,t.d,t.i,t.market,a.method
         from assigned a join tape t on t.ticker=a.ticker and t.d>a.a and t.d<a.b order by a.own,t.i) to '{work}/inside-positions.csv' (format csv,header)""")
        overlap=db.execute(f"""select distinct x.own,x.d from '{work}/inside-positions.csv' x join read_csv('{work}/parts.csv') p on p.part=x.own join '{work}/days-*.parquet' t on t.symbol=p.local and x.d=t.d""").fetchall()
        assert not overlap,overlap
    rows=read_csv(work/'inside-positions.csv')
    inter=defaultdict(list)
    checked=set()
    taken=set()
    for (p,a,b,k),v in groupby(rows,lambda r:(r['own'],r['a'],r['b'],r['part'])):
        sub=list(v)
        parent,child=nodes[p],nodes[k]
        tt=child['ticker']
        assert child['local']=='' and all(r['market']=='otc' for r in sub),(p,k)
        src='https://massive.com/docs/rest/stocks/tickers/all-tickers'
        urls=json.load(open(root/'sources.json'))
        src=urls.get({'AUVI':'auvi','MOND':'mond','VINO':'vinoq','WBUY':'wbuy','QTI':'qtih','SRNE':'srneq2','UNAM':'unamq2','ALUR':'alur'}.get(p),src)
        shared=sorted((fields(parent['composite_figi'])&fields(child['composite_figi']))|(fields(parent['share_class_figi'])&fields(child['share_class_figi'])))
        assert shared or p=='WBUY' or p in external,(p,k)
        for r in sub:
            assert (p,r['d']) not in taken,(p,r)
            taken.add((p,r['d']))
        checked.add((p,a,b,tt))
        inter[p].append(dict(parent=p,prev=a,following=b,child=k,ticker=tt,first=sub[0]['d'],last=sub[-1]['d'],sessions=len(sub),identifiers='|'.join(shared),source=src))
    assert set(claims)==checked
    links=[r for p,v in sorted(inter.items()) for r in v]
    reserved={r['child'] for r in links}
    for child in reserved:
        rr=[r for r in links if r['child']==child]
        assert sum(r['sessions'] for r in rr)==int(nodes[child]['sessions']),(child,rr,nodes[child]['sessions'])
    save(root/'temporary-tickers.csv',links)
    tasks=sorted([(nodes[s]['ticker'],tf,nodes[s]['first'],nodes[s]['last']) for tf in ('1d','15m') for s in reserved])
    (work/'inside-tasks.json').write_text(json.dumps(tasks))
    print('Inside',len(inter),'securities',len(claims),'claims',len(reserved),'quotes',len(rows),len(tasks),'price requests')
    return inter,reserved
if __name__=='__main__':bridge()
