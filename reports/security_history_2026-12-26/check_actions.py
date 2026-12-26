"""Recalculate the action ledger independently from the reviewed payouts.

Use U.S. dollars per earlier share, actual preceding daily observations, and
the most recent ECB fixing strictly before an ex-date. Check support, grouping,
normalization, the pinned master, and the absence of factors on report-only items.
"""
from inventory import build_data, read_csv, root, work
from datetime import datetime
from collections import Counter, defaultdict
from decimal import Decimal as D, localcontext
import json
from pathlib import Path
from bisect import bisect_left
from zoneinfo import ZoneInfo
import math
import pyarrow.parquet as pq

def near(a,b):
    if not math.isclose(float(a),float(b),rel_tol=1e-14,abs_tol=1e-18):
        raise AssertionError((a,b))

def distribution_values():
    """Recreate all the price-only marks from independent tape rows and provider ratios."""
    if not (root/'priced-distributions.csv').is_file():return {}
    import duckdb
    prices=read_csv(root/'priced-distributions.csv')
    raw=read_csv(root/'audited-events.csv')
    split={(x['audit'],x['ex_date']):D(x['reported_shares']) for x in raw
            if x['type']=='in_kind' and x['reported_shares']}
    lookup={(p['mark_symbol'],p['mark_date']) for p in prices if p['mark_symbol']}
    with duckdb.connect() as db:
        quotes={(t,d):(D(str(o)),D(str(c)),D(str(v))) for t,d,o,c,v in db.execute(
          "select ticker,d,op,cl,vol from read_parquet(?) where ticker in (select unnest(?)) and d in (select unnest(?))",
          [str(work/'*-tape.parquet'),list({t for t,d in lookup}),list({d for t,d in lookup})]).fetchall()}
    values={}
    for r in prices:
        k=r['audit'],r['ex_date']
        assert k not in values
        prior=D(r['prior'])
        if r['method']=='vendor price factor':
            amount=prior-prior/split[k]
        else:
            op,cl,volume=quotes[r['mark_symbol'],r['mark_date']]
            assert volume==D(r['mark_volume'])>0
            if r['method']=='ex-distribution parent close':
                assert r['mark_date']==r['prior_date']<k[1] and D(r['mark'])==cl
                amount=prior-cl
            else:
                num,_,den=r['units'].partition('/')
                count=D(num)/D(den or '1')
                if r['method']=='regular open reinvestment':
                    assert r['mark_date']==k[1] and D(r['mark'])==op
                    amount=prior*op*count/(D(r['opening'])+op*count)
                else:
                    assert r['method'] in ('convertible share equivalent','distributed security close')
                    assert r['mark_date']<=r['prior_date']<k[1] and D(r['mark'])==cl
                    amount=count*cl*{'CENT':D('.8'),'LBTYB':D('.1')}.get(r['symbol'],D(1))
        near(amount,r['value_usd'])
        values[k]=amount
    return values

def run():
    base=root/'published'
    info=json.loads((base/'published.json').read_text())
    envelope=json.loads((build_data/'corporate_actions'/f"{info['snapshot']}.json").read_text())
    snap=envelope['snapshot']
    assert envelope['checksum']==info['snapshot'] and snap['security_master']==info['master']
    ids={r['security_id']:r['audit'] for r in read_csv(base/'histories.csv')}
    assert len(ids)==len(snap['coverage'])
    assert {r['symbol'] for r in snap['coverage']}==set(ids)
    assert all(r['symbol']==r['security_id'] and r['status']=='complete' and r['source_basis']=='unadjusted'
               and r['end']==snap['reference_date'] for r in snap['coverage'])
    events=defaultdict(dict)
    distributions=distribution_values()
    skipped=set()
    for e in snap['events']:
        assert e['security_id']==e['symbol'] and e['status']=='apply'
        t=datetime.fromisoformat(e['effective_at']).astimezone(ZoneInfo('America/New_York'))
        assert t.hour==t.minute==t.second==t.microsecond==0
        key=(ids[e['symbol']],t.date().isoformat())
        if e['share_ratio'] is not None:
            kind='share'
            assert e['cash_amount'] is None and e['event_type'] in ('stock_dividend','forward_split','reverse_split')
        elif e['cash_amount'] is not None:
            kind='cash'
            assert e['event_type'] in ('cash_dividend','special_cash_dividend') and e['currency']=='USD'
        elif e['event_type']=='priced_in_kind_distribution':
            kind='distribution'
            assert 0<e['price_factor']<1 and e['source_ref'] and e['details']
        else:
            assert e['price_factor'] is None and e['event_type'].startswith('reported_')
            skipped.add((*key,e['event_id']))
            continue
        assert kind not in events[key]
        events[key][kind]=e
    grouped=defaultdict(list)
    fx={r['Date']:r for r in read_csv(root/'ecb.csv')}
    days=sorted(fx)
    counts=Counter()
    for r in read_csv(root/'audited-events.csv'):
        k=r['audit'],r['ex_date']
        counts[r['disposition']]+=1
        if r['disposition']=='disclose':
            skipped.remove((*k,'reported-'+r['id']))
        if r['disposition']=='adjust':
            grouped[k].append(r)
    assert not skipped
    terms=defaultdict(list)
    for r in read_csv(root/'actions.csv'):
        terms[r['audit']].append(r)
    assert sum(map(len,terms.values()))==len(grouped)==len(events)
    files={r['audit']:build_data/r['path'] for r in read_csv(base/'inputs.csv') if r['tf']=='1d'}
    fx_counts=Counter()
    stats=Counter()
    simultaneously=[]
    for audit,rows in terms.items():
        frame=pq.ParquetFile(files[audit]).read(columns=['timestamp','open','close'],use_threads=False)
        dates=frame['timestamp'].cast('date32').to_numpy().astype(str)
        pc=frame['close'].to_numpy()
        op=frame['open'].to_numpy()
        reference=None
        last_index=-1
        for r in sorted(rows,key=lambda x:x['ex_date']):
            k=audit,r['ex_date']
            i=bisect_left(dates,k[1])
            assert 0<i<len(dates) and dates[i-1]==r['prior_date'] and dates[i]==r['day'],k
            near(pc[i-1],r['close'])
            near(op[i],r['op'])
            if last_index!=i:
                reference=D(str(pc[i-1]))
            else:
                stats['multiple_ex_dates_between_quotes']+=1
            near(reference,r['prior'])
            last_index=i
            if r['day']!=r['ex_date']:stats['ex_dates_before_next_quote']+=1
            selected=grouped.pop(k)
            assert sorted(x['id'] for x in selected)==sorted(r['ids'].split('|'))
            ratio,amount,distribution=D(1),D(0),D(0)
            for x in selected:
                if x.get('distribution_usd'):
                    distribution+=D(x['distribution_usd'])
                if x['shares']:
                    ratio*=D(x['shares'])
                if x['cash']:
                    code=x['currency']
                    usd=D(x['cash'])
                    if code!='USD':
                        prior=days[bisect_left(days,k[1])-1]
                        assert x['fx_date']==prior<k[1]
                        fix=fx[prior]
                        fx_rate=D(fix['USD'])/(D(1) if code=='EUR' else D(fix[code]))
                        near(fx_rate,x['fx_rate'])
                        usd*=fx_rate
                        fx_counts[code]+=1
                    near(usd,x['cash_usd'])
                    amount+=usd
            assert ratio>0 and amount+distribution>=0
            liquidation=any(x['type']=='liquidation' for x in selected)
            if liquidation:
                assert amount>0 and not distribution and dates[i]==k[1]
                remaining=D(str(pc[i]))*ratio
                near(remaining,r['residual_value'])
                gross_return=(amount+remaining)/reference
                expected=D(str(pc[i]))/gross_return
                expected_cash=expected*ratio/reference
                stats['reinvested_liquidations']+=1
            else:
                assert reference>amount+distribution and not r.get('residual_value')
                expected=(reference-amount-distribution)/ratio
                expected_cash=(reference-amount)/reference
            near(distribution,r.get('distribution_usd') or 0)
            near(distribution,distributions.pop(k,D(0)))
            near(ratio,r['shares'])
            near(amount,r['cash_usd'])
            near(expected/reference,r['price_factor'])
            near(expected_cash,r['cash_factor'])
            e=events.pop(k)
            multiplier=1.
            if ratio!=1:
                share=e.pop('share')
                near(ratio,share['share_ratio'])
                near(1/ratio,share['price_factor'])
                multiplier*=share['price_factor']
                stats['share_changes']+=1
            if amount!=0:
                cash=e.pop('cash')
                near(reference,cash['reference_close'])
                near(amount,cash['cash_amount'])
                near(expected_cash,cash['price_factor'])
                if liquidation:near(remaining,cash['residual_value'])
                else:assert cash.get('residual_value') is None
                multiplier*=cash['price_factor']
                stats['cash_entitlements']+=1
            if distribution:
                px=e.pop('distribution')
                near(px['reference_close'],reference-amount)
                near(px['price_factor'],1-distribution/(reference-amount))
                multiplier*=px['price_factor']
                stats['priced_in_kind']+=1
                if amount or ratio!=1:stats['in_kind_plus_other']+=1
            if amount!=0 and ratio!=1:
                simultaneously.append(k)
            near(multiplier,expected/reference)
            assert not e
            reference=expected
    assert not grouped and not events and not distributions
    stats['securities_with_adjustments']=len(terms)
    stats['simultaneous']=len(simultaneously)
    result=dict(snapshot=info['snapshot'],records=counts,totals=stats,fx=fx_counts,
                mismatches=0,simultaneous=simultaneously)
    print(stats,fx_counts,counts,flush=True)
    (root/'checked-actions.json').write_text(json.dumps(result,indent=2)+'\n')

if __name__=='__main__':
    with localcontext() as ctx:
        ctx.prec=42
        run()
