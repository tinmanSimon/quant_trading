"""Issuer totals and amounts reconciled against the vendor's ambiguous cash records.
No general duplicate suppression. Assertions refer to these frozen inputs only.
"""
import json,csv
from collections import defaultdict, Counter
from decimal import Decimal as D
from datetime import date
from inventory import work,root,read_csv,save
from link_screen import ledger
urls=json.load(open(root/'sources.json'))
def reviews():
    split,div=ledger()
    rows={}
    def decision(t,d,expected,amount,source,why):
        actual=sorted(D(r['cash_amount']) for r in div[t] if r['ex_dividend_date']==d)
        if expected is not None:assert sorted(D(str(x)) for x in expected)==actual,(t,d,expected,actual)
        assert actual and (t,d) not in rows
        rows[t,d]=dict(ticker=t,day=d,vendor_records=len(actual),reported='|'.join(map(str,actual)),amount=str(amount),source=urls.get(source,source),reason=why)
    for r in json.load(open('src/data_pipeline/corporate_actions/providers/issuer_cash_totals.json')):
        t,d=r['symbol'],r['day']
        if t in {'AAXJ','AIA','CAMT','EEMA','KBWD','LDEM','MCHI'}:
            decision(t,d,None,r['amount'],r['source'],'Published cash total overrides the sum of unverified vendor components.')
    for d,amt,ref in [('2022-10-14','0.03','alps4'),('2022-11-15','0.03','alps5'),('2022-12-15','0.03','alps5'),('2023-02-13','0.0315','alps2')]:
        decision('ALPS',d,[amt,amt],amt,ref,'Alpine Summit paid one monthly distribution per subordinate voting share.')
    decision('ALPS','2023-01-13',[.0315],.0315,'alps','One January distribution. Use the US ex-date preceding the January 16 holiday.')
    decision('ALPS','2023-01-16',[.0315],0,'alps','Duplicate leg of January 13 with the same record and payment dates. US market closed.')
    for t,d,amt,ref in [
        ('MBINL','2024-12-13',.196,'mbinl'),('VLYPN','2024-09-13',.320833,'vlypnC'),
        ('OXLCM','2026-04-16',.240625,'oxlcmC'),('TEL','2024-11-22',.65,'tel'),
        ('QQQY','2024-07-01',.6573,'qqqy'),('NZAC','2022-06-01',.258356,'nzac'),
        ('SATS','2026-11-06',.871,'satsdose')]:
        decision(t,d,[amt,amt],amt,ref,'One distribution. The same entitlement was reported twice.')
    for t,amt,ref in [('OCCIN',.109375,'occin'),('OCCIM',.1640625,'occim'),('SATS',.0658,'SATS2'),('FCX',.075,'fcx')]:
        dates=Counter(r['ex_dividend_date'] for r in div[t])
        for d,n in dates.items():
            if n==1 or (t=='SATS' and d=='2026-11-06'):continue
            val=.15859375 if t=='OCCIM' and d=='2024-10-21' else amt
            if t=='FCX':
                decision(t,d,[val,val],.15,'fcx'+d[2:4] if d[:4]<'2026' else ref,'Base and variable dividends of equal size are separate benefits.')
            else:
                decision(t,d,[val,val],val,ref,('One payment per business day.' if t=='SATS' else 'One dividend per month for this preferred share series.'))
    decision('STRK','2025-03-14',[1.24444444,1.24],1.24444444,'strkD','One first dividend. Retain the precise vendor amount. The declaration rounds to two decimals.')
    for t,d,amts,total,ref in [
        ('F','2025-02-18',[.15,.15],.30,'fordC'),('OBDE','2024-12-31',[.52,.35],.87,'obde'),
        ('PGR','2025-01-10',[4.50,.1],4.60,'divpgr'),('PGR','2026-01-02',[13.50,.1],13.60,'pgr'),
        ('WVFC','2024-05-10',[.10,.04],.14,'wvfc3'),('WVFC','2025-05-12',[.1,.04],.14,'wvfc3'),
        ('WVFC','2026-05-11',[.1,.08],.18,'wvfc3')]:
        decision(t,d,amts,total,ref,'Regular plus additional payment. Deduct the total once on the ex-date.')
    decision('OPNW','2026-10-01',[1.5],1.5,'OPNW','Preceding close is VRME after the September 29 reverse split. Cash is quoted per new share.')
    decision('GTOQ','2026-02-23',[.11977],.11977,'iyhf','First trade as GTOQ. Apply to the same fund under IHYF using the February 20 close.')
    for day in ('03-30','06-29','12-29'):
        decision('CIXX','2022-'+day,[.18,.18],.18,'cix2','One Canadian-dollar distribution per common share.')
    decision('CIXX','2022-09-28',[.18],0,'cix2','Same September 30 record and payment. Do not count this twice.')
    decision('CIXX','2022-09-29',[.18],.18,'cix3','NYSE ex-date of the September 30 distribution.')
    for d in ('2026-07-31','2026-08-03'):
        decision('MDV',d,[.1],.1,'mdv','The July and August dividends have one payment date but separate entitlements.')
    # The issuer specifies prior DTC business days for weekends/holidays. Confirmed
    # aggregate November 10 ex-date at Morningstar (Veterans Day traded but did not settle).
    totals=defaultdict(D)
    original={}
    for r in div['STRC']:
        if not r['record_date'].startswith('2026-11-'):continue
        d=r['ex_dividend_date']
        number=int(r['record_date'][-2:])
        if number in {7,8,11,14,15,21,22,26,28,29}:
            dest='2026-11-%02d'%next(k for k in (27,25,20,13,10,6) if k<number)
        else:dest=d
        amt=D(r['cash_amount'])
        assert d not in original
        original[d]=amt
        totals[dest]+=amt
    assert len(original)==30 and sum(totals.values())==D(1) and totals['2026-11-10']==D('.06')
    for d,a in sorted(original.items()):
        decision('STRC',d,[a],totals[d],'strcvets3' if d[-2:] in {'10','11'} else 'strcex','One calendar-day dividend per record date. Combine amounts on the same effective Nasdaq ex-date.')
    return rows
if __name__=='__main__':
    rows=reviews()
    save(root/'payout-review.csv',[rows[k] for k in sorted(rows)])
    print('Reviewed',len(rows),Counter(k for k,d in rows))
    for r in read_csv(work/'unresolved-dividends.csv'):
        if int(r['legs'])>1 and (r['stock'],r['date']) not in rows:print('unresolved',r['part'],r['date'])
