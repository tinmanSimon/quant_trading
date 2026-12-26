"""Audit of the *unadjusted* pre- and post-action data, before publication.
Keep every reviewed observation (even repeated or inapplicable legs) in the audit.
Ex-date cash is gross USD per pre-action share. Share multipliers are new/old.
The independently usable action totals group all entries of a day, avoid double
adjusting the same ex-date and use no price later than the previous close.
"""
from gross_cash import *
from bisect import bisect_left
import math
from decimal import localcontext
import gzip
from collections import defaultdict, Counter

BASE='https://massive.com/docs/rest/stocks/corporate-actions/'
RATIOS={}
for f in sorted(work.glob('splits-*.json.gz')):
    for e in json.load(gzip.open(f),parse_float=D)['results']:
        RATIOS[e['id']]=D(e['split_to'])/D(e['split_from'])
REVIEWED={}
PRE_CASH={}
for e in old_events():
    key=(e['symbol'],e['effective_at'][:10])
    if not e['price_factor'] and e['event_type']!='successor_split':
        REVIEWED[key]=e
    if e['symbol'] in ('EFSH','OCCI','CUBA') and e['cash_amount'] and 'massive' not in e['source_ref'] and e['effective_at'][:10]!='2022-03-30':
        PRE_CASH[key]=e
EXCLUDES={
 ('QNTM','2024-08-15'):('hgl','A single consolidation of HUGE at 1 for 65. Ignore the second forward leg.'),
 ('HURA','2024-10-18'):('hura','KTRA shares consolidated 1 for 35. No second stock dividend on these shares.'),
 ('FWBI','2022-12-02'):('exotc','Series F preferred stock is a separate instrument.'),
 ('GPUS','2024-12-13'):('gpus24','Different security. Preferred stock is not a split of this class.'),
 ('GPUS','2026-09-15'):('gpus26','The distribution is Class B stock.'),
 ('CENT','2024-02-09'):('cent24','CENT received shares of CENTA. Keep that class separate.'),
 ('FER','2026-05-19'):('fer26','Scrip election. Gross cash option included once.'),
 ('FER','2026-11-06'):('fer26','Scrip election. Gross cash option included once.'),
 ('WLGSF','2025-09-02'):('wlgs2','Unresolved. Announced for Nasdaq after suspension. No change of basis in the OTC tape. Exclude from adjustments.'),
}
NOT_PAID={
 ('CYCC','2025-04-29'):('cycc25','The $0.15 payment was to holders of convertible preferred, a different class.'),
 ('JWEL','2024-08-30'):('jwel24','The issuer says it has never declared or paid a dividend on this class of ordinary shares.'),
}
TERMINAL={
 ('MIMOQ','2024-10-11'):('mimo24','Bankruptcy payment above last quoted price. No ex-distribution market.'),
 ('GOCOQ','2026-07-21'):('prv26','Terminal payment above quoted price. No positive ex-distribution price basis.'),
 ('GLOP','2023-07-13'):('glop23','Merger distribution without a subsequent regular daily quote.'),
}
DUPLICATE_SPLITS={('ILLR','2024-10-16'),('LENZ','2024-03-22'),('XTIA','2024-03-13'),('OPTHF','2026-05-20'),('SLE','2023-09-11')}
def dec(d):
    return format(d,'f') if d is not None else ''
class Audit:
    def __init__(self):
        self.by_code=defaultdict(list)
        self.by_part={}
        self.path=defaultdict(list)
        for t in read_csv(work/'timeline.csv'):
            self.by_code[t['ticker']].append(t)
            self.by_part[t['part']]=t
            self.path[t['audit']].append(t)
        self.fx={r['Date']:r for r in read_csv(work/'ecb.csv')}
        self.fx_dates=sorted(self.fx)
        self.decisions=[]
    def locate(self,ticker,d):
        rows=[r for r in self.by_code[ticker] if r['first']<=d<=r['last'] or (ticker=='AEBI' and d=='2025-07-01' and r['first']=='2025-07-02')]
        assert len(rows)==1,(ticker,d,rows)
        return rows[0]
    def mark(self,r,kind,s=None,c=None,status='adjust',source=None,note='',day=None):
        d=day or r['day']
        is_cash=bool(r.get('cash'))
        unit=r['currency'] if is_cash else ''
        src=source or BASE+('dividends' if is_cash else 'splits')
        fx_day=fx_rate=usd=''
        if c is not None:
            assert c>0
            # The prior available ECB fixing is known before the overnight session.
            rate=D(1)
            if unit!='USD':
                fx_day=self.fx_dates[bisect_left(self.fx_dates,d)-1]
                row=self.fx[fx_day]
                rate=D(row['USD'])/(D(1) if unit=='EUR' else D(row[unit]))
            fx_rate=dec(rate)
            usd=dec(c*rate)
        assert bool(status=='adjust')==(bool(c) or bool(s))
        self.decisions.append(dict(audit=r['audit'],part=r['part'],symbol=r['symbol'],ex_date=d,
            type=kind,disposition=status,shares=dec(s),cash=dec(c),currency=unit,cash_usd=usd,
            fx_date=fx_day,fx_rate=fx_rate,source=src,notes=note,id=r['id'],reported_date=r['day'],reported_type=r['type'],
            reported_shares=r.get('shares',''),reported_cash=r.get('cash',''),record=r.get('record',''),pay=r.get('pay','')))
    def assign(self):
        actions=read_csv(work/'instruments-actions.csv')
        for r in read_csv(work/'outside.csv'):
            t,d=r['symbol'],r['day']
            k=t,d
            convert=BEFORE_SPLITS.get(k) if r['shares'] else BEFORE_CASH.get(t)
            if convert:
                alias,ref=convert
                if k==('GYRE','2023-01-13'):ref='crass'
                p=self.locate(alias,d)
                assert p['audit']==r['audit']
                actions.append(dict(r,part=p['part'],ref=find(ref),why=f'Filed under the later code. The instrument was trading as {alias}.'))
            else:
                note='No in-scope observations for this code on this date. Check for issuer reuse or a duplicate filed under another name.'
                src=None
                if k==('ACGN','2022-11-25'):
                    note='A separate preferred security was issued.';src=find('acgn')
                if t=='GPUS' and d in ('2023-06-23','2024-04-12'):
                    note='TurnOnGreen distributions were another instrument.';src=find('gpus23')
                if t=='AINC' and d=='2024-07-29':
                    note='Cash-out after final observed trading day.';src=REVIEWED[k]['source_ref']
                self.mark(r,r['type'],status='outside',source=src,note=note)
        cash=defaultdict(list)
        splits=defaultdict(list)
        for r in actions:
            if r['cash']:cash[r['audit'],r['day']].append(r)
            else:splits[r['audit'],r['day']].append(r)
        for key,rs in sorted(splits.items()):self.check_split(rs)
        totals=more_reviews()
        for key,rs in sorted(cash.items()):self.check_cash(rs,totals)
        assert not totals,totals.keys()
        for t,d,value,ref in CASH:
            p=self.locate(t,d)
            m=dict(p,symbol=t,day=d,type='additional_cash',cash=value,currency=CURRENCIES.get((t,d),'USD'),id=f'review:cash:{t}:{d}')
            assert (p['audit'],d) not in cash
            note='Additional independently sourced cash distribution.'
            if t in ('GEAR','SW'):note='Fixed cash component in addition to the continuing shares.'
            if t in ('THRV','NUSI','PSWD','PPI','FBOT','FMET','ONEQ'):note+=' Amount at published precision.'
            self.mark(m,'cash',c=D(value),source=find(ref),note=note)
        for t,d,value,ref,note in CONVERSIONS:
            p=self.locate(t,d)
            m=dict(p,symbol=t,day=d,type='exchange',shares=value,id=f'review:shares:{t}:{d}')
            assert (p['audit'],d) not in splits
            self.mark(m,'exchange',s=ratio(value),source=find(ref),note=note)
        assert len(set(r['id'] for r in self.decisions))==len(self.decisions)
    def check_split(self,rows):
        for r in rows:
            t,d=r['symbol'],r['day']
            k=t,d
            nr=RATIOS[r['id']]
            z=self.by_part[r['part']]
            old=REVIEWED.get((z['local'],d)) or REVIEWED.get((r['audit'],d))
            if k in EXCLUDES:
                src,note=EXCLUDES[k]
                self.mark(r,'non_common_or_unconfirmed',status='disclose',source=find(src),note=note)
            elif k in DUPLICATE_SPLITS:
                assert len(rows)==2 and len({RATIOS[i['id']] for i in rows})==1
                self.mark(r,'duplicate',status='duplicate',note='Same split also filed under the other symbol on this date.')
            elif old and (old['event_type']!='predecessor_distribution' or t=='CARM'):
                self.mark(r,old['event_type'],status='disclose',source=old['source_ref'],
                     note='Review retained. This leg does not change the continuing share count.' if t!='CARM' else 'Use only the 1 for 20 SESN consolidation and the separate cash distribution.')
            elif k==('CBCY','2025-10-20'):
                self.mark(r,'forward_split',s=D(50),source=find('cbcy'),day='2025-10-27',note='Use first trading date after distribution and the stated 50 shares per share.')
            elif k==('FIXX','2024-03-25'):
                self.mark(r,'reverse_split',s=D(1)/D(18),source=find('fmcix'),day='2024-03-26',note='QTTB began trading on the new basis on March 26.')
            elif t in ('CSCID','CSCIF') and d=='2026-07-07':
                assert len(rows)==2
                self.mark(r,r['type'],s=nr,source=find('cscid'),note='One for 150 followed by 50 for one. Continuing holder receives one for three net.')
            else:
                documented={'STIXF':'stixf25','LYTHF':'lythd25','FTRKF':'ftrkd26','CYCU':'cycuy'}
                src=r.get('ref')
                if t in documented and (t!='CYCU' or d=='2025-12-15'):src=find(documented[t])
                self.mark(r,r['type'],s=nr,source=src,note=r.get('why',''))
    def check_cash(self,rs,totals):
        r=rs[0]
        t,d=r['symbol'],r['day']
        k=t,d
        assert len(set(a['currency'] for a in rs))==1
        if k in NOT_PAID:
            assert len(rs)==1
            src,note=NOT_PAID[k]
            self.mark(r,'inapplicable_dividend',status='disclose',source=find(src),note=note)
            return
        if k==('SITC','2025-08-15'):
            assert len(rs)==1 and D(r['cash'])==D('3.25')
            self.mark(r,'cash',c=D(r['cash']),day='2025-09-02',source=find('sitcn'),
                note='Due bills up to payment. First ex-distribution session was September 2. August 15 was the record date.')
            return
        if k in TERMINAL:
            assert len(rs)==1
            src,note=TERMINAL[k]
            self.mark(r,'terminal_payment',status='disclose',source=find(src),note=note)
            return
        review=totals.pop(k,None)
        val=sum(D(i['cash']) for i in rs)
        note=r.get('why','')
        src=r.get('ref')
        if review:
            val=D(review['amount']);note=review['reason'];src=review['source']
        elif k in PRE_CASH:
            p=PRE_CASH[k]
            val=D(str(p['cash_amount']))
            src=p['source_ref']
            if t=='EFSH':
                val/=4
                note='Dividend per new share after the 1 for 4 reverse split. Expressed per old share.'
            else:note='Cash equivalent on the old basis. Exclude the alternative stock election.'
        elif k in REVIEWED and REVIEWED[k]['event_type']=='predecessor_distribution':
            note='Paid to predecessor holders. Use last predecessor close and include the separate reverse split.'
            src=REVIEWED[k]['source_ref']
        elif t=='CL' and d in ('2024-04-19','2024-07-19'):
            note='Distinct quarterly payments. April ex-date paid May 15, July ex-date paid August 15.'
            src=find('cl2y24')
        elif len(rs)>1:
            assert len({i['cash'] for i in rs})==len(rs),(t,d,rs)
            note='Combine cash components on the same ex-date.'
            if t=='CGBD':src=find('cgbd24')
        confirmed={'SSY':'ssy25','VYNE':'vvy2','QSG':'qsg24','IVCB':'ivcb24','EPIX':'epix25','RBNE':'rbne26'}
        other=confirmed.get(t,'one_'+t)
        if not src and other in sources and len(rs)==1:
            src=find(other)
        self.mark(r,'cash',c=val or None,status='adjust' if val else 'disclose',source=src,note=note)
        for a in rs[1:]:
            self.mark(a,'cash_component',status='grouped',source=src,note='Reconciled in '+r['id']+'.')

    def compute(self):
        # Match to actual preceding closes, then roll the reference basis if two
        # ex-dates fall between the same consecutive, sparse daily observations.
        with duckdb.connect() as db:
            db.execute("set threads=6;set memory_limit='8GB'")
            db.execute("create temp table effective(audit varchar, d varchar)")
            dates=sorted({(r['audit'],r['ex_date']) for r in self.decisions if r['disposition']=='adjust'})
            # Pass the small table in one statement.
            db.execute("insert into effective select unnest(?),unnest(?)",[list(c) for c in zip(*dates)])
            prices={(a,d):(e,p,pc,t,op,cl) for a,d,e,p,pc,t,op,cl in db.sql(f"""
                select a.audit,a.d,b.d,b.prev,b.pc,b.ticker,b.op,b.cl from effective a
                asof left join '{work}/audit-bars.parquet' b on a.audit=b.audit and a.d<=b.d""").fetchall()}
        self.actions=[]
        grouped=defaultdict(list)
        for r in self.decisions:
            if r['disposition']=='adjust':grouped[r['audit'],r['ex_date']].append(r)
        last={}
        for (a,d),rows in sorted(grouped.items()):
            eff,prev,close,ticker,op,ex_close=prices[a,d]
            ratio=D(1);total=D(0);in_kind=D(0)
            for r in rows:
                ratio*=D(r['shares'] or '1')
                total+=D(r['cash_usd'] or '0')
                in_kind+=D(r.get('distribution_usd') or '0')
            if not prev or not eff:
                for r in rows:
                    r['disposition']='boundary'
                    r['notes']=(r['notes']+' No prior in-scope daily close.' if not prev else r['notes']+' No subsequent quote.').strip()
                continue
            assert prev<d<=eff
            prior=last.get((a,prev),D(str(close)))
            residual=''
            if any(r['type']=='liquidation' for r in rows):
                assert self.include_residual and total>0 and not in_kind and eff==d and (a,prev) not in last
                # Cash belongs to the old share. Reinvest into the surviving
                # stake at the ex-close, even when cash exceeds the prior close.
                value=ratio*D(str(ex_close))
                residual=dec(value)
                cash_factor=value/(value+total)
                ex=prior*cash_factor/ratio
            else:
                cash_factor=1-total/prior
                ex=(prior-total-in_kind)/ratio
            assert ex>0 and ratio>0 and total>=0,(a,d,ex,ratio,total)
            last[a,prev]=ex
            item=dict(audit=a,ex_date=d,day=eff,disposition='adjust',ticker=ticker,prior_date=prev,close=close,prior=dec(prior),op=op,
                      shares=dec(ratio),cash_usd=dec(total),price_factor=dec(ex/prior),cash_factor=dec(cash_factor),
                      ids='|'.join(r['id'] for r in rows),codes='|'.join(dict.fromkeys(r['symbol'] for r in rows)),
                      sources='|'.join(dict.fromkeys(r['source'] for r in rows)),notes=' '.join(r['notes'] for r in rows if r['notes']))
            if getattr(self,'include_distributions',False):
                item['distribution_usd']=dec(in_kind)
            if getattr(self,'include_residual',False):
                item['residual_value']=residual
                if residual:item['notes']+=' Gross cash reinvested at the closing price of the ex-date residual stake.'
            self.actions.append(item)
        save(work/'audited-events.csv',sorted(self.decisions,key=lambda r:(r['audit'],r['ex_date'],r['id'])))
        save(work/'actions.csv',self.actions)
        print('records',len(self.decisions),Counter(r['disposition'] for r in self.decisions))
        print('adjusted days',len(self.actions),'securities',len({r['audit'] for r in self.actions}),Counter((D(r['shares'])!=1,D(r['cash_usd'])>0) for r in self.actions))
        print('FX',Counter(r['currency'] for r in self.decisions if r['fx_date'] and r['disposition']=='adjust'))
        print('compound prior',[(r['audit'],r['ex_date']) for r in self.actions if D(r['prior'])!=D(str(r['close']))][:10])
def run():
    a=Audit()
    a.assign()
    a.compute()
if __name__=='__main__':run()
