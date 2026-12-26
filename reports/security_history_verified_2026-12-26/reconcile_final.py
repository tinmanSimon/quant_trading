"""Final settlement of dated rights, priced stock distributions and ticker conversions."""
from reconcile import Audit,dec,D,root,work,json,save,read_csv,Counter,RATIOS
from noncash import VENDOR,amounts,SOURCES
from decimal import localcontext
extra=json.load(open(root/'additional-sources.json'))
class Final(Audit):
    include_distributions=True
    include_residual=True
    def mark(self,*args,**kwargs):
        super().mark(*args,**kwargs)
        self.decisions[-1]['distribution_usd']=''
    def check_split(self,rows):
        for r in rows:
            k=r['symbol'],r['day']
            if k in (('CRWG','2022-10-26'),('LPTV','2022-09-21')):
                note=('One share per 40,000 followed by 100 for one on the same date. Use the net ratio for continuing holders. FINRA 246612.'
                      if k[0]=='CRWG' else 'One for three applied to the temporary LPTVD session. FINRA 244222.')
                self.mark(r,r['type'],s=D('0.0025') if k[0]=='CRWG' else D(1)/D(3),
                          source=extra['fin_pe' if k[0]=='CRWG' else 'fin_lp'],note=note)
            elif k in VENDOR or k==('CENT','2024-02-09'):
                self.mark(r,'in_kind',status='grouped',source=SOURCES[VENDOR[k][0] if k in VENDOR else 'CENT'],
                          note='Distribution of another security. Its price effect is recorded separately. No increase in parent shares.')
            elif k[0] in ('FRRVF','FERVF') and k[1] in ('2022-05-11','2022-11-03','2023-07-05'):
                self.mark(r,'scrip_alternative',status='disclose',source=extra['fer2'],
                    note='Take the gross cash election once. The additional shares are an alternative.')
            elif k==('NYAX','2022-09-11'):
                self.mark(r,'duplicate',status='duplicate',source=extra['nyax'],
                          note='Same 1 for 10 as NYAXF. Use the first US market session after the Sunday effective date.')
            elif k in {('NYAXF','2022-09-12'),('XTKGF','2026-12-15'),('SMDM','2022-05-24'),('TREO','2026-08-20'),('ELEMF','2025-09-16')}:
                key={'NYAXF':'nyax','XTKGF':'xtkg','SMDM':'singing','TREO':'treo_t','ELEMF':'element2'}[k[0]]
                self.mark(r,r['type'],s=RATIOS[r['id']],source=extra[key],
                     note='Confirmed consolidation across a US quotation change.')
            else:
                return super().check_split(rows)
            assert len(rows)==1
    def check_cash(self,rs,totals):
        r=rs[0]
        if (r['symbol'],r['day'])==('EFSI','2022-05-03'):
            assert len(rs)==1 and D(r['cash'])==D('0.28')
            self.mark(dict(r,record='2022-05-02',pay='2022-05-16'),'cash',c=D('0.28'),source=extra['efsi'],
                      day='2022-04-29',note='FINRA 232777 and the issuer correct the reported dates. No intervening daily trade.')
        elif (r['symbol'],r['day'])==('FERVF','2023-07-05'):
            self.mark(r,'cash',c=D('0.2871'),source=extra['feramt'],
                      note='Use issuer gross cash of EUR 0.2871. The record of EUR 0.244 is net of withholding.')
        else:super().check_cash(rs,totals)
    def assign(self):
        super().assign()
        for r in self.decisions:
            if r['symbol']=='UBOH' and r['ex_date']=='2022-11-28':
                assert r['reported_type']=='additional_cash' and D(r['cash'])==D('0.21')
                r.update(ex_date='2022-11-29',record='2022-11-30',pay='2022-12-15',source=extra['fin_finra'],
                         notes='FINRA 249466. No quoted ex-date. Assumed the previous session before the record date under T+2.')
            if r['symbol']=='PEHD' and r['ex_date']=='2022-10-26':
                assert r['disposition']=='outside'
                r.update(disposition='grouped',source=extra['fin_pe'],notes='The second leg is included in the net 1 for 400 on CRWG.')
            if r['symbol']=='LMPX' and r['ex_date'] in ('2023-03-01','2023-05-09'):
                ref='252562' if r['ex_date']=='2023-03-01' else '257930'
                assert r['disposition']=='adjust'
                r.update(type='liquidation',source=extra['fin_finra'],notes='FINRA '+ref+'. Liquidation installment with a continuing security.')
            if r['symbol'] in ('LILA','LILAK') and r['ex_date']=='2026-06-17':
                assert r['type']=='preferred_share_distribution' and r['disposition']=='disclose'
                r.update(disposition='grouped',notes='Price reflected separately using LILPV. No increase in common shares.')
        for code,day,quantity,source,why in [
            ('AMROF','2026-06-22','0.025',extra['amro'],'One Amaero common share for every 40 ordinary shares held on redomiciliation.'),
            ('POM','2026-10-21','0.3',extra['pom'],'3 ordinary shares per ADS immediately followed by a 1 for 10 consolidation.'),
            ('HON','2026-06-29','0.5',extra['hon'],'Parent 1 for 2 consolidation following the separate Aerospace distribution.'),
            ('CREV','2023-11-03','0.1',extra['tract'],'1 Carbon Revolution share for every 10 Twin Ridge public shares.'),
            ('SVMH','2023-12-11','4.572479901',extra['mobv'],'Final Nasdaq consideration including the non-redeemer bonus.')]:
            t=self.by_part['$AMROF@2023-03-01'] if code=='AMROF' else self.locate(code,day)
            key=t['audit'],day
            assert not any(x['shares'] for x in self.decisions if (x['audit'],x['ex_date'])==key)
            ev=dict(t,symbol=code,day=day,type='exchange',id=f'review:shares:{code}:{day}')
            self.mark(ev,'exchange',s=D(quantity),source=source,note=why)
        for (code,day),v in amounts().items():
            t=self.locate(code,day)
            assert v['audit']==t['audit']
            r=dict(t,symbol=code,day=day,type='in_kind',id=f'review:distribution:{code}:{day}')
            note=f"{v['child']} delivery, {v['units']} per share. {v['method']}. {v['note']}".strip()
            self.mark(r,'priced_in_kind',status='disclose',source=v['source'],note=note)
            self.decisions[-1].update(disposition='adjust',distribution_usd=dec(v['value_usd']))
        # Separately confirmed changes missing from the all-market action feed.
        # Never infer a payout or a conversion ratio from a price discontinuity.
        for r in read_csv(root/'additional-entitlements.csv'):
            code,day,kind=r['symbol'],r['ex_date'],r['type']
            leg=self.by_part[r['part']]
            assert r['audit']==leg['audit'] and code==leg['ticker']
            assert r['source'].startswith('https://') and r['reason']
            assert len([p for p in self.path[leg['audit']] if p['first']<=day<=p['last']])==1
            amount=r['gross_cash_usd']
            shares=r['shares']
            ev=dict(leg,symbol=code,day=day,cash=amount,shares=shares,type=kind,
                    currency='USD' if amount else '',record=r['record_date'],pay=r['payment_date'],
                    id=f'review:{kind}:{code}:{day}')
            existing=[p for p in self.decisions if p['disposition']=='adjust' and p['audit']==leg['audit'] and p['ex_date']==day]
            assert not (amount and shares)
            if amount:
                assert not any(p['cash'] for p in existing)
                self.mark(ev,'liquidation' if kind=='liquidation' else 'cash',c=D(amount),source=r['source'],note=r['reason'])
            elif shares:
                assert not any(p['shares'] for p in existing)
                self.mark(ev,'exchange',s=D(shares),source=r['source'],note=r['reason'])
            else:
                self.mark(ev,kind,status='disclose',source=r['source'],note=r['reason'])
        assert len({r['id'] for r in self.decisions})==len(self.decisions)
def execute():
    a=Final()
    a.assign()
    a.compute()
    print('Independent changes',len([r for r in a.actions if D(r['distribution_usd'])>0]))
if __name__=='__main__':execute()
