"""Final settlement of dated rights, priced stock distributions and ticker conversions."""
from reconcile import Audit,dec,D,root,work,json,save,read_csv,Counter,RATIOS
from noncash import VENDOR,amounts,SOURCES
from decimal import localcontext
extra=json.load(open(root/'additional-sources.json'))
class Final(Audit):
    include_distributions=True
    def mark(self,*args,**kwargs):
        super().mark(*args,**kwargs)
        self.decisions[-1]['distribution_usd']=''
    def check_split(self,rows):
        for r in rows:
            k=r['symbol'],r['day']
            if k in VENDOR or k==('CENT','2024-02-09'):
                self.mark(r,'in_kind',status='disclose',source=SOURCES[VENDOR[k][0] if k in VENDOR else 'CENT'],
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
        if (r['symbol'],r['day'])==('FERVF','2023-07-05'):
            self.mark(r,'cash',c=D('0.2871'),source=extra['feramt'],
                      note='Use issuer gross cash of EUR 0.2871. The record of EUR 0.244 is net of withholding.')
        else:super().check_cash(rs,totals)
    def assign(self):
        super().assign()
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
        assert len({r['id'] for r in self.decisions})==len(self.decisions)
def execute():
    a=Final()
    a.assign()
    a.compute()
    print('Independent changes',len([r for r in a.actions if D(r['distribution_usd'])>0]))
if __name__=='__main__':execute()
