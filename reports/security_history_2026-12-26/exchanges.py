"""Special-purpose company shareholder transitions. A non-redeeming investor
receives the successor's quoted common stock at the documented ratio.
A unit or warrant is a different instrument. No assumption of redemption.
"""
from inventory import *
from terms import refs
verified="""ACQC AIBAF BRZH FNVTF SVIIF ACAC ACAQ ADOC ARIZ ARTA ARYD ASCA AVAC BBCQ BCAR BHAC BITE BNIX BSGA BUJA BWAQ CCIR CETU CHAC CHEB COLA CPUH EBAC EJFA FMAC FRBN GBRG GIAC GLST GODN GSRT HCMA HMAC HSPT HYAC IPCX JMAC JVSA JWAC KYCH LAAA LBBB LCAA LJAQ MACA MARX MCAE MLAC MPAC MPRA NCAC OACB PAFO PEGR PELI PLTN PNAC QFTA RAAQ RFAC ROCL SCRM SMIH SPAQ SUAC SZZL TPBA VACH WLAC XFIN MITA""".split()
other={'AIBAF':'aibaf2','ACAQ':'acaq3','BITE':'bite','GBRG':'gbrg2','QFTA':'qfta2','SPAQ':'spaq','MITA':'mita3','CPUH':'cpuh2','FMAC':'fmac2','OACB':'oacb2'}
excluded={'ARBG':('arbg','Aequi was not Genesis Unicorn Capital.'),'FGMC':('icct','FG Merger holders received preferred shares.'),'CCTSF':('cctsf','Cactus was not a predecessor of Yorkville.'),'PIAI':('globeimp','Include the intervening PRIAF quotation.'),'HPLT':('hplt','Liquidation of a different company.'),'KIII':('kiii2','DCRD was the acquirer in that transaction.')}
def run():
    candidates=read_csv(work/'camp1.csv')
    url=json.load(open(root/'sources.json'))
    docs=dict(refs())
    keep=[];drop=[]
    for r in candidates:
        x,y=r['ticker'],r['target']
        if x in excluded:
            key,reason=excluded[x]
            drop.append(dict(old=r['old'],new=r['new'],source=url[key],why=reason))
            continue
        assert x in verified
        if x in other:u=url[other[x]]
        else:
            eca=docs[x+'_'+y].upper()
            rec=json.load(open(work/'terms'/(eca+'.json')))
            u=rec['url']
        keep.append(dict(old=r['old'],new=r['new'],source=u))
    assert len(keep)==len(verified)
    save(root/'approved.csv',keep)
    save(root/'excluded-links.csv',drop)
    print('Confirmed',len(keep),'excluded',len(drop))
if __name__=='__main__':run()
