"""Extra distributions confirmed from a disclosure or dated distribution history.
Amounts per existing share in the currency specified. In this list the ISO date
is a US ex-date, not the declaration, record or payment date.
"""
from transactions import *
from distributions import reviews
CASH=[
 ('NUSI','2024-07-24','.165404','nusi24a'),('PSWD','2024-03-15','.03525','psw1'),
 ('PPI','2024-06-26','.04901','ppdiv'),('PPI','2024-09-26','.07499','ppdiv'),('THRV','2026-03-18','.157','th8'),
 ('BOTZ','2024-12-30','.083','botz24'),('FBOT','2024-03-15','.026','fbot24'),
 ('FMET','2024-03-15','.017','fmet24'),('ONEQ','2024-03-15','.112','oneq24'),('IFGL','2022-12-13','.201382','ifgl22'),
 ('BAMR','2022-03-15','.14','bamn2'),
 ('EFSH','2022-03-30','.05','https://www.sec.gov/Archives/edgar/data/1599407/000121390023028686/f10k2022_1847hold.htm'),
 ('PEAK','2022-02-10','.30','peakMay'),('PEAK','2022-05-06','.30','peakMay'),
 ('PEAK','2022-08-05','.30','peakMay'),('PEAK','2022-11-04','.30','peakMay'),
 ('PEAK','2023-02-08','.30','silea'),
 ('BAMR','2022-06-14','.14','bnrejune'),('BAMR','2022-09-13','.14','bnre02'),
 ('BAMR','2022-11-29','.14','bnreQ4'),
 ('BNRE','2023-03-15','.07','bnre22'),('BNRE','2023-06-14','.07','bnt23'),
 ('BNRE','2023-09-13','.07','bnreQ2'),('BNRE','2023-12-13','.07','bnre22'),
 ('BNRE','2024-03-12','.08','bnreQ3'),
 ('TRI','2023-06-23','4.67','tri23'),('TRI','2024-11-21','.54','TRI2'),
 ('EQC','2024-12-09','19.00','eqc3'),
 ('ARTNA','2024-02-08','.2897','ARTNA'),('BKSC','2025-10-07','.23','BKSC2'),
 ('BX','2024-04-26','.83','gap_BX_2405'),('CF','2024-05-14','.5','gap_CF_2405'),
 ('CIZN','2024-03-13','.16','gap_CIZN_2403'),('CPHC','2024-03-26','.07','gap_CPHC_2403'),
 ('CZFS','2023-06-08','.485','czf3'),('DMLP','2024-04-26','.781837','gap_DMLP_2404'),
 ('ED','2024-05-14','.83','gap_ED_2405'),('FGFPP','2024-11-29','.50','fgt1'),
 ('GAMI','2022-12-12','.04','gami4'),('GM','2024-02-29','.12','GMR'),
 ('GWRS','2023-04-13','.02483','gap_GWRS_2304'),('ISBA','2022-06-27','.27','gap_ISBA_2206'),
 ('KNTK','2024-04-26','.75','gap_KNTK_2405'),('MSEX','2024-02-14','.325','gap_MSEX_2402'),
 ('OCCI','2023-06-13','.55','gap_OCCI_2306'),('PLBC','2024-04-30','.27','gap_PLBC_2405'),
 ('RBB','2024-04-30','.16','gap_RBB_2404'),('SPFI','2024-04-26','.14','gap_SPFI_2404'),
 ('TAIT','2026-05-15','.035','TAIT2'),('UBOH','2022-08-30','.21','ubo2'),('UBOH','2022-11-28','.21','ubo2'),
 ('TPRFF','2022-05-27','.015','gcm2'),
 ('GEAR','2024-11-27','25.75','vstoz'),('SW','2024-07-08','5','wrka')
]
CURRENCIES={('TPRFF','2022-05-27'):'CAD'}
def more_reviews():
    r=reviews()
    for symbol,d,amount,ref in [
        ('EFXT','2022-11-28','.025','efxt22'),
        ('LGTY','2024-11-15','.11','https://www.sec.gov/Archives/edgar/data/713425/000162828024050155/amswa-20241031.htm'),
        ('SILA','2024-07-01','.1333','https://investors.silarealtytrust.com/stock-info/dividend-history/default.aspx'),
        ('PR','2023-05-15','.1','same_PR_2305'),('PR','2023-08-14','.1','same_PR_2308'),
        ('CHRD','2023-11-13','2.50','same_CHRD_2311'),('DRH','2022-12-29','.06','same_DRH_2212'),
        ('GPGI','2026-11-18','.0025','same_GPGI_2611'),
        ('DVN','2024-03-14','.44','dvn1'),('DVN','2024-09-13','.44','same_DVN_2409'),
        ('GBDC','2024-08-16','.10','same_GBDC_2408'),('HIFS','2022-12-29','1.26','same_HIFS_2212'),
        ('MKTW','2025-08-15','.40','same_MKTW_2508'),('MKTW','2025-11-14','.40','same_MKTW_2511'),
        ('NECB','2024-10-04','.30','same_NECB_2410'),('PGR','2024-01-18','.85','pgr1'),
        ('RYZ','2026-12-03','.1875','same_RYZ_2612'),('SHIP','2022-03-24','.05','same_SHIP_2203'),
        ('CBCY','2025-10-20','7.75','cscy'),('METCB','2024-12-02','0','metcb24')]:
        assert (symbol,d) not in r
        before=[v['cash'] for v in vendor_data() if v['symbol']==symbol and v['day']==d and v['cash']]
        assert len(before)>=2 or symbol=='METCB',(symbol,d,before)
        if symbol=='CBCY':
            assert sum(map(D,before))*50==D(amount)
            note='Cash total of $0.155 per post-split share. On the record date the shares were still trading on the old basis.'
        elif symbol=='METCB':note='The distribution was paid in Class B shares. The stock distribution already reflects the entitlement.'
        elif sum(map(D,before))==D(amount):
            note='Separate components paid for the same ex-date. Apply the issuer total once.'
        else:
            assert D(amount) in {D(v) for v in before} or symbol=='DVN'
            note='Use the verified total. Vendor records include a repeated component.'
        r[symbol,d]=dict(ticker=symbol,day=d,vendor_records=len(before),reported='|'.join(before),amount=amount,source=find(ref),reason=note)
    return r
from functools import lru_cache
@lru_cache
def vendor_data():return read_csv(work/'instruments-actions.csv')
def check():
    dates=[r for r in read_csv(work/'timeline.csv')]
    for t,d,value,ref in CASH:
        assert find(ref)
        valid=[r for r in dates if r['ticker']==t and r['first']<=d<=r['last']]
        assert len(valid)==1,(t,d)
        assert not any(e['audit']==valid[0]['audit'] and e['day']==d and e['cash'] for e in vendor_data()),(t,d)
    print('Extra',len(CASH))
    r=more_reviews()
    print('Cash reviews',len(r))
    save(root/'payout-review.csv',[r[k] for k in sorted(r)])
if __name__=='__main__':check()

