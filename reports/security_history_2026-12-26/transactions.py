"""Factual inputs to the audit. For each continuing equity, shares credited for
one old share held through the close. Converted prices are on the current basis.
Assume a holder who does not redeem. No value is inferred for an optional right.
"""
from decimal import Decimal as D
from inventory import *
sources=json.load(open(root/'sources.json'))
def find(ref):
    return sources[ref] if not ref.startswith('https://') else ref
# Source of the action is the issuer or exchange notice, not inferred returns.
# Ratio is shares received. Preserve non-integer exchange terms before rounding.
CONVERSIONS=[
 ('AVRX','2026-12-14','1/3','nxtc','Three NextCure shares for one Avere share. Non-traded CVR disclosed only.'),
 ('CNVIF','2024-10-22','1/25','cnv24','Titan consolidated on October 16. First US quote on the new basis on October 22.'),
 ('FSEA','2023-01-20','0.8358','fsea','Mutual conversion'),
 ('LSBK','2025-07-21','1.3549','lsbk','Mutual conversion'),
 ('PDLB','2022-01-28','1.3952','pdlbp','Mutual conversion'),
 ('WQEY','2026-10-05','0.5','wqey','ADS ratio change'),
 ('NEUP','2024-12-24','1/12','bnox','One new common share for twelve ADSs'),
 ('IXHL','2023-11-30','1/4','ixhl','Mandatory redomiciliation'),
 ('SBIG','2022-06-15','2','tcac','Bonus shares for non-redeeming public holders'),
 ('AAGR','2023-12-07','1.395558434','vcxa','Exchange of public shares'),
 ('NUKK','2023-12-26','1.4','nkr','BRLI public shareholders only'),
 ('ALTI','2023-01-04','1.121617','glbl','Exchange rate as published to six decimals'),
 ('ICCT','2023-08-28','0.033512','icct','Old iCoreConnect public holders only'),
 ('LION','2025-05-07','0.989632','lionz','Existing Lionsgate Studios common stock conversion'),
 ('MLCI','2025-09-15','0.56666201','mlcir','180 Degree Capital common shares'),
 ('PRE','2022-05-18','1.29','arta','Exchange of public shares'),
 ('YS','2023-03-17','1.4286','smih','Exchange of public shares'),
 ('DEVS','2024-11-07','0.9692','fiac2','Focus Impact common stock exchange'),
 ('ALUR','2023-08-02','1.420455','cpuh2','Compute Health public shares'),
 ('STRY','2022-03-29','1.2415','fmac2','Public Class A exchange'),
 ('HMR','2025-02-20','1/30','mgol','MGO Global common shares'),
 ('KG','2025-05-28','1/20','mhld','Exchange of Maiden common stock'),
 ('ELVR','2025-09-02','0.35133','pll','Piedmont shares exchanged for ADSs'),
 ('AIB','2026-03-17','0.09334','sgn','Signing Day common shares'),
 ('PURR','2025-12-03','0.2','sonn','Contingent value right carried as disclosure only'),
 ('AEBI','2025-07-01','1.040166432','shyf','First regular quote on July 2. Keep the when-issued line separate.'),
 ('ALTM','2024-01-04','2.406','lthm2','Livent conversion into Arcadium Lithium'),
 ('ULY','2023-10-19','0.51756','otmo','Otonomo ordinary shares'),
 ('EFXT','2022-10-13','1.021','extn','Exterran common shares'),
 ('MATV','2022-07-06','1.358','nph','Neenah shareholders'),
 ('QBTS','2022-08-08','1.4541326','xpoaz','DPCM Class A non-redeeming public holders'),
 ('OBX','2026-08-04','0.7019','tksu','Galera common shares on the post-reverse-split basis')
]
def ratio(s):
    v=s.split('/')
    return D(v[0])/(D(v[1]) if len(v)>1 else D(1))
# Assign vendor records outside the ticker window only where the historical
# issuer and exact effective date agree. Codes sometimes belong to other issuers.
BEFORE_SPLITS={
    ('ADD','2022-09-26'):('CSCW','cscw'),('ALAR','2022-11-08'):('SFET','sfet'),
    ('BETS','2022-12-15'):('BTB','btb'),('BYU','2022-08-17'):('GLG','glg22'),
    ('FLJ','2022-03-07'):('QK','qqk'),('FRGT','2022-02-15'):('HUSN','husn'),
    ('ROI','2023-05-15'):('BNMV','bnmv'),('SCNI','2022-11-25'):('BVXV','bvxv'),
    ('SLMT','2025-06-26'):('BREA','slmt'),('SVRN','2025-08-25'):('OP','oce'),
    ('VANI','2022-08-19'):('EYES','eyes'),
}
BEFORE_CASH={
    'ALPSQ':('ASEPF','alpx'),'BNT':('BNRE','bntdiv'),'HR':('HTA','htadiv'),'ADEA':('XPER','xxper'),
    'GYRE':('CBIO','gyr1'),'STR':('FLMN','flmn'),'CHRD':('OAS','oas'),'ORAAF':('ARMZF','oraaf'),
    'QQQH':('NUSI','nusiqq'),'QXO':('SSNT','qxo2'),'STEL':('CBTX','stel')
}
UNITS_AT_CHANGE={
    # A separate stock or warrant is recorded, never treated as additional common shares.
    'ASPS':'warrant_distribution','BTCS':'preferred_share_distribution','BXRX':'preferred_share_distribution',
    'DVLT':'warrant_and_collectible_distribution','ECOR':'preferred_share_distribution','EFSH':'preferred_share_distribution',
    'ENVX':'warrant_distribution','KALA':'preferred_share_distribution','LILA':'preferred_share_distribution','LILAK':'preferred_share_distribution',
    'METC':'other_share_class_distribution','OPEN':'warrant_distribution','RKDA':'preferred_share_distribution',
    'RNAC':'contingent_value_right','SAVA':'warrant_distribution','SNES':'preferred_share_distribution',
    'SNGX':'preferred_share_distribution','SWSS':'rights_distribution','TGI':'warrant_distribution','VISL':'preferred_share_distribution',
    'WINT':'preferred_share_distribution','FWBI':'preferred_share_distribution'
}
# Report-only records from the earlier security review are retained explicitly.
def old_events():
    path=next(Path('data/corporate_actions').glob('d708fcbe*.json'))
    return json.load(open(path))['snapshot']['events']
if __name__=='__main__':
    dates=read_csv(work/'timeline.csv')
    actions=read_csv(work/'instruments-actions.csv')
    for s,d,q,ref,description in CONVERSIONS:
        assert find(ref)
        matches=[r for r in dates if r['ticker']==s and r['first']<=d<=r['last']]
        if not matches and s=='AEBI':matches=[r for r in dates if r['ticker']==s and r['first']=='2025-07-02']
        assert len(matches)==1,(s,d,matches)
        assert not any(a['audit']==matches[0]['audit'] and a['day']==d and a['shares'] for a in actions),s
    print(len(CONVERSIONS),'verified conversions outside split table')
    for t,d in BEFORE_SPLITS:
        r=[r for r in read_csv(work/'outside.csv') if r['day']==d and r['symbol']==t and r['shares']]
        assert len(r)==1,(t,d)
        assert find(BEFORE_SPLITS[t,d][1])
    print(len(BEFORE_SPLITS),'recovered earlier splits')
    for k in BEFORE_CASH:print(k,[(r['day'],r['cash']) for r in read_csv(work/'outside.csv') if r['symbol']==k and r['cash']][:3])
