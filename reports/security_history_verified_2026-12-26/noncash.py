"""Audit non-cash distributions and spin-offs for a retrospective adjusted-price study.

Do not turn delivery of a second security into an increase in the parent's
trading volume. All values are per pre-distribution parent share in USD.
"""
from inventory import *
from decimal import Decimal as D
from datetime import timedelta
SOURCES=json.loads((root/'distribution-sources.json').read_text())
# These vendor price adjustments were encoded as split ratios but are
# distributions of OTHER stock. Preserve their historical price treatment.
VENDOR={
 ('GE','2023-01-04'):('GE23','GEHC','1/3'),('LH','2023-07-03'):('LH','FTRE','1'),
 ('MMM','2024-04-01'):('MMM','SOLV','1/4'),('GE','2024-04-02'):('GE24','GEV','1/4'),
 ('LEN','2025-01-21'):('LEN','MRP','1/2'),('WDC','2025-02-24'):('WDC','SNDK','1/3'),
 ('FTV','2025-06-30'):('FTV','RAL','1/3'),('HON','2025-10-30'):('HON25','SOLS','1/4'),
 ('DD','2025-11-03'):('DD','Q','1/2'),('BDX','2026-02-10'):('BDX','WAT','approx. 0.135'),
 ('ANAB','2026-04-20'):('ANAB','TRAX','1'),('FDX','2026-06-01'):('FDX','FDXF','1/2'),
 ('MIDD','2026-07-07'):('MIDD','MFP','1')}
# Ex-date, parent, distributed issue, terms, quoted mark. A prefix of =
# identifies a directly observed ex-distribution parent quote. A prefix of
# + identifies retrospective reinvestment at both opening prints where
# there is no prior market. All other marks use the last closing price.
TERMS="""
2022-02-02 EXC CEG 1/3 CEGVV
2022-03-01 ZBH ZIMV 1/10 ZIMVV
2022-03-15 BBU BBUC 1/2 BBUCw
2022-04-01 BDX EMBC 1/5 EMBCV BDX22
2022-04-11 T WBD 0.241917 WBDWV
2022-06-08 FANH CNF 0.2355 CNF
2022-06-30 BBIG TYDE 1/10 =BBIGV
2022-08-02 FTAI FIP 1 FIPWV
2022-10-03 ADEA XPER 4/10 +XPER
2022-11-02 LGND OABI 4.90007 OABIV
2022-11-30 STAR SAFE 0.07655 SAFE
2023-03-08 CTRM TORO 1/10 =CTRMV
2023-03-15 INPX CXAI A-and-C =INPXV
2023-03-31 SAFE STHO 0.153 STHOV ISTAR
2023-04-26 AGEN INKT 0.0146 INKT
2023-05-24 WKEY LAES 0.103011 LAESV
2023-06-22 IMPP CISS 1/8 CISSV
2023-06-22 METC METCB 0.2 METBV
2023-07-20 FWONA BATRK 0.028960604 BATRK
2023-07-20 FWONK BATRK 0.028960604 BATRK
2023-08-04 FWONA LLYVA 0.0428 +LLYVA LIB23
2023-08-04 FWONK LLYVK 0.0428 +LLYVK LIB23
2023-08-04 LSXMA LLYVA 1/4 +LLYVA LIB23
2023-08-04 LSXMB LLYVB 1/4 +LLYVA LIB23
2023-08-04 LSXMK LLYVK 1/4 +LLYVK LIB23
2023-08-15 JUPW SRM 1/19.35 +SRM
2023-09-28 SGBX SGD 0.930886/5 =SGBXV
2023-10-02 DHR VLTO 1/3 VLTOw
2023-10-02 K KLG 1/4 KLGw
2023-11-16 ALKS MURA 1/10 =ALKSV
2023-12-06 CRESY IRS 0.03759066 IRS CRESY23
2024-01-03 FLEX NXT 0.174185 NXT
2024-01-11 PAVM LUCD 0.37709668 LUCD
2024-02-09 CENT CENTA 1/4 CENTA
2024-06-25 ILMN GRAL 1/6 GRALV
2024-07-10 AFCG SUNS 1/3 =AFCGV
2024-08-01 HHH SEG 1/9 SEGw
2024-09-30 J AMTM 1 AMTMw
2024-10-01 SITC CURB 2 =SITCw
2024-11-05 BERY MAGN 0.276305 GLT
2024-11-13 LBTYA SNRE 1/5 SNREV
2024-11-13 LBTYB SNRBY 2 SNREV
2024-11-13 LBTYK SNRE 1/5 SNREV
2024-11-26 SEM CON 0.806971 CON
2025-01-30 FAT TWNP 0.1520207 TWNPV
2025-01-30 FATBB TWNP 0.1520207 TWNPV
2025-02-28 CMPO RHLD 1/12 RHLDV
2025-03-18 ESEA EHLD 1/2.5 EHLDV
2025-04-01 IAC ANGI 0.5251 ANGI
2025-04-15 TORO RBNE 1/8 RBNEV TORO25
2025-07-15 LBRDA GLIBA 1/5 GLBAV
2025-07-15 LBRDK GLIBK 1/5 GLBKV
2025-11-28 CRESY IRS 0.020271025 IRS CRESY25
2026-01-05 CMCSA VSNT 1/25 VSNTV
2026-06-16 SCLX SMNR 1 SMNR
2026-06-17 LILA LILAP 1/10 LILPV LILAP
2026-06-17 LILAK LILAP 1/10 LILPV LILAP
2026-06-29 HON HONA 1/2 HONAV HON26
2026-07-01 SPGI MBGL 1 MBGLw
2026-07-15 JTAI FLYX 2.900218 +FLYX
2026-09-25 EU VUECF 0.18 VUECF
2026-10-01 CTVA VYLR 1 +VYLR
2026-10-09 TORO AIOK 1/8 +AIOK TORO26
2026-11-02 CRESY IRS 0.021286399 IRS CRESY26
2026-12-07 IP SMDS 0.36 +SMDS
"""
NOTES={
 'LSXMB':'LLYVB may convert one for one into LLYVA. Use its exchange equivalent at the open with no voting premium. '+SOURCES['LIB23b'],
 'LILA':'LILPV when-issued preferred. Use the same price per preferred share for both common classes.',
 'LILAK':'LILPV when-issued preferred. Use the same price per preferred share for both common classes.',
 'EU':'No exchange ex quote. Use the record date on a T+1 basis. Mark the 0.108 unlocked and two 0.036 restricted portions equally. Only the first portion was freely tradable at distribution. Ignore discounts and lot rounding.',
 'BBU':'The last available US when-issued close was March 9 on volume of 200.',
 'CTRM':'Use the parent ex-distribution line. The separate when-issued closes valued the package at $1.716 against $1.35 for the intact share.',
 'CENT':'CENTA itself issued a 25% stock dividend the same day. Express its quote in post-distribution units.',
 'ADEA':'The two when-issued closes valued the package at $26.40 against $14.14 for the intact share. Use regular-way opening prices.',
 'LGND':'Quoted ordinary shares only. The contingent earnout is not priced.',
 'INPX':'The ex-distribution parent quote captures both the listed A and the unlisted Class C distribution.',
 'CRESY':'Use the ADS ex-date. Later depositary delivery does not trigger a second event.',
 'WKEY':'The Nasdaq revised ratio supersedes preliminary reports.',
 'BERY':'MAGN began after the GLT reverse split. The Nov 4 GLT price is already on that basis.',
 'LBRDA':'GLBAV when-issued. A provider reference label differs from the issue identified by the exchange notice.',
 'LBTYB':'Two Series B ADSs. Use the exchange entitlement of one Class A share per ten Class B shares. The B line was unlisted. No lot rounding or premium.',
 'JTAI':'Reinvest the initial distribution at the open. Subtracting the prior close of FLYX would remove 90% of the parent price. The contingent reserve was determined in October and is excluded.',
 'JUPW':'The distribution has economic value even though the exchange did not adjust orders.',
 'HON':'HONA traded when issued. Apply the simultaneous reverse split separately.',
 'SCLX':'The child was OTC. This mark makes no allowance for liquidity or holder-specific restrictions.',
 'CTVA':'No market before separation due to litigation. Value both legs at the first regular-way open.',
 'IP':'No when-issued trading. Use the US ADS election and the first regular-way open.',
 'IAC':'Class A share quantity is quoted after the ANGI reverse split, rounded to the announced precision.'}
def ratio(s):
    n,_,d=s.partition('/')
    return D(n)/D(d or '1')
def amounts():
    terms=[r.split() for r in TERMS.strip().splitlines()]
    targets={(x,d) for d,x,*_ in terms}|set(VENDOR)
    prices={};quotes={}
    trade_dates={t[0] for t in targets}
    with duckdb.connect() as db:
        parents=db.execute(f"""select audit,part,ticker,d,prev,pc,op from '{work}/audit-bars.parquet'
           where ticker in (select unnest(?)) and d in (select unnest(?))""",[list(trade_dates),list({t[1] for t in targets})]).fetchall()
        prices={(x,d):(a,p,prev,D(str(pc)),D(str(op))) for a,p,x,d,prev,pc,op in parents if (x,d) in targets}
        names={r[4].lstrip('+=') for r in terms}
        for t,d,op,cl,vol,name in db.execute(f"""select ticker,d,op,cl,vol,name from '{work}/*-tape.parquet'
           where ticker in (select unnest(?)) and d in (select unnest(?))""",
           [list(names),list({v[2] for v in prices.values()}|{t[1] for t in targets}|{'2022-03-09'})]).fetchall():
            quotes[t,d]=(D(str(op)),D(str(cl)),vol,name)
    assert set(prices)==targets,(targets-set(prices))
    records=[]
    for d,t,child,units,mark,*key in terms:
        a,p,prev,pc,parent_open=prices[t,d]
        closing=not mark.startswith('+')
        session=('2022-03-09' if t=='BBU' else prev) if closing else d
        q=mark.lstrip('+=')
        op,cl,vol,name=quotes[q,session]
        assert vol>0 and (session<d if closing else session==d)
        if mark.startswith('='):
            value=pc-cl
            method='ex-distribution parent close'
        elif not closing:
            method='regular open reinvestment'
            # Translate the delivered instruments into the parent's basis.
            # Their combined marked return equals the adjusted parent return.
            value=pc*(1-parent_open/(parent_open+ratio(units)*op))
        else:
            method='distributed security close'
            value=ratio(units)*cl
            if t=='CENT':
                value/=D('1.25')
            elif t=='LBTYB':
                value/=D(10)
                method='convertible share equivalent'
        assert 0<value<pc,(t,value,pc)
        records.append(dict(audit=a,part=p,symbol=t,ex_date=d,child=child,units=units,method=method,
                             mark_symbol=q,mark_date=session,mark=cl if closing else op,mark_volume=vol,
                             prior_date=prev,prior=pc,opening=parent_open,value_usd=value,source=SOURCES[key[0] if key else t],
                             note=NOTES.get(t,'')))
    factors={(r['symbol'],r['day']):D(r['shares']) for r in read_csv(work/'instruments-actions.csv')
             if (r['symbol'],r['day']) in VENDOR and r['shares']}
    for (t,d),(key,child,units) in VENDOR.items():
        a,p,prev,pc,parent_open=prices[t,d]
        v=factors[t,d]
        assert v>1
        records.append(dict(audit=a,part=p,symbol=t,ex_date=d,child=child,units=units,method='vendor price factor',
             mark_symbol='',mark_date='',mark='',mark_volume='',prior_date=prev,prior=pc,opening=parent_open,
             value_usd=pc*(1-1/v),source=SOURCES[key],
             note=f'Massive factor 1/{v} used for price only. The distribution is a different security.'))
    records.sort(key=lambda r:(r['ex_date'],r['symbol']))
    assert len(records)==len(targets)
    save(root/'priced-distributions.csv',records)
    return {(r['symbol'],r['ex_date']):r for r in records}
if __name__=='__main__':
    data=amounts()
    print(len(data),Counter(r['method'] for r in data.values()))
    for r in data.values():
        ret=float(r['opening']/(r['prior']-r['value_usd']))-1
        if abs(ret)>.12:print(r['symbol'],r['ex_date'],round(ret,3),r['prior'],r['opening'],str(r['value_usd'])[:8])
