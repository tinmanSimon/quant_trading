"""Reviewed inclusions/exclusions. Each decision applies to a dated candidate in this audit.
Ticker text, price proximity or a company-level CIK alone do not authorize a link.
"""
import re
MASSIVE="https://massive.com/docs/rest/stocks/tickers/all-tickers"
EVENTS="https://massive.com/docs/rest/stocks/tickers/ticker-events"
SHORTCUTS=set('CEAD>BNC CEADW>BNCWW RWOD>KLTO RWODW>KLTOW VRAR>BTLN SUUN>POWB EMLD>FLDD FTRK>FTRKD WALD>MLKMF QTNT>QTNTQ USCT>USCTD'.split())
SEPARATE={}
for keys,note in [
 ('CCIR>CCII CFV>CFFS IPCX>IPXG IPEX>IPHX PLMJ>PLMK CCIRW>CCIIW CMIIU>CCCTU VPCC>VPCB','Different acquisition vehicles.'),
 ('LGF.A>STRZ LGF.B>STRZ BRG>BHM','Spin-off, class consolidation or mixed consideration.'),
 ('DISCB>WBD DISCA>WBD DISCK>WBD','Several simultaneous share classes merged. No unique predecessor.'),
 ('FGMC>ICCT','FGMC owners received convertible preferred shares, not ICCT common.'),
 ('BNRE.A>BNT','Separate class A-1 non-voting instrument.'),
 ('NEWTZ>NEWTO NEWTL>NEWTH METCL>METCI','Different debt instruments.'),
 ('QRTEA>QVCGB QRTEB>QVCGA VIAC>PARAA VIACA>PARA QVCGA>QVCGQ QVCGB>QVCAQ FAT>FABTQ FATBB>FATAQ AFINP>RTLPO TRINI>TRNZ TRINZ>TRNI GGLAP>GOOGN GGLBP>GOOGM AACT.U>KDKRW FACT>CSLRW','Different issue, class or maturity.'),
 ('YOOV>CHGA RNAM>RNA WGHTQ>WW CORZQ>CORZ CRZWQ>CORZZ QVCAQ>QVCG','Replaced or retired securities, no simple continuation.'),
 ('ATC>ATCD CCCM>CCCMF CCRD>CCRDF CIT>CITZ CLAY>CLAYF ENG>ENGY FRG>FRGY FRTA>FRTAF SIER>SIERF VLTA>VLTAF VENA>VENAF ESGR>ESGRF','Different security despite the shared prefix.'),
 ('GLBAV>GLIBA LILPV>LILAP INXB>INBX INXBV>INBX BRUKV>BRKRP FAVTV>FTAIM NWTKV>NEWTP STIVV>SATA SMCIV>SMCIP','When-issued or temporary pricing line.'),
 ('INVVY>INDV','Separate depositary receipt.'),
 ('BMTC>FULT BMTC>FULTP','Unrelated listings, both traded on the boundary.'),
 ('EQOS>EQOSF','OCC confirms the change to EQOSQ. No independent support for the one-day intermediate quote.'),
]:
 for k in keys.split():SEPARATE[k]=note
# Exact primary-source references and specific dated decisions
EVIDENCE={
 'AACI>RZLV':'aaci1','AACIW>RZLVW':'aaci1','AACI>XRPN':'xrpnc','AACIW>XRPNW':'xrpnc','AACIU>XRPNU':'xrpnc',
 'BCCQ>IPXX':'ipxx','CRACU>CRAQU':'cracu','FB>META':'meta','META>METV':'roundhill',
 'CIGL>YOOV':'cigli','YOOV>CIGL':'cigl','MSPR>LIFW':'mspri','LIFW>MSPR':'mspr2',
 'FLD>FLDD':'fld','FLDD>FLD':'fldiii','IHYF>GTOQ':'iyhf','WKEY>WQEY':'wqey',
 'BNOX>NEUP':'bnox','TCAC>SBIG':'tcac','VCXA>AAGR':'vcxa','BRLI>NUKK':'nkr','GLBL>ALTI':'glbl',
 'TRINI>TRNI':'trni','TRINZ>TRNZ':'trni','SAG>INEO':'sag2','GGPI>PSNY':'ggpip','EQOS>EQOSQ':'eqosf',
 'TWNT>LLAP':'twnt','MACI>EVRL':'macipr','METX>BTCT':'meth','CCHH>FDVS':'cchh','RYET>FMND':'ryet',
 'HSON>STRR':'web_strr','HMST>MCHB':'web_mchb','CVCY>CWBC':'web_cwbc','INDV>SUPN':'web_ttgt',
 'BNRE>BNT':'bnrepass','PDLB>PDLB':'pdlbp','ALSA>ALSAF':'alsa',
}
# These supplements have the same issue on both sides. The non-local windows are
# included only when a connection to a reviewed local anchor exists.
PAIRS=set("""
AACT.WS>KDKRW AFINO>RTLPO AIFER>PGACR ANTE>YDKG CGCTW>FACWW CJJD>RDGT ENCP>GTI FGNXP>FGCPP GLYC>CBIO
HAPP>PAVS HONDW>IMSRW IPODW>CCAQW JFBRW>NEXRW LOKVW>TMSWW MBAVU>VLOSU MBAVW>VLOSW QLI>BGM
SDH>EPOW SGH>PENG SVACW>GFUZW ALIS>GVAI APAD>ENHA CCCX>INFQ CCXIW>AGLTW DSACW>NOTE.WS FIHL>PLGO
GLTA>MRT IGT>BRSL IVAN>SES KOYN>FDGX KOYNU>FDGXU KOYNW>FDGXW LAAC>LAR RONI>NPWR SV>SMR VACI>NSTR
VGII>GROV YSAC>SKYH CACO>HTCO ETHMU>DYNCU ETHMW>DYNCW IIVIP>IIVI JABRR>ATLQR JABRU>ATLQU JABRW>ATLQW
PGHL>ZDAI YORKU>MCGAU YORKW>MCGAW FDP>DMC FITBM>FITBpM GRAF>TONT KRAQU>NTAQU KRAQW>NTAQW
CCCMW>BRRWW DYNXU>ETHMU DYNXW>ETHMW
AIB>AIBAF CAPT>CPTAF EVGR>EGRVF KAL>KALRQ LSB>LSBCF MNK>MNKTQ PITA>PITEF REE>REEAF SEV>SEVCQ SPI>SPIEF
SVMH>SVUHF TRIT>TRIRF AFMD>AFMDQ ALLG>ALLGF ATTO>ATTOF CASI>CASIF CSTE>CSTEQ CYRN>CYRNQ SSU>SSUNF
TSE>TSEOF VSTE>VSTTF FERVF>FER IZQVF>INDV MNKPF>MNK ORAAF>AUGO BRUKP>BRKRP FAVTP>FTAIM
GGLAP>GOOGM GGLBP>GOOGN NWTKL>NEWTP STIVP>SATA STVEP>SATS WSBCL>WSBCO
WALDF>MLKMF QTNTF>QTNTQ
""".split())
# Additional links between listings with no common dated identifier.
# tuple of old part, new part, specific reference
MANUAL=[
 ('AACI_2024','RZLV','aaci1'),('AACIW_2024','$RZLVW@2024-08-16','aaci1'),
 ('PDLB@1','PDLB@2','pdlbp'),
 ('$ALSAF@2024-12-24','$ALSAF@2025-02-18','alsa'),
 ('$WALDF@2026-10-05','$MLKMF@2026-10-08',''),
 ('$QTNTF@2023-01-03','$QTNTQ@2023-01-12',''),
]
def conditional(x,y):
    if x.startswith('NYMT') and y.startswith('ADAM'):return x[4:]==y[4:]
    return False
def wi(x,y,name):
    return 'w' in x+y or bool(re.search(r'when[- ]issued|ex[- ]distribution|[.]W[DI]$',name,re.I)) or x.endswith(('.WD','.WI')) or y.endswith(('.WD','.WI'))
EVIDENCE.update({'ENLTF>ENLT':'enlt','JUPGF>ATCX':'atlas','SEVCQ>SEVCF':'sono','SEVCF>SSM':'ssm',
 'SMLP>SMC':'smlp','IBO>ZOAR':'iboz','FFHL>RTC':'ffhl','IPEX>GOW':'gow','GATE>MGTE':'gateb','USCTF>SHAZ':'shaz','CLBR>PEW':'clbr'})
PAIRS.update("""ARMZF>ORAAF BRLIW>NUKKW FACT.WS>CSLRW FGFPP>FGNXP SPHAR>AIFER SPIEF>SPIEQ TSEOF>TSEOQ WEJOQ>WEJOF
CITE>CRTAF DECA>DNQAF LYT>LYTHF MMV>MMVVF NFYS>NFSCF RTC>RTCJF WEL>WELNF ZLS>ZLSSF""".split())
EVIDENCE.update({'HTA>HR':'hr2','STAR>SAFE':'star2','XPER>ADEA':'xper22','VNTRQ>VNTRF':'vntr3','TRIS>HPAI':'trish','LEGT>ENRD':'enrd'})
MANUAL.extend([
 ('$CVMCA@2022-03-21','$CVMCA@2023-09-21',''),
 ('$CVMCA@2023-09-21','$CVMCA@2024-01-05',''),
 ('$ELEMF@2021-12-31','$ELEMF@2025-10-14',''),
 ('$ENLTF@2022-04-19','$ENLTF@2023-01-05','enlt'),
 ('$GCEA@2022-04-08','$GCEA@2022-12-19',''),
 ('$YNDX@2021-12-31','NBIS','nbis'), ('ATEK','$AGXI@2026-12-02','atekh'),
 ('EFSH','$LBRA@2025-10-15','eflb'), ('RACY','$ACQC@2026-02-20','racy'), ('STAF','$STAFQ@2025-09-10','tl25'),
 ('$TETEF@2025-01-23','BBCI','bbc'),('NTP','$NTPIF@2022-11-21','ntp'),('CO','$CORBF@2023-06-08','tl23'),
 ('$CALIQ@2022-06-24','$CALIQ@2024-12-20',''), ('$CALIQ@2024-12-20','$CALIQ@2025-10-09',''),
 ('$ASHI@2022-07-14','$ASHI@2024-12-10',''),
 ('$PHOS@2021-12-31','PHOS@1',''),('PHOS@1','$PHPS@2026-10-29',''),
 ('$VNTRF@2023-10-13','$VNTRD@2024-01-23','vntr3'),
 ('$VNTRD@2024-01-23','$VNTRF@2024-04-16','vntr3'),
 ('$VNTRF@2024-04-16','$VNTRF@2026-10-01','vntr3'),
])
SEPARATE.update({k:'Exchange by tender election. No single automatic change.' for k in ('CTBB>CTGG','CTBB>CTHH','CTDD>CTGG','CTDD>CTHH')})
# Stock conversions and temporary OTC placements identified on the final pass.
SEPARATE.pop('INXB>INBX')
# 46,605 public shares at March 31 and 46,605 immediately after closing.
MANUAL.append(('GATE','$MGTE@2025-04-10','gateb'))
EVIDENCE.update({'INXB>INBX':'inxb'})
MANUAL.extend([
 ('ICCT_2022','ICCT_2025','icct'), ('LOGC_2025','LOGC_2025_2','logc'), ('MTAL_2022','MTAL_2025','mtal'),
 ('$BRPHF@2021-12-31','GLXY','galaxy'),
 ('$LYTHF@2025-03-31','$LYTHD@2025-09-26',''), ('$LYTHD@2025-09-26','$LYTHF@2025-11-11',''),
 ('$IZQVF@2021-12-31','$IZQVD@2022-10-17','iso'),('$IZQVD@2022-10-17','$IZQVF@2022-11-11','iso'),
 ('AFJKR','$AFJRF@2026-12-08','afjrf'),('AFJKU','$AFJUF@2026-12-15','afjrf'),('YHNAU','$YHNUF@2026-11-09',''),
 ('CSSEN','$CSSNQ@2024-07-03',''),('PIAI','$PRIAF@2023-09-15',''),
])
MANUAL.extend([
    ('$AGCGL@2022-09-12', 'AGNCL', ''),
    ('$AGNNL@2025-09-09', 'AGNCZ', ''),
    ('$BUSEL@2025-05-19', 'BUSEP', ''),
    ('$MBIEL@2024-11-22', 'MBINL', ''),
    ('$MBIPL@2022-09-23', 'MBINM', ''),
    ('$MBNKG@2025-05-21', 'MBNKO', ''),
    ('$MCSAP@2025-03-24', 'STRF', ''),
    ('$MCSTP@2025-07-28', 'STRC@2', ''),
    ('$MCSYP@2025-06-09', 'STRD', ''),
    ('$MROCL@2025-03-21', 'MCHPP', ''),
    ('$MSBSL@2022-08-22', 'MSBIP', ''),
    ('$MSTEP@2025-02-04', 'STRK', ''),
    ('$OXFCP@2022-06-14', 'OXLCN', ''),
    ('$OXFRP@2026-03-19', 'OXLCM_2026', ''),
    ('$RNGTF@2021-12-31', '$RNGTD@2022-05-04', ''),
    ('$UMBXL@2025-06-11', 'UMBFO', ''),
    ('$VLYNP@2024-08-02', 'VLYPN', ''),
    ('$WTFPL@2025-05-21', 'WTFCN', ''),
    ('$HBNJL@2023-03-02', 'HBANL', ''),
])
MANUAL.extend([
 ('LION_2024','LION_2025','lionz'),('TURN','MLCI','mlcir'),('$PRIAF@2023-09-15','CCG','globeimp'),
 ('DCOMG','$DCBG@2026-04-07','dcbg'), ('OPINL','$OPIRL@2025-10-07','opirl'),('$OPIRL@2025-10-07','$OPIRQ@2025-11-03','opirl')
])
# Mandatory exchanges independently checked during the action scan.
MANUAL.extend([
 ('$NUSI@2021-12-31','$NUSI@2024-11-11','nusi22'),
 ('$APO@2021-12-31','APO','apo22'),
 ('PRSR','$LDTC@2023-12-22','prsr3'),
 ('$LDTC@2023-12-22','$LDTCF@2025-06-20','ldtc'),
])
EVIDENCE.update({'FULC>SLTE':'fulc26','FIAC>DEVS':'fiac2','OAS>CHRD':'oas','CBIO>GYRE':'gyr2'})
MANUAL.extend([
 ('CAEP','AIIR','caep'), ('CEPT','$SECZ@2026-07-02','cept'), ('JFB','$XTND@2026-09-04','jfb'),
 ('LCW','INV','lcw'), ('MGOL_2025','HMR','mgol'), ('MHLD','KG','mhld'), ('NHIC_2026','NWCL','nhic'),
 ('PLL','ELVR','pll'), ('SGN','AIB_2026','sgn'), ('SONN_2025','PURR','sonn'),
 ('TTNP','BTTC@2','ttnp'), ('VCIC','CSHR','vcic'), ('SHYF','AEBI','shyf')
])
MANUAL.extend([
 ('LTHM','ALTM@2','lthm2'),('VSTO','GEAR','vstoz'),('WRK','SW','wrka'),
 ('BTWN','MNY','btwn'),('CIIG','ZAPP','ciig'),('GENQ','ESGL','genq'),
 ('GOGN','$LZM@2023-07-06','gogn'),('HPX','AMBI','hpx1'),('JCIC','BAER','jcic'),
 ('LION_2023','SMX','lion23'),('OTMO','ULY','otmo'),('WWE','TKO','wwe23'),
 ('EXTN','$EFXT@2022-10-13','extn'),('NP_2022','$MATV@2022-07-06','nph'),
 ('RADA','DRS','rada'),('XPOA','QBTS','xpoaz'),('DMYY','HQ','dmyyz'),
 ('$GRTXD@2026-07-13','OBX','tksu')
])
MANUAL.extend([
 ('HCVI','NAMM','hcvi'),('CANB','$NASC@2025-09-16','canbnew'),('$CBRA@2025-06-17','CABR','cabr2')
])
EVIDENCE.update({'AACI>XRPN':'aqma','FI>FISV':'brq','FIXX>QTTB':'fmcix','HUGE>QNTM':'hgl','KTRA>HURA':'hura','GRPH>LENZ':'sftx','AVTE>JBIO':'jbio'})
MANUAL.append(('TWOA','$LPA@2024-03-28','lpaag'))
MANUAL.append(('LGVC','NUVO','lgvc'))
EVIDENCE.update({'NXTC>AVRX':'nxtc','TMDIF>CNVIF':'cnv24','RLYB>AVZO':'avzo26'})
