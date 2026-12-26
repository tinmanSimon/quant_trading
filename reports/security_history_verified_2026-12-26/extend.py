"""Make a second audit in isolation. Keep all original routes and record the reason for each changed link."""
from inventory import *
from plan import review,assemble
from datetime import timedelta
import shutil
prior=root.parent/'security_history_2026-12-26'
old=work.parent/'security-history-2026-12-26'
terms=json.loads((root/'additional-sources.json').read_text())
def create():
    urls=json.loads((prior/'sources.json').read_text())
    urls.update({'extra_'+k:v for k,v in terms.items()})
    (root/'sources.json').write_text(json.dumps(urls,sort_keys=True,indent=2)+'\n')
    nodes={r['part']:r for r in read_csv(old/'nodes.csv')}
    chains=json.load(open(old/'chains.json'))
    edges={(r['old'],r['new']):r for r in read_csv(old/'accepted.csv')}
    decisions={(r['old'],r['new']):r for r in read_csv(old/'link-decisions.csv')}
    additions=[]
    corrections=[]
    original=json.load(open(prior/'published/allocation.json'))['ids']
    def path(part):
        found=[c for c in chains if part in c]
        assert len(found)==1,part
        return found[0]
    def link(a,b,source,why):
        assert a in nodes and b in nodes,(a,b)
        x,y=nodes[a],nodes[b]
        assert x['last']<y['first'],(x,y)
        d=(date.fromisoformat(y['first'])-date.fromisoformat(x['last'])).days
        r=dict(old=a,new=b,x=x['ticker'],y=y['ticker'],left=x['last'],right=y['first'],gap=d-1,
            relative=round(float(y['first_open'])/float(x['last_close']),6) if float(x['last_close']) else '',
            strength=6,why=why,evidence='reviewed',proof=terms[source],previous_name=x['last_name'],
            next_name=y['first_name'],shared_class='',shared_figi='',shared_cik='')
        additions.append(r)
        edges[a,b]=decisions[a,b]=r
    def after(a,b,source,why):
        c=path(a)
        assert c[-1]==a and all(b not in t for t in chains)
        link(a,b,source,why)
        c.append(b)
    def before_part(a,b,source,why):
        c=path(b)
        assert c[0]==b and all(a not in t for t in chains)
        link(a,b,source,why)
        c.insert(0,a)
    def unify(a,b,oldkey,newkey,source,why):
        x,y=path(a),path(b)
        assert x[-1]==a and y[0]==b and x!=y
        link(a,b,source,why)
        corrections.append(dict(audit=oldkey,keep=original[oldkey],retire=original[newkey],
                            predecessor=a,successor=b,basis=why,source=terms[source]))
        chains.remove(y)
        x.extend(y)
    # Confirmation from the regulatory OTC Daily List and dated exchange notices.
    # Preserve the exact contract, e.g. a warrant remains separate from the common.
    before_part('$SRNA@2021-12-31','CEAD','fin_sr','Surna changed its company name and symbol to CEA Industries. FINRA 226513.')
    before_part('$CLNH@2021-12-31','NUTX','fin_nu','Clinigence changed its trading name to Nutex Health at Nasdaq listing. FINRA 231615.')
    after('CRWG@1','$CRWGD@2022-11-03','fin_pe','CrowdGather became Perigee. Net 1 for 400 consolidation for continuing holders. FINRA 246612.')
    after('$CRWGD@2022-11-03','$PEHD@2022-11-23','fin_pe','Retirement of temporary Perigee code. FINRA 248496. Reuse of CRWG by an ETF remains separate.')
    a,b,c='EQOS','$EQOSF@2022-11-30','$EQOSQ@2022-12-01'
    e=path(a)
    assert e[1]==c
    del edges[a,c]
    decisions.pop((a,c),None)
    e.insert(1,b)
    link(a,b,'fin_eq','The first EQONEX OTC day traded under EQOSF. FINRA 248905.')
    link(b,c,'fin_eq','EQONEX received its bankruptcy suffix on the following day. FINRA 248906.')
    for a,b,src,x in [
        ('$BNIXW@2021-12-31','VWAVW','vw',309218),
        ('$HCVIW@2022-01-03','NAMMW','nw',306826),
        ('$BRZHW@2024-08-21','YDESW','brz',311975),
        ('$SVIWF@2025-10-22','NUCLW','svnu',322337),
        ('$DMYYW@2025-09-30','HQWWW','dm',324146),
        ('$TLGWF@2024-12-11','USDEW','tl',330174),
        ('$TETWF@2025-01-23','BBCIW','tet',336098),
    ]:
        before_part(a,b,'fin_'+src,f'One successor warrant per warrant. The common stock has a separate history. FINRA {x}.')
    for a,b,src,x in [
        ('$BREZW@2021-12-31','$BRZHW@2024-08-21','finra',289710),
        ('$SVIIW@2022-10-28','$SVIWF@2025-10-22','sv2',315145),
        ('$DMYY.WS@2022-11-29','$DMYYW@2025-09-30','dmotc',313976),
        ('$TLGYW@2022-01-21','$TLGWF@2024-12-11','kt',296476),
        ('$TETEW@2022-03-14','$TETWF@2025-01-23','finra',298487),
    ]:
        before_part(a,b,'fin_'+src,f'Listed warrant continued on the OTC market. FINRA {x}.')
    # Some earlier OTC fragment endpoints were separated by a long period without trades.
    for symbol,ref in {'BLUAF':'bluaf','CBRRF':'cbr','CLRCF':'clrc','CMCAF':'piermont','GGAAF':'ggaaf',
                       'IVCAF':'libity','IXAQF':'ixaqf','MSSAF':'mssaf','PHYTF':'phytf','KALRQ':'kalrq',
                       'RMGCF':'rmgcf','ZLSSF':'zlssf','EURKU':'eurku'}.items():
        keys=sorted((p for p,t in nodes.items() if t['ticker']==symbol),key=lambda p:nodes[p]['first'])
        for a,b in zip(keys,keys[1:]):
            why='Same issue in dated references through a gap with no trades.'
            if symbol=='CMCAF' and b.endswith('08-19'):why+=' Capitalworks renamed Piermont Valley.'
            if symbol=='IVCAF':why+=' Investcorp AI renamed Libity.'
            after(a,b,ref,why)
    after('ASPCU_2026','$APCUF@2026-12-09','apcuf','A SPAC III units moved OTC. The separately traded Class A security is ASPCF.')
    after('SHAP','$SACQF@2024-09-09','spree','Spree Acquisition Corp 1 Class A resumed in the OTC market.')
    after('CPTK','$CRWPF@2026-12-14','crown','Crown PropTech confirms OTC quotation of its Class A shares under CRWPF.')
    after('TCGL','$TCGLF@2026-06-24','tcgl2','The issuer confirms OTC quotation following suspension of its listing.')
    after('PLAO','$PLAOF@2025-08-22','plao','Patria Latin American Opportunity Class A traded OTC before the terminal redemption.')
    after('YGF','$YGFGF@2024-03-26','ygf','YanGuFang ordinary shares quoted OTC following the exchange halt.')
    after('XTKG','$XTKGF@2026-09-28','xtkg3','X3 Holdings Class A resumed OTC after the exchange suspended trading.')
    after('$XTKGF@2026-09-28','$XTKGD@2026-12-15','xtkg','X3 temporary code on the 1 for 6 consolidation.')
    before_part('$FRRVF@2022-01-26','$FERVF@2023-08-01','fer','One successor Ferrovial ordinary share per old share. The cash scrip election is taken once.')
    before_part('$WPLCF@2021-12-31','WSE','wise_ex','Wise Class A exchange one for one. The separately traded ADR is excluded.')
    before_part('$SMDM@2021-12-31','MICS','singing','Singing Machine consolidated 1 for 30 immediately before listing.')
    before_part('$AMROF@2023-03-01','AMRO','amro','Amaero redomiciled. One common share for every 40 former ordinary shares.')
    before_part('$AMROF@2022-03-23','$AMROF@2023-03-01','amrof','Same ordinary line following an interval of no trading.')
    before_part('$NYAXF@2022-06-03','NYAX','nyax','Nayax consolidated 1 for 10 before listing. Apply the OTC event once.')
    a,b,c='$ELEMF@2021-12-31','$ELEMD@2025-09-16','$ELEMF@2025-10-14'
    e=path(a)
    assert e[1]==c
    del edges[a,c]
    decisions.pop((a,c),None)
    e.insert(1,b)
    link(a,b,'element2','Elemental traded on the new 1 for 10 basis under a temporary symbol.')
    link(b,c,'element2','Elemental resumed its prior symbol after the consolidation.')
    unify('$CGRNQ@2023-10-05','$CGEH@2025-01-06','CGRN','CEPL','cgrn','Common shareholders received one successor share per old share. The quotation gap remains.')
    unify('TRCA','CREV','TRCA','CREV','tract','Twin Ridge public holders received one ordinary share for every ten old shares. Assume no redemption.')
    unify('$PLMJF@2025-01-28','TREO','APTM','TREO','tacrights','Plum non-redeeming public holders exchanged one for one before a 1 for 4 consolidation. The separate target traded concurrently.')
    after('MBSC','$GFR@2023-09-21','mbsc','Greenfire issued 755,707 common shares for the 755,707 surviving MBSC public shares.')
    after('TKAT','$MI@2023-09-18','tkat2','Takung common holders received the same number of NFT Limited Class A shares on redomiciliation.')
    after('$DNQAF@2025-04-16','$SMNR@2025-09-23','deca','Denali holders received one New Semnur share per non-redeemed ordinary share.')
    before_part('$CSLWF@2025-01-22','FUSEW','cslmw','The outstanding public warrant became a warrant for one domestic common share. No ordinary shares in this path.')
    before_part('$CSLMW@2022-03-07','$CSLWF@2025-01-22','cslmfi','OTC quotation of the CSLM public warrant.')
    for a,b,oldkey,newkey,src,why in [
        ('AZPN@1','AZPN@2','AZPN@1','AZPN@2','azpn_final','Each old share received 0.42 new shares and $87.69. Carry the quoted successor with the cash adjustment.'),
        ('TTGT@1','TTGT@2','TTGT@1','TTGT@2','ttgt_final','One new TechTarget common share per old share with final cash of $11.695464.'),
        ('$WGHTQ@2025-05-16','$WGHW@2025-06-27','WW@1','WW@2','ww_final','FINRA confirms 0.01073733 new common shares per old share from the plan. There is a gap before the first successor quote.'),
        ('FACT_2023','$CSLR@2023-07-18','FACT_2023','SPWR_2025','fact','FACT Class A converted one for one to Complete Solaria common.'),
        ('DCRD','HHRS','DCRD','HHRS','dcrd','DCRD Class A exchanged one for one in the SPAC amalgamation.'),
        ('CHAA','CGBS','CHAA','CGBS','chaa','Each Catcha Class A exchanged for one public company ordinary share.'),
        ('PGSS','SHMD','PGSS','SHMD','pgss','Schmid issued one registered share for each remaining Pegasus Class A share.'),
        ('KWAC','BCG','KWAC','BCG','kwac','Each Kingswood common exchanged for one share in Binah.'),
        ('CHEA','SELX','CHEA','SELX','chea','Chenghe Class A exchanged for one Semilux ordinary share.'),
        ('$CSLMF@2025-01-22','FUSE','CSLM','FUSE','cslm','CSLM Class A converted one for one to domestic common.'),
        ('DIST','YOUL','DIST','YOUL','dist','Each Distoken ordinary share converted into one Class A share represented by one Youlife ADS.'),
        ('$RCFAF@2024-11-18','BGL','RCFA','BGL','rcfa','Perception Class A converted one for one into Blue Gold Class A.'),
        ('IRAA','LIMN','ATVC','LIMN','iraa','Each Iris Class A exchanged for one Liminatus common share.'),
        ('$BFACF@2024-12-23','KIDZ','BFAC','KIDZ','bfac','Each Battery Future ordinary share exchanged for one Classover Class B share.'),
        ('LATG','KBSX','LATG','KBSX','latg2','Each LATG Class A converted to one FST ordinary share.'),
        ('TBMC','CYAB','TBMC','CYAB','tbmc','Each Trailblazer Class A converted into one Cyabra common share.'),
        ('MOBV','SVMH','MOBV','SVMH','mobv','Nasdaq merger terms provide 4.572479901 SRIVARU ordinary shares for each Mobiv share including bonus shares.'),
    ]:
        unify(a,b,oldkey,newkey,src,why+' Non-redeeming public holder.')
    save(root/'id-corrections.csv',corrections)
    save(root/'additional-links.csv',additions)
    save(work/'link-decisions.csv',list(decisions.values()))
    save(work/'accepted.csv',list(edges.values()))
    (work/'chains.json').write_text(json.dumps(chains,indent=1)+'\n')
    print(len(additions),'links and',len(corrections),'reviewed revisions')
    review(*assemble())
    assert all(t['first']<=t['last'] for t in read_csv(work/'timeline.csv'))
if __name__=='__main__':create()
