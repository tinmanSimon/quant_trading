"""Close out secondary event leads against the reviewed entitlements and direct issuer records."""
from inventory import *
from noncash import SOURCES
from decimal import Decimal
split_sources={
    "IRON": "https://ir.discmedicine.com/news-releases/news-release-details/disc-medicine-announces-completion-merger-gemini-therapeutics",
    "ASTI": "https://www.sec.gov/Archives/edgar/data/1350102/000156459022020805/asti-424b3.htm",
    "GCBC": "https://www.globenewswire.com/news-release/2023/02/21/2612462/35686/en/Greene-County-Bancorp-Inc-Declares-Two-For-One-Stock-Split.html",
    "MDRR": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2024-322",
    "WTER": "https://www.sec.gov/Archives/edgar/data/1532390/000168316825009340/alkaline_ex9901.htm",
    "SCPX": "https://www.sec.gov/Archives/edgar/data/1476963/000107997325000102/ex99x1.htm",
    "POM": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2026-743",
    "KIDZ": "https://www.sec.gov/Archives/edgar/data/2022308/000147793226004846/kidz_8k.htm",
    "HON": "https://www.sec.gov/Archives/edgar/data/773840/000077384026000080/hon-20260615.htm",
    "CYAN": "https://www.cyanotech.com/wp-content/uploads/2026/02/Cyanotech-Schedule-13E-3-Amendment-2.pdf#page=3",
    "VTAK": "https://www.globenewswire.com/news-release/2025/08/15/3134186/0/en/catheter-precision-inc-announces-effectiveness-of-1-for-19-reverse-stock-split.html",
    "NTRB": "https://www.nutriband.com/post/nutriband-inc-details-of-seven-for-six-forward-stock-split",
    "BURU": "https://d18rn0p25nwr6d.cloudfront.net/CIK-0001814215/aa57c480-a4cd-48cc-9008-7a3c4d9886d6.pdf#page=7",
    "WBUYF": "https://www.sec.gov/Archives/edgar/data/1946703/000121390025040795/ea0241381-6k_webuy.htm",
    "VTAK2": "https://www.sec.gov/Archives/edgar/data/1716621/000143774925027153/vtak20250813_8k.htm",
    "PIXY": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-594",
    "HUSN": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2022-29",
    "AGE": "https://www.sec.gov/Archives/edgar/data/1708599/000170859925000027/age-20241231.htm",
    "SMX": "https://www.sec.gov/Archives/edgar/data/1940674/000149315225018742/ex99-1.htm",
    "TQQQ": "https://prod.proshares.com/press-releases/proshares-announces-etf-share-splits-122021",
    "SQQQ": "https://prod.proshares.com/press-releases/proshares-announces-etf-share-splits-122021",
    "TRI": "https://www.thomsonreuters.com/en/press-releases/2023/june/thomson-reuters-announces-share-consolidation-ratio-for-return-of-capital-transaction",
    "GMEX": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2026-675",
    "TMDIF": "https://www.sedarplus.ca/csa-party/records/document.html?id=d73383fa9d13d20cde7ab5695196f5dbf3981364c9a9532557ded19653ababb9#page=1",
    "ACST": "https://www.nasdaq.com/press-release/acasti-pharma-announces-1-for-6-reverse-stock-split-2023-07-07",
    "AUID": "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-398",
    "JZXN": "https://nasdaqtrader.com/TraderNews.aspx?id=ECA2023-396",
    "ADXN": "https://nasdaqtrader.com/TraderNews.aspx?id=ECA2023-608",
    "QTIH": "https://www.sec.gov/Archives/edgar/data/1844505/000162828025046240/ex991qtirelistingreversest.htm"
}
REASONS={
  'TQQQ':'First post-split prices at the open on January 13.', 'SQQQ':'First post-split prices at the open on January 13.',
  'ASTI':'One for 5,000 effective January 28 after trading.', 'HUSN':'Nasdaq 1 for 2.2 effective February 15.',
  'NTRB':'Use the August 12 ex-date. August 25 was the payment date.', 'IRON':'One for ten for Gemini holders at the Disc merger.',
  'GCBC':'Two for one, effected as a stock dividend.', 'TRI':'Keep the precise vendor ratio which rounds to the issuer figure 0.963957. Count the simultaneous return of capital once.',
  'ACST':'First market open following July 7.', 'JZXN':'Nasdaq confirms Monday July 10.',
  'AUID':'Nasdaq confirms Monday July 10.', 'PIXY':'Nasdaq confirms October 16.',
  'ADXN':'Nasdaq confirms October 23.', 'AGE':'One for 35.17 at combination.',
  'MDRR':'One for ten followed by five for one. Continuing holders receive a net half share.',
  'BURU':'One for 40 first applied July 24. Use dated temporary ticker BURUD.',
  'TMDIF':'Conavi consolidation. No price between the two suggested market dates. Use the US vendor effective date.',
  'SCPX':'The issuer cancelled the proposed reverse split on January 17.',
  'WBUYF':'One for 40 followed by one for three. Use one for 120 on the earlier share basis.',
  'VTAK':'One for 19 on August 15.', 'SMX':'Use the exact issuer denominator of 10.89958.',
  'QTIH':'Use first split-adjusted session October 24.', 'WTER':'Use the final executed ratio of one for ten.',
  'CYAN':'Cash out fractional holders, then restore the shares of continuing holders. No net change for continuing holders.',
  'KIDZ':'Final approved ratio of one for fifteen.', 'GMEX':'First post-split prices on Monday September 28.'}
def splits():
    rows=[]
    for r in read_csv(work/'secondary-check.csv'):
        if r['kind']!='split' or r['category']=='same':continue
        s=r['x']
        action=next((v for v in ledger[r['frm'] or r['to']] if Decimal(v['shares'])!=1 and
                 abs((date.fromisoformat(v['ex_date'])-date.fromisoformat(r['day'])).days)<=15),{})
        boundary=r['category']=='boundary'
        if boundary:assert not action
        else:assert bool(action)==(s not in ('SCPX','CYAN'))
        why='No price on both sides within this holding history.' if boundary else REASONS[s]
        rows.append(dict(ticker=s,review_date=r['day'],comparison=r['category'],ex_date=action.get('ex_date',''),
                    shares=action.get('shares',''),decision=why,source='' if boundary else split_sources[s],screen=r['source']))
    save(root/'split-crosscheck.csv',rows)
    print('Split exceptions',len(rows))
RIGHTS={'DSGR','OXSQ','LGVN','GLIBA','GLIBK','EOSE','KLXE','RENT'}
WARRANT={'SQFT','AEZS','BBBY','SKYD'}
OTHER={'SHIP':'One USEA per 118 on June 27. Cash paid separately. No price by the ex-date. First observed USEA price July 6.',
      'AULT':'Illiquid restricted securities and warrants. No reliable separate mark.',
      'LVO':'One PODC for 21 on September 5. First observed quote September 8. No trade value on the ex-date.',
      'HUGE':'Distribution of Celly shares. No contemporaneous public quote for delivery.',
      'CRESY':'Deliverable clarification for the December 6, 2023 event already priced. No second dividend.',
      'QNTM':'Contingent litigation proceeds, outside a gross-cash index.',
      'JAGX':'Separate preferred security. No reliable separate value on ex-date.',
      'ABVC':'The proposed distribution was postponed. No distribution on this date.',
      'SNTI':'Contingent value rights. No fixed cash amount.'}
def distributions():
    marks=read_csv(root/'priced-distributions.csv')
    rows=[]
    matched=set()
    for r in read_csv(work/'spin-leads.csv'):
        t=r['ticker']
        prices=[(i,x) for i,x in enumerate(marks) if x['symbol']==t and
              abs((date.fromisoformat(r['day'])-date.fromisoformat(x['ex_date'])).days)<=45]
        if prices:
            if len(prices)>1:
                # The Liberty Formula One series made two different deliveries in 15 days.
                prices=[(i,x) for i,x in prices if x['child']==r['target'] and x['ex_date']==r['day']]
            assert len(prices)==1,r
            i,x=prices[0]
            if i in matched:
                # The single ex-distribution parent quote captures both share classes.
                assert t=='INPX'
                rows[-1]['delivery']='CXAI and unlisted Class C'
                continue
            matched.add(i)
            rows.append(dict(symbol=t,lead=r['day'],priced=x['ex_date'],delivery=x['child'],review=x['method'],source=x['source']))
            continue
        if t in RIGHTS:why='Rights offering. Requires a separate subscription decision.'
        elif t in WARRANT:why='Issued warrants. Exercise and separate sale value excluded.'
        else:why=OTHER[t]
        key={'GLIBA':'GCI','GLIBK':'GCI','CRESY':'CRESYdeliverable','JAGX':'JAGXpref'}.get(t,t)
        rows.append(dict(symbol=t,lead=r['day'],priced='',delivery=r['target'],review=why,source=SOURCES[key]))
    for i,x in enumerate(marks):
        if i not in matched:
            rows.append(dict(symbol=x['symbol'],lead='',priced=x['ex_date'],delivery=x['child'],review=x['method'],source=x['source']))
    save(root/'distribution-scope.csv',rows)
    print('Distribution leads',len(rows),'unpriced or duplicate',sum(not r['priced'] for r in rows))
if __name__=='__main__':
    ledger=defaultdict(list)
    for r in read_csv(work/'actions.csv'):ledger[r['audit']].append(r)
    splits()
    distributions()
