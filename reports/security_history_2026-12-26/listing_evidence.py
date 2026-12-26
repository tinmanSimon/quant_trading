"""Separate retrospective venue evidence from ticker validity and price events.

Attach a Form 25 only after checking date, issuer and instrument type. The date
of a Form 25 is a notice date, never substituted for a halt or an OTC trade.
"""
from sec_notices import SEC, dest, targets, read_csv, save, root, work, before
from collections import defaultdict, Counter
from datetime import date, datetime
from html import unescape
from pathlib import Path
import hashlib, json, re

DAY=r'((?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},?\s+20\d{2})'
SUSPENSION=(r'\b(?:was|were|has been|have been) suspended(?: from\*? trading)?'
            r'((?: before (?:the )?(?:market )?open(?:ed)?| prior to (?:the )?(?:market )?open|'
            r' immediately| at the close of (?:the )?market| after (?:the )?market close|'
            r' at market close| after (?:the )?close of (?:the )?(?:market|trading))?)'
            r' (?:on|since) '+DAY)
def dd(a,b):
    return (date.fromisoformat(a)-date.fromisoformat(b)).days
def compact(text):
    return ' '.join(unescape(re.sub(r'<[^<>]+>', ' ',text)).split())
def extract(pattern,text):
    m=re.search(pattern,text,re.S|re.I)
    return compact(m[1]) if m else ''
def field(key,text):
    return extract(r'<'+key+r'[^>]*>(.*?)</'+key+'>',text)

def notice(r):
    path=dest/Path(r['path']).name
    data=path.read_bytes()
    text=data.decode('utf-8',errors='replace')
    assert path.name in text[:90] and '<SEC-DOCUMENT>' in text[:80] and '</SEC-DOCUMENT>' in text
    parts=text.split('<TEXT>')
    if '<notificationOfRemoval>' in text:
        xml=parts[1]
        cik=extract(r'<issuer>.*?<cik>(.*?)</cik>',xml)
        assert cik.zfill(10)==r['cik'],(r,cik)
        cls=field('descriptionClassSecurity',xml)
        exch=extract(r'<exchange>.*?<entityName>(.*?)</entityName>',xml)
        after=compact(' '.join(parts[2:]))
    else:
        body=compact(parts[1])
        cls=extract(r'principal executive offices?\s*\.?\s*\)+\s*(.{2,1600}?)\s*\(\s*(?:Description|Title) of (?:the |each )?Class',body)
        if not cls and path.stem=='0001069996-22-000100' and 'Common Stock, $.01 par value' in body:
            cls='Common Stock, $.01 par value'
        if not cls and path.stem=='0001628280-24-013851' and 'Common stock, $0.00001 par value per share; Warrants' in body:
            cls='Common stock, $0.00001 par value per share; Warrants'
        exch=extract(r'((?:The )?Nasdaq (?:Stock Market|Capital Market)(?: LLC)?|New York Stock Exchange(?: LLC)?|NYSE American(?: LLC)?)',body)
        after=compact(' '.join(parts[2:]))
    stamps=[]
    for when,day in re.findall(SUSPENSION,after,re.I):
        d=datetime.strptime(day.replace(',',''),'%B %d %Y').date().isoformat()
        kind=('close' if 'close' in when.lower() else 'before open' if 'open' in when.lower()
              else 'immediate' if 'immediately' in when.lower() else 'unspecified')
        stamps.append((d,kind))
    for pattern,kind in [
        (r'\b(?:was|were) immediately suspended on '+DAY,'immediate'),
        (r"posted on the Exchange.s website on "+DAY+r",? and trading (?:in [^.]{1,140})?was immediately suspended\.",'immediate'),
        (r'\b(?:was|were|would be|had been) suspended(?: effective)? (?:on|since) '+DAY,'unspecified'),
        (r'Suspension of trading in [^\.]{1,110} was effective at the open of business on '+DAY,'before open'),
    ]:
        for day in re.findall(pattern,after,re.I):
            d=datetime.strptime(day.replace(',',''),'%B %d %Y').date().isoformat()
            if not any(s[0]==d for s in stamps):stamps.append((d,kind))
    stamp,when=stamps[0] if len(set(stamps))==1 else ('','')
    planned=set()
    if r['form'].startswith('25-NSE') and re.search(r'remov\w+ .*?listing',after,re.I):
        for day in re.findall(r'(?:opening of (?:business\*?|the trading session)|registration on the Exchange) on '+DAY,after,re.I):
            d=datetime.strptime(day.replace(',',''),'%B %d %Y').date().isoformat()
            if 0<dd(d,r['filed'])<=45:planned.add(d)
    return dict(cik=r['cik'],issuer=r['company'],form=r['form'],filed=r['filed'],exchange=exch,
                description=cls,suspended=stamp,timing=when,
                scheduled_removal=planned.pop() if len(planned)==1 else '',
                source=SEC+r['path'],sha256=hashlib.sha256(data).hexdigest(),
                audits=r['audits'])

def parse(*,partial=False):
    candidates=read_csv(dest/'selected.csv')
    rows=[notice(r) for r in candidates if not partial or (dest/Path(r['path']).name).is_file()]
    save(dest/'details.csv',rows)
    print(len(rows),'forms.',Counter((r['form'],bool(r['description'])) for r in rows),Counter(r['timing'] for r in rows))
    return rows

def delistings(t,e):
    raw=e.get(t['local'],{})
    if raw:
        assert raw['ticker']==t['ticker'] or raw['local_symbol']!=t['ticker'],(t,raw)
    return sorted(set(filter(None,[raw.get('delisted_on'),*raw.get('delisting_dates','').split('|'),
                                   *t['delisting_records'].split('|')])))

def kinds(desc):
    """Match the named instrument, ignoring the underlying denoted in unit/warrant terms."""
    # A Form 25 may list several distinct issues with clauses of their own.
    # Cutting everything after "each" in a unit also lost a separately
    # named warrant after the next separator.
    if ';' in desc:
        return set().union(*(kinds(item.strip()) for item in desc.split(';') if item.strip()))
    s=desc.lower().replace('’',"'")
    out=set()
    simple=re.sub(r'[, ]+(?:consisting|each|convertible|entitling|representing (?:[0-9]|one)|exercisable|that (?:can|entitle)|which (?:are|entitle))\b.*','',s)
    if re.match(r'^(?:common|preferred) stock purchase rights?\b',simple):return set()
    if re.search(r'\bwarrant|\bwt[s]?\b',simple):out.add('WARRANT')
    if re.search(r'\bunits?\b|\but[s]?\b',simple):out.add('UNIT')
    if re.search(r'\brights?\b',simple):out.add('RIGHT')
    if re.search(r'preferred|preference|\bpfd\b',simple):out.add('PFD')
    if re.search(r'\bnotes?\b|\bdeben|bonds?|debt',simple):out.add('DEBT')
    if re.search(r'\bads\b|\bamerican deposita?ry|\bamerican depository',simple):out.add('ADRC')
    if re.search(r'\bcommon\b|\bordinary\b|\bcapital stock\b|\bsubordinate voting|\bcommon shares?\b|\bcommon stock\b',simple):
        if not (out & {'PFD','DEBT'} and not re.search(r'^(?:class [ab] )?(common|ordinary)',simple)):
            out.add('CS')
    return out

def compatible(t,r):
    kinds_=kinds(r['description'])
    types=set(t['type'].split('|'))
    name=t['last_name']
    if re.search(r'when[- ]issued|ex-dist(?:ribution)?\b',name,re.I) or '_WI' in t['local']:return False
    if re.search(r'notes due|\bdebentures?\b|\b\d+(?:\.\d+)?% (?:senior )?notes?\b',name,re.I):
        types={'DEBT'}
    elif re.search(r'\bpreferred stock\b|cumulative (?:perpetual|pre)|\bpfd\b|depositary shares rep series',name,re.I):
        types={'PFD'}
    elif re.search(r'\bunits?\b',name,re.I) and not re.search(r'common units|partnership|^United',name,re.I):
        types={'UNIT'}
    if types & {'DEBT','PFD'}:
        # A filing may list common stock, notes and depositary shares together.
        if 'PFD' in types and re.search(r'\bpreferred\b|\bpfd\b',r['description'],re.I):kinds_.add('PFD')
        terms=set(re.findall(r'\b\d+(?:\.\d+)?%',name))
        desc=set(re.findall(r'\b\d+(?:\.\d+)?%',r['description']))
        if terms and desc and not {float(v[:-1]) for v in terms} & {float(v[:-1]) for v in desc}:return False
    if types & {'ETF','ETN','ETS'} and 'CS' not in types:return False
    if not ((types & kinds_) or ('ADRC' in kinds_ and 'ADR' in t['last_name'].upper())):return False
    if 'CS' in types:
        a=set(re.findall(r'\b(?:class|series) ([a-z])\b',t['last_name'].lower()))
        b=set(re.findall(r'\b(?:class|series) ([a-z])\b',r['description'].lower()))
        if a and b and not a&b:return False
    return True

def link(notices):
    # Matched by CIK and class. These issuers' last quotes significantly
    # predate the final Form 25. Do not extend the window for other filings.
    late={('JMG','0001143313-26-000035.txt'),('ONCT','0001193125-25-055153.txt'),
          ('LIBY','0001354457-24-000640.txt'),('TCGL','0001143313-26-000055.txt')}
    by=defaultdict(list)
    for r in notices:
        for a in r['audits'].split('|'):by[a].append(r)
    proposed=defaultdict(list)
    skipped=[]
    for p,m,t,e in targets():
        last=p['last_bar']
        near=m['start_date'] if m else last
        old=e.get(t['local'],{})
        ciks={v.zfill(10) for v in (t['cik']+'|'+old.get('cik','')).split('|') if v.isdigit()}
        for r in by[p['audit']]:
            info=dict(audit=p['audit'],ticker=p['ticker'],start=p['start_date'],last=last,
                      otc=m['start_date'] if m else '',type=t['type'],name=t['last_name'],**r)
            reason=''
            # The separately filed December form removed the OTC line.
            if p['audit']=='KSPN' and r['filed']=='2023-12-28':
                skipped.append(dict(info,reason='later removal after OTC trading'))
                continue
            if p['audit']=='FLMN' and r['issuer']=='STR Sub Inc.':
                skipped.append(dict(info,reason='earlier subsidiary, issuer filing also present'))
                continue
            if r['cik'] not in ciks:reason='different issuer'
            elif not compatible(t,r):reason='other class or unspecified'
            elif r['suspended'] and not (last<=r['suspended']<=r['filed'] and (
                  r['suspended']<=m['first_bar'] if m else dd(r['suspended'],last)<=400)):reason='suspension outside window'
            # HES has only premarket 15m trades that morning, ending at 08:00 ET.
            elif r['suspended']==last and r['timing']=='before open' and not (
                t['ticker']=='HES' and last=='2025-07-18'):reason='check for trades after suspension'
            elif (p['ticker'],r['source'].split('/')[-1]) not in late and (
                  dd(r['filed'],last)<-35 or dd(r['filed'],near)>(500 if r['suspended'] else 270 if m else 92)):reason='filing outside window'
            if reason:
                skipped.append(dict(info,reason=reason))
            else:
                proposed[p['audit'],p['start_date']].append(info)
    linked={}
    for key,rows in proposed.items():
        if len(rows)>1:
            # One original and its amendment relate to the same event. Keep the original.
            base=[r for r in rows if not r['form'].endswith('/A')]
            unique={(r['filed'],r['suspended'],r['description'],r['form'],r['cik']) for r in base}
            dated=[r for r in base if r['suspended'] and r['form']=='25-NSE']
            exchange=[r for r in base if r['form']=='25-NSE']
            if len(dated)==1:
                rows=dated
            elif len(exchange)==1 and (exchange[0]['scheduled_removal'] or
                  all(r['filed']==exchange[0]['filed'] for r in rows)):
                rows=exchange
            elif exchange and len(exchange)==len(base) and len({(r['suspended'],r['scheduled_removal'],r['description'],
                  r['cik']) for r in exchange})==1 and (
                  dd(max(r['filed'] for r in exchange),min(r['filed'] for r in exchange))<=3):
                rows=sorted(exchange,key=lambda r:r['filed'])
            elif len(unique)==1 and all(r['filed']>=base[0]['filed'] for r in rows):
                rows=base
            else:
                skipped.extend(dict(r,reason='more than one candidate') for r in rows)
                continue
        linked[key]=rows[0]
    # A late filing for a repeated OTC move cannot be assigned twice.
    by_form=defaultdict(list)
    for k,r in linked.items():by_form[r['source'],r['audit']].append(k)
    for keys in by_form.values():
        if len(keys)<2:continue
        closest=min(keys,key=lambda k:abs(dd(linked[k]['filed'],linked[k]['last'])))
        for k in keys:
            if k!=closest:
                skipped.append(dict(linked.pop(k),reason='filed closer to later exchange departure'))
    save(dest/'skipped.csv',skipped)
    save(dest/'linked.csv',list(linked.values()))
    print('linked',len(linked),Counter((bool(r['otc']),bool(r['suspended'])) for r in linked.values()))
    print('excluded',Counter(r['reason'] for r in skipped))
    return linked

if __name__=='__main__':
    import sys
    link(parse(partial='--partial' in sys.argv))
