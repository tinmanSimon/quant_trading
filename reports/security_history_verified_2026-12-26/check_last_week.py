"""Recheck December 21 unadjusted bars in a separate evidence folder. No catalog writes."""
from inventory import *
import sys
import bar_evidence as b
import market_check as market
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
import threading
def pull(complete):
    target=work/'native-rechecks'
    target.mkdir(exist_ok=True)
    b.dest=target
    market.dest=target
    saved={r['ticker'] for r in read_csv(root/'daily-vs-grouped.csv') if r['d']=='2026-12-21' and float(r['volume_diff'])>0}
    assert len(saved)==329
    check=set('MU CRWV MIND TCBK IBGB WDGF SUSL IMTX'.split())
    assert check<=saved
    queries=[(s,tf,'2026-12-20' if tf=='15m' else '2026-12-21','2026-12-22') for s in sorted(saved if complete else check) for tf in ('1d','15m')]
    with ExitStack() as stack:
        b.c=market.c=b.MassiveREST(timeout=40,max_retries=3,request_interval_seconds=.1)
        b.auth=market.auth=b.c._auth_headers()
        b.local=market.local=threading.local()
        b.stack=market.stack=stack
        print('Daily group',market.get('2026-12-21'),flush=True)
        with ThreadPoolExecutor(max_workers=4) as pool:
            cnt=Counter()
            for i,res in enumerate(pool.map(b.request,queries),1):
                cnt[res]+=1
                if i%100==0 or i==len(queries):print(i,cnt,flush=True)
if __name__=='__main__':
    if '--read-massive' in sys.argv:
        try:pull('--all' in sys.argv)
        except Exception as exc:
            print(type(exc).__name__,'Unable to verify provider response.')
            raise SystemExit(1)
