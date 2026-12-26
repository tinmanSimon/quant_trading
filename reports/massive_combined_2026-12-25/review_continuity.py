"""Reconcile the exceptional price jumps and paired distributions found in the initial build."""

import csv
from dataclasses import replace
from datetime import datetime
import hashlib
import json
from pathlib import Path

import exchange_calendars as xcals
import pyarrow.parquet as pq

from data_pipeline.corporate_actions import CorporateAction
from data_pipeline.corporate_actions.providers.massive import NY

ROOT = Path(".local/massive-combined-2026-12-25")
PROVISIONAL = "1a4d37c91528710311e7d85257f0fe9568d0e784543238c8f93dbfa4438824ed"
SEC = "https://www.sec.gov/Archives/edgar/data/"
EFSH = SEC + "1599407/000121390023028686/f10k2022_1847hold.htm"
NOTICES = {
    # Date, original share ratio, report-only event, issuer evidence.
    ("EFSH", "2023-01-03"): (1.1, "warrant_distribution", "One warrant for ten common shares.",
        SEC + "1599407/000121390023001652/ea171422-8k_1847hold.htm"),
    ("EFSH", "2025-01-10"): (2, "preferred_share_distribution", "Voting Series E preferred shares.",
        SEC + "1599407/000121390024114023/ea0226378-8k_1847hold.htm"),
    ("VISL", "2022-11-18"): (2, "preferred_share_distribution", "Voting Series A preferred shares.",
        SEC + "1565228/000149315222031056/form8-k.htm"),
    ("SAVA", "2023-12-21"): (1.4, "warrant_distribution", "Four warrants per ten shares.",
        "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-737"),
    ("TGI", "2022-12-09"): (1.3, "warrant_distribution", "Thirty warrants per hundred shares.",
        "https://infomemo.theocc.com/infomemos?number=51516"),
    ("FIXX_2024", "2024-03-25"): (1/18, "successor_split",
        "Last day under FIXX. Trading in post-split shares started March 26 under QTTB. "
        "Keep the entire FIXX series in its last traded units. https://infomemo.theocc.com/infomemos?number=54354",
        SEC + "1661998/000119312524077930/d811189d8k.htm"),
    ("SWSS", "2023-03-07"): (2, "rights_distribution", "Contingent rights subject to a business combination.",
        SEC + "1838000/000121390023043982/f10q0323_springwater.htm"),
    ("BXRX", "2022-09-28"): (1.001, "preferred_share_distribution", "Fractional Series B voting preferred.",
        SEC + "1780097/000119312522247765/d372172d8k.htm"),
    ("WINT", "2022-11-25"): (1.001, "preferred_share_distribution", "Fractional Series A voting preferred.",
        SEC + "946486/000143774922027769/wint20221118_8k.htm"),
    ("WHLM", "2025-09-22"): (0.001, "reverse_forward_cash_out", "Reciprocal 1000-share legs for continuing holders.",
        "https://www.otcmarkets.com/news-otcapi/news/document/content/id?id=84987"),
    ("CYAN", "2026-02-09"): (0.0025, "reverse_forward_cash_out", "Reciprocal 400-share legs for continuing holders.",
        "https://www.otcmarkets.com/file/company/financial-report/551443/content#page=3"),
    ("VBIX", "2024-07-15"): (0.25, "legal_split_filing",
        "Filing date. The same 1-for-4 action is applied once at its March 14, 2025 market effective date.",
        SEC + "797542/000149315225010229/form8-k.htm"),
}
OCCI = SEC + "1716951/000171695122000077/occiq422n-csr103122.htm"
ELECTIONS = {
    ("OCCI", "2022-03-14"): (1.044752, 0.55, 13.15, OCCI),
    ("OCCI", "2022-06-10"): (1.060175, 0.55, 12.17, OCCI),
    # Use one cash-equivalent distribution per election. Alternative share payments are report-only.
    ("CUBA", "2023-05-19"): (1.0445, 0.173625, 3.899, "https://finance.yahoo.com/news/herzfeld-caribbean-basin-fund-inc-152000961.html"),
    ("CUBA", "2023-12-28"): (1.0514, 0.135375, 2.90, "https://www.nasdaq.com/press-release/the-herzfeld-caribbean-basin-fund-inc.-pays-quarterly-distribution-2024-01-31"),
    ("CUBA", "2024-03-26"): (1.0562, 0.135375, 2.72, "https://www.globenewswire.com/news-release/2024/05/10/2879817/0/en/the-herzfeld-caribbean-basin-fund-inc-pays-quarterly-distribution.html"),
    ("CUBA", "2024-06-03"): (1.058, 0.135375, 2.515, "https://www.globenewswire.com/news-release/2024/07/15/2913415/0/en/The-Herzfeld-Caribbean-Basin-Fund-Inc-Pays-Quarterly-Distribution.html"),
}


def reference(symbol, day, expected, multiplier=1):
    prior = xcals.get_calendar("XNYS").previous_session(day).date()
    with (ROOT / "before.csv").open(newline="") as file:
        record, = (r for r in csv.DictReader(file) if r["provider"] == "massive" and r["symbol"] == symbol
                   and r["layer"] == "raw" and r["active"] == "True" and r["timeframe"] == "1d")
    path = Path("data") / record["relative_path"]
    assert hashlib.sha256(path.read_bytes()).hexdigest() == record["sha256"]
    close, = (r["close"] for r in pq.ParquetFile(path).read(columns=["timestamp", "close"]).to_pylist()
              if r["timestamp"].date() == prior)
    assert close == expected
    return close * multiplier, dict(raw_close=close, prior=str(prior), basis_multiplier=multiplier,
                                     dataset_id=record["dataset_id"], sha256=record["sha256"])


def reconcile(snapshot, output):
    assert snapshot.checksum == PROVISIONAL
    notices = dict(NOTICES)
    for key, (ratio, _, _, url) in ELECTIONS.items():
        notices[key] = (ratio, "stock_election", "Alternative payment in shares. Use cash equivalent once.", url)
    assert any(e.effective_at.date().isoformat() == "2025-03-14" and e.share_ratio == 0.25
               for e in snapshot.events_for("VBIX"))
    assert any(e.effective_at.date().isoformat() == "2022-08-03" and e.share_ratio == 0.25
               for e in snapshot.events_for("EFSH"))
    revised, changes, checked = [], [], set()
    for e in snapshot.events:
        sym = e.symbol
        day = e.effective_at.astimezone(NY).date().isoformat()
        key = sym, day
        before = dict(original=e.details, original_type=e.event_type, old_ratio=e.share_ratio,
                      old_factor=e.price_factor, old_amount=e.cash_amount, original_source=e.source_ref)
        if key in notices and e.share_ratio is not None:
            ratio, label, note, url = notices.pop(key)
            assert abs(e.share_ratio - ratio) < 1e-12
            corrected = replace(e, event_type=label, share_ratio=None, price_factor=None,
                                details=json.dumps(dict(**before, review=note), sort_keys=True), source_ref=url)
        elif key in ELECTIONS and e.event_type == "cash_dividend":
            _, amount, prior, url = ELECTIONS[key]
            close, evidence = reference(sym, day, prior)
            note = "Full cash equivalent of one elective distribution."
            corrected = replace(e, cash_amount=amount, reference_close=close, price_factor=1-amount/close,
                                details=json.dumps(dict(**before, **evidence, review=note), sort_keys=True), source_ref=url)
            checked.add(key)
        elif key == ("EFSH", "2022-08-03") and e.event_type == "special_cash_dividend":
            assert e.cash_amount == 0.13125
            close, evidence = reference(sym, day, 1.45, multiplier=4)
            note = "Dividend declared in post-split units. Prior close on the same basis is $5.80."
            url = "https://www.nasdaq.com/press-release/1847-holdings-llc-declares-dividend-2022-08-01"
            corrected = replace(e, reference_close=close, price_factor=1-e.cash_amount/close,
                                details=json.dumps(dict(**before, **evidence, review=note), sort_keys=True), source_ref=url)
            checked.add(key)
        else:
            revised.append(e)
            continue
        revised.append(corrected)
        changes.append(dict(symbol=sym, day=day, original_type=e.event_type, revised_type=corrected.event_type,
                            original_factor=e.price_factor, revised_factor=corrected.price_factor, evidence=url, review=note))
    assert not notices and checked == set(ELECTIONS) | {("EFSH", "2022-08-03")}
    close, evidence = reference("EFSH", "2022-03-30", 1.99)
    assert not any(e.effective_at.date().isoformat() == "2022-03-30" for e in snapshot.events_for("EFSH"))
    note = "Issuer confirmed $0.05 paid April 15, 2022. Ex-date https://www.streetinsider.com/dividend_history.php?q=EFSH"
    revised.append(CorporateAction("review:EFSH:2022-03-30", "EFSH", "cash_dividend",
        datetime(2022, 3, 30, tzinfo=NY), snapshot.coverage_for("EFSH").security_id,
        cash_amount=0.05, reference_close=close, price_factor=1-0.05/close, source_ref=EFSH,
        details=json.dumps(dict(**evidence, review=note), sort_keys=True)))
    changes.append(dict(symbol="EFSH", day="2022-03-30", original_type="", revised_type="cash_dividend",
                        original_factor=None, revised_factor=1-0.05/close, evidence=EFSH, review=note))
    with (output / "continuity-review.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=changes[0])
        writer.writeheader()
        writer.writerows(sorted(changes, key=lambda x: (x["symbol"],x["day"])))
    return replace(snapshot, events=tuple(revised))
