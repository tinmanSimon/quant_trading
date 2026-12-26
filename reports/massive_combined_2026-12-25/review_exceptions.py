"""Reconcile nine dated exceptions against issuer and exchange notices offline."""

from collections import Counter
import csv
from datetime import UTC, date, datetime, time
from hashlib import sha256
import json
from pathlib import Path

import pyarrow.parquet as pq
import exchange_calendars as xcals

from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.corporate_actions.providers.massive import NY, _dividends, _split
from data_pipeline.exceptions import ProviderError
from data_pipeline.processing.processors.price_adjustment.factors import build_schedule


ROOT = Path(".local/massive-combined-2026-12-25")
LAST = date(2026, 12, 24)
# Date, reverse split denominator, source, prior ticker, cash per old share.
NOTICES = {
    "AINC": ("2024-07-29", 10000, "https://www.sec.gov/Archives/edgar/data/1604738/000160473824000064/aincrssfinalrelease.htm", None, None),
    "TTSH": ("2025-12-16", 3000, "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2025-684", None, None),
    "SFE": ("2024-01-16", 100, "https://infomemo.theocc.com/infomemos?number=53945", None, None),
    "PMD": ("2024-12-04", 5000, "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2024-592", None, None),
    "CARM": ("2023-03-08", 20, "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-137", "SESN", .36147078),
    "KA": ("2022-12-19", 7, "https://infomemo.theocc.com/infomemos?number=51619", "YMTX", 1.43),
    "TRML": ("2023-10-20", 10, "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-607", "TALS", 1.5118),
    "LGTY": ("2024-11-15", None, "https://www.sec.gov/Archives/edgar/data/713425/000162828024050155/amswa-20241031.htm", None, .11),
    "SILA": ("2024-07-01", None, "https://investors.silarealtytrust.com/stock-info/dividend-history/default.aspx", None, .1333),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def first_days():
    starts = {}
    with (ROOT / "before.csv").open() as f:
        for row in csv.DictReader(f):
            sym, tf = row["symbol"], row["timeframe"]
            if (sym not in NOTICES or tf not in {"15m", "1d"} or row["active"] != "True"
                    or row["layer"] != "raw" or row["provider"] != "massive"):
                continue
            path = Path("data") / row["relative_path"]
            require(sha256(path.read_bytes()).hexdigest() == row["sha256"], f"Checksum mismatch: {path}")
            stamp = pq.ParquetFile(path).read(columns=["timestamp"])["timestamp"][0].as_py()
            day = stamp.astimezone(UTC if tf == "1d" else NY).date()
            current = starts.setdefault(sym, {})
            current[tf] = min(day, current.get(tf, date.max))
    return starts


def records(rows, sym, field, start, end):
    seen = set()
    for row in rows:
        day = date.fromisoformat(row[field])
        require(row["ticker"] == sym and start <= day <= end, "Invalid ticker or event date")
        require(row["id"] and row["id"] not in seen, "Invalid or duplicate ID")
        seen.add(row["id"])
        yield day, row


def single_payment(sym, day, cash, dividends, amount, source):
    paid, prior, expected = {"LGTY": ("2024-11-29", "2024-11-14", 11.41),
                             "SILA": ("2024-07-15", "2024-06-28", 21.17)}[sym]
    require(len(cash) == 2 and min(d for d, _ in dividends) == day
            and all(r["cash_amount"] == amount and r["currency"] == "USD"
                    and r["record_date"] == str(day) and r["pay_date"] == paid for r in cash),
            "Records differ from confirmed issuer payment")
    session = xcals.get_calendar("XNYS").previous_session(str(day)).date()
    require(str(session) == prior, "Incorrect reference day")
    with (ROOT / "before.csv").open() as f:
        raw, = [r for r in csv.DictReader(f) if r["provider"] == "massive" and r["layer"] == "raw"
                and r["symbol"] == sym and r["active"] == "True" and r["timeframe"] == "1d"]
    path = Path("data") / raw["relative_path"]
    require(sha256(path.read_bytes()).hexdigest() == raw["sha256"], "Incorrect reference file")
    close, = [r["close"] for r in pq.ParquetFile(path).read().to_pylist()
              if r["symbol"] == sym and r["timestamp"] == datetime.combine(session, time.min, UTC)]
    require(close == expected, "Unexpected prior close")
    factor = (close - amount) / close
    chain = sorted(r["historical_adjustment_factor"] for r in cash)
    chain.append(min((d, r["historical_adjustment_factor"]) for d, r in dividends if d > day)[1])
    require(all(abs(a - factor*b) <= 1e-6 for a, b in zip(chain, chain[1:])), "Duplicate factor mismatch")
    details = dict(method="single_issuer_confirmed_payment", records=cash, reference_day=prior,
                   close_source="massive:1d", dataset_id=raw["dataset_id"], sha256=raw["sha256"],
                   issuer_source=source, factor_chain=chain)
    return CorporateAction(f"review:{sym}:{day}", sym, "cash_dividend", datetime.combine(day, time.min, NY),
                           f"massive:{sym}", cash_amount=amount, reference_close=close, price_factor=factor,
                           source_ref=source, details=json.dumps(details, sort_keys=True))


def review(sym, data, starts):
    date_text, ratio, source, old, amount = NOTICES[sym]
    day = date.fromisoformat(date_text)
    first = date.fromisoformat(data["start"])
    fetched = datetime.fromisoformat(data["fetched_at"])
    require(fetched.utcoffset() is not None and fetched.astimezone(NY).date() >= LAST, "Invalid retrieval date")
    require(date.fromisoformat(data["end"]) == LAST and set(starts) == {"1d", "15m"}
            and first == min(starts.values()), "Coverage mismatch")
    identity = f"massive:{sym}"
    splits = list(records(data["splits"], sym, "execution_date", first, LAST))
    dividends = list(records(data["dividends"], sym, "ex_dividend_date", first, fetched.astimezone(NY).date()))
    special = [r for d, r in splits if d == day]
    cash = [r for d, r in dividends if d == day]
    if ratio is None:
        require(not splits, "Unexpected split")
        events = [single_payment(sym, day, cash, dividends, amount, source)]
        events.extend(_dividends(sym, identity, [(d, r) for d, r in dividends if d > day], LAST, set(), None))
        build_schedule(events, "bar_start")
        note = f"Issuer confirms a single payment of USD {amount} on record date {day}. {source}"
        return (ActionCoverage(sym, first, LAST, source_basis="unadjusted", security_id=identity,
                               details=note, other_events_status="unknown"), events, fetched)
    legs = Counter((r["adjustment_type"], r["split_from"], r["split_to"]) for r in special)
    wanted = Counter([("reverse_split", ratio, 1)])
    if old:
        require(set(starts.values()) == {day}, "First-day event does not coincide with both starts")
        prior = {"CARM": "2023-03-07", "KA": "2022-12-15", "TRML": "2023-10-16"}
        require(len(cash) == 1 and cash[0]["currency"] == "USD"
                and cash[0]["record_date"] == prior[sym] and cash[0]["pay_date"] == date_text
                and cash[0]["distribution_type"] == "special" and cash[0]["historical_adjustment_factor"] == 1
                and cash[0]["cash_amount"] == amount, "Predecessor distribution mismatch")
        note = (f"{old} predecessor distribution and 1-for-{ratio} reverse split at the first trading day. "
                "Both source series begin ex-distribution. No earlier prices can be adjusted.")
        wanted = Counter()
        if sym == "CARM":
            wanted.update([("stock_dividend", 1, 2)])
            note += (" Massive labels a 2:1 stock dividend. Nasdaq reports one contingent value right per SESN "
                     "share, not a second common share. No share multiplier was applied.")
        event_type = "predecessor_distribution"
    else:
        wanted.update([("forward_split", 1, ratio)])
        require(not cash, "Unexpected cash distribution on paired split date")
        note = "Reciprocal reverse and forward splits. Continuing shares retain their units. Small holders may be cashed out."
        event_type = "reverse_forward_cash_out"
    require(legs == wanted, f"Unexpected terms {legs}")
    details = dict(review=note, cash=cash, splits=special, source=source)
    events = [CorporateAction(f"review:{sym}:{day}", sym, event_type, datetime.combine(day, time.min, NY),
                              identity, source_ref=source, details=json.dumps(details, sort_keys=True))]
    remaining = [(d, r) for d, r in splits if d != day]
    split_days = {d for d, _ in remaining}
    require(len(split_days) == len(remaining), "Another multiple split date")
    events.extend(_split(sym, identity, d, r) for d, r in remaining)
    events.extend(_dividends(sym, identity, [(d, r) for d, r in dividends if d != day], LAST, split_days, None))
    build_schedule(events, "bar_start")
    record = ActionCoverage(sym, first, LAST, source_basis="unadjusted", security_id=identity,
                            details=f"Massive splits and cash dividends reviewed. {note} {source}",
                            other_events_status="unknown")
    return record, events, fetched


def main():
    payload = (ROOT / "exceptions.json").read_bytes()
    data = json.loads(payload)
    starts = first_days()
    coverage, events, times, failures = [], [], [], {}
    for symbol in NOTICES:
        try:
            record, terms, retrieved = review(symbol, data[symbol], starts[symbol])
        except (ValueError, KeyError, TypeError, ProviderError) as error:
            failures[symbol] = str(error)
            continue
        coverage.append(record)
        events.extend(terms)
        times.append(retrieved)
    path = None
    if coverage:
        snapshot = ActionSnapshot("massive", LAST, max(times), tuple(coverage), tuple(events))
        path = SnapshotStore(ROOT / "evidence").save(snapshot)
        require(SnapshotStore.load(path).checksum == snapshot.checksum, "Saved checksum mismatch")
    summary = dict(snapshot=str(path) if path else None, included=[c.symbol for c in coverage], failures=failures,
                   sources={key: spec[2] for key, spec in NOTICES.items()}, input_sha256=sha256(payload).hexdigest())
    (ROOT / "exceptions-reviewed.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(summary)


if __name__ == "__main__":
    main()
