"""Reconcile saved feeds, listing windows and exceptions for the December rebuild."""

from bisect import bisect_left
from collections import Counter, defaultdict
import csv
from datetime import date
import json
from pathlib import Path
import re

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
W = PROJECT / ".local/massive-combined-2026-12-25"
BUILD = HERE / "rebuild"
FEEDS = ("15m", "1h", "4h", "1d")


def table(path):
    with path.open(newline="", encoding="utf-8-sig") as src:
        return list(csv.DictReader(src))


def dump(path, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def review_rows(listings):
    """One row per original ticker, even if several securities used the name."""
    initial = [r for r in table(HERE / "identity_local/symbols.csv") if r["post_latest"] == "True"]
    assert len({r["ticker"] for r in initial}) == len(initial) == 493
    result = []
    for r in initial:
        s = r["ticker"]
        spans = listings[s]
        classification = "separated" if len(spans) > 1 else spans[0]["classification"]
        result.append(dict(
            ticker=s, original_delisting=r["delisting_date"], original_name=r["name"],
            first_later_bar=r["daily_after"], classification=classification,
            local_histories=" | ".join(x["local_symbol"] for x in spans if x["include"] == "1"),
            otc_observations=" | ".join(f"{x['local_symbol']} {x['otc_start']}" for x in spans if x["otc_start"]),
            held_out=" | ".join(x["local_symbol"] for x in spans if x["include"] == "0"),
        ))
    dump(HERE / "investigation-493.csv", result)
    return Counter(r["classification"] for r in result)


def main():
    rows = table(HERE / "listing-status.csv")
    listings = defaultdict(list)
    vendor = {}
    for r in rows:
        listings[r["ticker"]].append(r)
        assert r["local_symbol"] not in vendor
        vendor[r["local_symbol"]] = r["ticker"]
    split_counts = Counter(len(rows) for rows in listings.values() if len(rows) > 1)
    review = review_rows(listings)
    metadata = json.loads((BUILD / "summary.json").read_text())
    prefix = PROJECT / "data/metadata/listing_status" / metadata["snapshot"]
    for end, path in [(".csv", "listing-status.csv"), (".aliases.csv", "aliases/aliases-published.csv")]:
        assert prefix.with_suffix(end).read_bytes() == (HERE / path).read_bytes()
    action_issues = json.loads((HERE / "combination.json").read_text())["failures"]
    old = defaultdict(set)
    original_build = defaultdict(set)
    original_ids = {"15m": "23fefbe305e1", "1d": "23fefbe305e1", "1h": "70ec7d567e01", "4h": "133e38506e36"}
    baseline = table(W / "before.csv")
    daily_paths = {r["dataset_id"]: PROJECT / "data" / r["relative_path"] for r in baseline
                   if r["provider"] == "massive" and r["layer"] == "raw" and r["timeframe"] == "1d"}
    for r in baseline:
        if r["provider"] == "massive" and r["layer"] == "processed" and r["active"] == "True":
            old[r["timeframe"]].add(r["symbol"])
        if r["provider"] == "massive" and r["pipeline_id"].startswith(original_ids.get(r["timeframe"], "none")):
            original_build[r["timeframe"]].add(r["symbol"])
    saved, failed, coverage = {}, {}, {}
    warnings = defaultdict(set)
    batch_warnings = {}
    resampling = []
    gaps = {}
    for tf in FEEDS:
        stats = metadata["feeds"][tf]
        assert stats["invalid"] == 0
        items = table(BUILD / f"{tf}-verified.csv")
        saved[tf] = {r["symbol"]: r for r in items}
        failed[tf] = json.loads((BUILD / f"{tf}-failures.json").read_text())
        source = tf if tf == "1d" else "15m"
        targets = set((HERE / f"aliases/{source}-published.txt").read_text().strip().split(", "))
        assert len(targets) == stats["requested"]
        assert set(saved[tf]).isdisjoint(failed[tf]) and set(saved[tf]).union(failed[tf]) == targets
        assert len(saved[tf]) == len(items) == stats["verified"] and len(failed[tf]) == stats["failed"]
        assert sum(int(r["rows"]) for r in items) == stats["rows"]
        original = {vendor.get(s, s) for s in saved[tf]}
        coverage[tf] = dict(prior_active_tickers=len(old[tf]), prior_tickers_missing=sorted(old[tf] - original),
                            original_build_tickers=len(original_build[tf]),
                            original_build_missing=sorted(original_build[tf] - original),
                            original_tickers_saved=len(original), new_original_tickers=len(original - old[tf]))
        assert not coverage[tf]["prior_tickers_missing"] and not coverage[tf]["original_build_missing"]
        results = json.loads(Path(stats["report_path"]).read_text())["results"]
        kinds = Counter()
        for result in results:
            partial = empty = missing = outside = 0
            for warning in result.get("warnings", []):
                if warning.startswith("Aggregated available"):
                    msg = re.match(r"Aggregated available 15m bars in (\d+) incomplete (?:1|4)h intervals; "
                                   r"omitted (\d+) empty intervals \((\d+) missing 15m bars\)", warning)
                    assert msg, warning
                    partial, empty, missing = map(int, msg.groups())
                    kinds["incomplete_schedule"] += 1
                elif warning.startswith("Excluded ") and "outside the configured trading sessions" in warning:
                    outside = int(warning.split()[1])
                    kinds["outside_sessions"] += 1
                elif "split continuity" in warning.lower():
                    warnings[(result["symbol"], warning)].add(tf)
                    kinds["split"] += 1
                else:
                    kinds["other"] += 1
            if tf in ("1h", "4h") and result["symbol"] in saved[tf]:
                count = int(saved[tf][result["symbol"]]["rows"])
                assert partial <= count
                resampling.append(dict(symbol=result["symbol"], timeframe=tf, saved=count,
                                       full=count-partial, partial=partial, empty_across_schedule=empty,
                                       missing_15m_across_schedule=missing, outside_session_15m=outside))
        if tf in ("1h", "4h"):
            subset = [r for r in resampling if r["timeframe"] == tf]
            assert len(subset) == len(saved[tf])
            gaps[tf] = dict(tickers_with_partial_bars=sum(bool(r["partial"]) for r in subset),
                            partial_bars=sum(r["partial"] for r in subset),
                            full_bars=sum(r["full"] for r in subset))
        batch_warnings[tf] = kinds
    dump(HERE / "resampling.csv", resampling)
    common = set.intersection(*(set(group) for group in saved.values()))
    for name, syms in [("verified-all-four", common), ("verified-1d", saved["1d"])]:
        (HERE / f"{name}.txt").write_text(", ".join(sorted(syms)) + "\n")
    exceptions = []
    for s in sorted(set.union(*(set(group) for group in failed.values()))):
        name = vendor.get(s, s)
        affected = [tf for tf in FEEDS if s in failed[tf]]
        details = action_issues.get(name) or " | ".join(sorted({failed[tf][s] for tf in affected}))
        exceptions.append(dict(local_symbol=s, vendor_ticker=name, feeds=" ".join(affected),
                               reason=details.removeprefix("error coverage. ")))
    for r in rows:
        if r["include"] == "0":
            exceptions.append(dict(local_symbol=r["local_symbol"], vendor_ticker=r["ticker"],
                                   feeds="held out before processing", reason=r["notes"]))
    dump(HERE / "exceptions.csv", exceptions)
    if warnings:
        dump(HERE / "split-warnings.csv", [
            dict(local_symbol=s, feeds=" ".join(sorted(tfs)), warning=w) for (s, w), tfs in sorted(warnings.items())])
    otc = []
    for r in rows:
        if not r["otc_start"]:
            continue
        s = r["local_symbol"]
        record = {key: r[key] for key in ["ticker", "local_symbol", "delisted_on", "otc_start",
                                          "first_bar", "last_bar", "classification", "notes"]}
        for tf in FEEDS:
            item = saved[tf].get(s)
            record[tf] = item["rows"] if item else ("excluded" if s in failed[tf] else "no input")
        record.update(first_session_from_delisting="", daily_rows_from_delisting="", daily_rows_from_otc_date="")
        if s in saved["1d"]:
            # The independent bar audit establishes exact daily timestamp equality.
            item = saved["1d"][s]
            path = daily_paths.get(item["parent_ids"])
            if path is None:
                # The separated parent has a distinct raw revision and a local symbol.
                year = item["first_utc"][:4]
                path = (PROJECT / "data/raw/dataset=ohlcv/provider=massive" / f"symbol={s}"
                        / "timeframe=1d" / f"year={year}" / (item["parent_ids"] + ".parquet"))
            times = pq.ParquetFile(path).read(columns=["timestamp"])["timestamp"].to_pylist()
            days = [stamp.date() for stamp in times]
            assert len(days) == int(item["rows"]) and days[-1].isoformat() == item["last_utc"][:10]
            record["daily_rows_from_otc_date"] = len(days) - bisect_left(days, date.fromisoformat(r["otc_start"]))
            if r["delisted_on"]:
                idx = bisect_left(days, date.fromisoformat(r["delisted_on"]))
                record["first_session_from_delisting"] = days[idx] if idx < len(days) else ""
                record["daily_rows_from_delisting"] = len(days) - idx
        otc.append(record)
    dump(HERE / "otc.csv", otc)
    checks = dict(snapshot=metadata["snapshot"], initial_review=review, separated=split_counts,
                  delisting_dates=sum(bool(r["delisted_on"]) for r in rows),
                  otc_observed=len(otc), otc_daily_saved=sum(r["local_symbol"] in saved["1d"] for r in otc),
                  otc_all_four=sum(r["local_symbol"] in common for r in otc),
                  all_four=len(common), prior_coverage=coverage, warning_messages=batch_warnings,
                  resampling=gaps,
                  split_warning_tickers=sorted({s for s, w in warnings}))
    (HERE / "coverage.json").write_text(json.dumps(checks, indent=2) + "\n")
    print(json.dumps(checks, indent=2))


if __name__ == "__main__":
    main()
