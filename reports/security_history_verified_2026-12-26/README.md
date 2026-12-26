# Massive security histories · December 26, 2026

The combined dataset runs from December 31, 2021 through December 24, 2026. **Snapshot `9be574eb8603`** uses permanent security master `d671700f172e`. Earlier snapshots and vendor revisions stay available. The [review](REVIEW.md) explains the source evidence, decisions and limits.

## Start with the dashboard

* **Backtest** → **Processed** → **massive** → **Adjusted-price research**. Choose the pipeline for your timeframe with snapshot `9be574eb8603`. For multiple timeframes, enable **Choose pipelines by timeframe** and use that same snapshot throughout.
* **Process data** → **massive** → **Use permanent security IDs** → **Processing pipeline** → **Saved corporate-action snapshot** → `9be574eb8603`. Pick **Pipeline for this snapshot** and **Load snapshot pipeline** to inspect or reuse it. Choose 15m input for 15m, 1h or 4h output. Choose 1d input for daily output. The schedules are saved with the pipelines.
* Paste comma-separated tickers, dated aliases or IDs. Case matters. In Process data, a reused name selects all its distinct histories. In Backtest, choose the dated alias or exact ID if a name is ambiguous in your window. A strategy comparing instrument names directly must use the ID.
* To see `d708fcbe2e34`, turn off **Use permanent security IDs** and use the earlier separate histories. Keep each run on a single snapshot. Older saved runs retain their recorded data revisions.

See the Process data page with [permanent IDs and the 4h pipeline](process-data-9be574eb8603.png) or with [the previous snapshot](process-data-d708fcbe2e34.png). Both screenshots use the live catalog and isolated dashboard preferences.

| Timeframe | Pipeline prefix | Holdings | Processed bars | Source |
|---|---|---:|---:|---|
| 15m | `ab3255419d51` | 8,084 | 154,541,741 | Native, including extended hours, with the reviewed suspension filter |
| 1h | `551c7af7f4bf` | 8,084 | 39,193,515 | Regular XNYS hours from adjusted 15m |
| 4h | `71eb686bae5a` | 8,084 | 12,275,979 | Regular XNYS hours from adjusted 15m |
| 1d | `2e801677a152` | 8,087 | 6,464,312 | Native daily, including verified vendor revisions |

The three daily-only histories are AEBIV, WSML@1 and WSTN@1. They have one, three and five daily observations respectively. No intraday series was manufactured.

## Find a security

[All 2,940 downloaded ticker names](downloaded-tickers.txt) are in the [name-to-ID review](tickers-2940-final.csv). Each row contains original dates, paths, permanent IDs, ticker reuse, corporate action counts and venue evidence. The 2,940 names have 3,086 links to **2,844 distinct holdings**. There are 143 reused ticker names and 1,358 names on renamed histories, with 94 in both groups. The combined universe also contains securities from the existing collection.

The old 15m selection recognized 2,686 names. Of the [254 it skipped](previously-skipped-254.csv), 171 needed a dated local name or had separated histories. Another 83 previously had daily data only. The new data covers 82 of those 83 intraday. The [live bar count](name-coverage.json) verifies at least one observation under each of the 2,940 names on 1d and under 2,939 names on each other timeframe. AEBIV has one daily observation on July 1, 2025.

| File | Use |
|---|---|
| [Paste daily names](downloaded-tickers.txt) and [paste intraday names](downloaded-tickers-15m.txt) | Complete name lists for Process data. Reused names expand into separate securities. |
| [Daily IDs](downloaded-ids-1d.txt) and [intraday IDs](downloaded-ids-15m.txt) | Paste the exact 2,844 daily or 2,843 intraday IDs associated with the download. AEBIV is daily only. |
| [Bars by name](bars-by-name.csv) and [breakdown by name and ID](bars-by-name-and-id.csv) | Compare the rows traded under each name with its full history. Sum full histories by distinct ID to avoid double counting. |
| [Holdings](holdings.csv) | One row per ID in the combined set, with price coverage, actions, review notes and missing intervals |
| [Ticker and venue periods](published/security-master.csv) | Find the active symbol of an ID on a date. Intervals include both endpoints. |
| [Listing events](listing-events.csv) | Distinguish suspensions, removal dates and first OTC trades. [FINRA](otc-transitions.csv) supports all 840 moves to OTC. |
| [Ticker changes](rename-boundaries.csv) | Check the last observation under the old name, first observation under the new name and intervening changes in share units |
| [Dated review notes](review-dates.csv) | Find specific estimated, retrospective, disclosed or corrected events by ID |

For example, `AACI_2025` and `XRPN` both resolve to `SID_A15592AF673F4B2090C177D3ACBDABE1`. The name changed on October 30, 2025. The position, queued orders and indicator history follow that same ID. `AACI_2024` continues as RZLV. `AACI_2026` is a third holding. [The three issues](REVIEW.md#which-security-do-i-own) can coexist in a portfolio.


## Backtest behavior

In the [daily account test](position-live.json) a strategy bought 969 adjusted shares at USD 10.31 on October 27, 2025, when the ticker was AACI. On November 5 the same holding was valued at XRPN's USD 10.26, or USD 9,941.94. There was no sale, new purchase or stale price at the rename. The test also holds the three AACI issues independently in spring 2026.

The [order and signal tests](backtests.json) include an order decided under AACI on October 29 and filled under XRPN at USD 10.29 on October 30. A separate two-day moving average used the last AACI close and first XRPN close to trigger a sale. The same test suite runs a four-timeframe strategy through the FB to META change. These are controlled account examples.

### Research limits

* Prices are backward-adjusted through December 24, 2026 for documented share changes, gross cash entitlements and priced distributions. Volumes change only for changes in share units. Payouts are already reflected in price returns. Do not credit them a second time.
* This mode does not model broker settlement, separate new holdings for spin-offs, warrants, elections, taxes or the final cash value of a delisted holding. The last quote of a terminal security can leave a stale mark.
* The [dated notes](review-dates.csv) include five estimated OTC ex-dates, one estimated EU distribution date, unpriced or disclosure-only events, and 11 opening and nine closing valuations. An earlier intraday decision can reflect a later price on those dates. A proposed WLGSF consolidation was excluded from the factors because the OTC evidence did not support it.
* Gaps remain visible. There are 74,471 daily dates without a regular 15-minute observation. The [session comparison](session-price-totals.json) found a difference above 5% in the open or close on 17,359 of 6,389,841 paired sessions. Review [sparse intervals](session-quality.csv) and [the affected dates](session-price-differences.csv) when joining daily signals to intraday execution. Trading hours and qualifying transactions differ across feeds.
* This is a fixed historical review. New vendor downloads stay separate until the dates, identities and corporate actions are reviewed. For an update, carry the [current master](../../data/metadata/security_masters/d671700f172e3a0fa12f4c7b4663db2e80adc25603ec283c2fcc179e131f2b94.json) forward with the publisher's `--previous` option. Use a fresh staging directory and retain the evidence for changes to existing quotes. A new review needs its own snapshot and price checks.

## Verification records

| Check | Result and supporting record |
|---|---|
| Source admission | [Exact reconciliation](checked-source-bars.json) of each unadjusted timestamp, price and volume, including revised vendor data. The [reverse trace](original-bar-trace.json) checks the source files against the histories. |
| December 21 refresh | [329 revised daily observations](vendor-revisions.csv), [archive receipt](quote-refresh.json) and [before-and-after comparison](refresh-effects.json). The original vendor files remain intact. |
| Corporate actions | [49,580 reviewed records](checked-actions.json) including 2,655 share changes, 45,999 cash entitlements and 78 priced noncash distributions. An [independent calculation from the event terms](checked-factor-paths.json) matched all prices and volumes in both native timeframes within a relative tolerance of 10⁻¹². |
| Processing | [32,339 verified outputs](checked-outputs.json) and [212,475,547 bars rechecked in the live catalog](live/price-validation.json). Review [per-holding counts](feed-coverage.csv) and [warnings at confirmed ratios](continuity-checks.csv). |
| Indicators | [Across 1,969 ticker changes](rename-boundaries.csv), two-bar moving averages carry across each change on all four timeframes. Batch and resumed calculations agreed. The two- and twenty-bar checks against a fresh calculation covered 424,308,089 windows, with no error over one part per million. See [15m](precision-15m.json), [1h](precision-1h.json), [4h](precision-4h.json) and [1d](precision-1d.json). |
| Prior files | [98,789 original catalog records and files](preservation-after.json) retained with unchanged metadata, active state and contents, comprising 24,084 raw and 74,705 processed. Both [prior snapshots](prior-snapshots-checked.json) were read again. |
| Transfer | A [transactional rehearsal](rehearsal.json) preceded [activation](activation.json). Only an intermediate ID build from this review moved to revision history. The [48,525 transferred files](transfer-checksums.csv) passed the [live read-back](live-checksums.json). |
| Dashboard | Temporary workspaces exercised the live [15m](ui-live-15m.json), [1h](ui-live-1h.json), [4h](ui-live-4h.json) and [1d](ui-live-1d.json) previews and the [Backtest page](ui-live-backtest.json). Existing strategy files and workspace settings were left in place. |

[Live verification summary](verified-live.json) · [Pipeline IDs and report locations](live-build.json) · [Action snapshot](../../data/corporate_actions/9be574eb86032b4c2c9ba0e50ee4fec1629447db2c2f2183d1c283f168136651.json) · [Detailed evidence and methodology](REVIEW.md) · [Report checksums](SHA256SUMS)

The [verification-only catalog read](live/verification/summary.json) and [independent price reconstruction](live/price-validation.json) use the active files. For data lineage, each processed row in a timeframe's index points to its raw ID in [the input manifest](published/inputs.csv). The [dated source windows](published/source-windows.csv) lead back to a vendor dataset or a hashed supplemental file. Both the [base evidence](archived-evidence.json) and [December 21 refresh](quote-refresh.json) have archive receipts. The live archive locations and checksums are recorded in [the transfer manifest](transfer-checksums.csv).

The standard offline project suite passed 4,307 tests. The 19 opt-in browser tests passed separately. Four optional vendor network tests were outside the offline suite. After the final selection caption change, the 50 processing, session and identity tests and two [local snapshot browser checks](check_browser_view.py) passed. Browser checks use temporary profiles and workspaces.
