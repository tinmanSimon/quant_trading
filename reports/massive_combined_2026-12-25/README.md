# Combined Massive data through December 24, 2026

## Use the combined data

Choose **Backtest** → **processed** → **massive** → **Adjusted-price research**. For multiple intervals, enable **Choose pipelines by timeframe**. Match the label **snapshot d708fcbe2e34** across the selected feeds. The [full pipeline IDs and row counts](rebuild/summary.json) identify this specific build. The older snapshot `9179bec7f445` remains available for earlier work.

| Feed | Pipeline | Requested | Verified histories | Saved bars | Excluded |
|---|---|---:|---:|---:|---:|
| [15m](rebuild/15m-verified.csv) | `4519d75bea17` | 8,297 | 8,257 | 133,631,280 | 40 |
| [1h](rebuild/1h-verified.csv) | `2bb55dc213f5` | 8,297 | 8,257 | 34,222,248 | 40 |
| [4h](rebuild/4h-verified.csv) | `f6aee32539fa` | 8,297 | 8,257 | 10,717,117 | 40 |
| [1d](rebuild/1d-verified.csv) | `4519d75bea17` | 8,720 | 8,676 | 5,869,285 | 44 |

8,257 histories have all four feeds. Another 419 have daily data only. The new build covers every vendor symbol in the original 5,640 daily and 5,304 intraday selections. The adjustment reference date does not extend an individual history. For example, the last local AAPL daily price is December 21, 2026.

[Tickers on all four feeds](verified-all-four.txt) and [all daily tickers](verified-1d.txt) are comma-separated lists. In **Process data**, uncheck **Select all available tickers** and check **Paste a ticker list**. Keep **Use separate histories for reused tickers** checked. Local names need the matching saved recipe or its [frozen snapshot](../../data/corporate_actions/d708fcbe2e34ee1cb32223e5f1070d9de3cb0fa6c14ec42c344fd1ddd08183b7.json). Vendor ticker lookups are disabled for local names.

Under **Processing pipeline**, select `d708fcbe2e34` in **Saved corporate-action snapshot**, choose the output interval under **Pipeline for this snapshot** and click **Load snapshot pipeline**. The 15m source offers 15m, 1h and 4h outputs. Choose 1d as the source for daily output. The loaded recipe already includes the session schedule for resampled bars.

## What changed

The [review of the 493 tickers](investigation-493.csv) assigns 126 to multiple histories. Another 363 kept one security across an OTC observation, including four linked by name and timing. QTI retained its identity after a gap. For ALPX, COR and JUNS, all available bars belonged to a later issuer. Delisting flags for earlier issuers do not follow the ticker to a new one.

Across the full raw inventory, 179 symbols needed separation. Of these, 171 split into two histories and eight into three. For example, `ACOR_2024` ends with Acorda Therapeutics on April 11, 2024. `ACOR_2026` starts with Allspring Large Cap Core Fund on December 10, 2026. Indicator history and corporate actions stay separate. The suffix distinguishes local identities and does not limit bars to that year. The local `_WI` suffix preserves the distinction between lowercase vendor `w` and uppercase `W`.

The [full listing file](listing-status.csv) records the local name, vendor symbol, delisting dates, first OTC observation and available identity evidence. [OTC coverage by feed](otc.csv) includes dates and row counts. AAGR retains its daily bars after September 26, 2024. Market data shows the dates for the selected processed series and Backtest lists them for selected symbols. These retrospective flags do not change eligibility, add delisting proceeds, or end a position automatically. Historical simulations hide them. A sampled OTC observation cannot establish every day's trading venue. Five links rely on name and timing alone, covering AXAC, KIII, ORIA, SCVX and the earlier SKYA identity. More details are in the [identity review](identity_local/README.md).

The new snapshot has 8,676 histories and 43,578 action records. It preserves all 17 previous report-only corrections. We combined the original evidence with updated [Massive splits](https://massive.com/docs/rest/stocks/corporate-actions/splits) and [dividends](https://massive.com/docs/rest/stocks/corporate-actions/dividends), using [dated ticker references](https://massive.com/docs/rest/stocks/tickers/all-tickers) to check identities. [Nine individual recoveries](review_exceptions.py) and [26 subsequent changes](continuity-review.csv) include sources. We also recovered the verified parts of ALPS and OXLCM separately.

- [SAVA warrants](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-737) and similar distributions carry no common-share adjustment.
- [FIXX began trading on its new basis as QTTB](https://infomemo.theocc.com/infomemos?number=54354) after the last FIXX trading day. The earlier series retains its final traded units.
- [Cyanotech](https://www.otcmarkets.com/file/company/financial-report/551443/content#page=3) and [Wilhelmina](https://www.otcmarkets.com/news-otcapi/news/document/content/id?id=84987) carried out paired reverse and forward splits. We kept the share count unchanged for continuing holders. Small-holder cash-outs require separate modeling.
- [CUBA](https://www.nasdaq.com/press-release/the-herzfeld-caribbean-basin-fund-inc.-pays-quarterly-distribution-2024-01-31) and [OCCI](https://www.sec.gov/Archives/edgar/data/1716951/000171695122000077/occiq422n-csr103122.htm) distributed cash or shares. For the six reviewed elections, the adjusted series applies the full cash equivalent once.

## What to check before research

[Excluded histories and exact reasons](exceptions.csv) identify each affected timeframe. No unadjusted fallback prices were saved. The original source includes one daily and one 15-minute observation for `IPXX_2026`. A changed issuer name on December 24 lacked a confirming CIK or FIGI. We held those observations apart from `IPXX_2025`. The [segmentation log](segmentation.json) identifies six corporate actions in gaps between identities for BTX, CBIO, FBYDP, IMRA, RVI and SPEC. We left them outside both trading windows. No proceeds from mergers, rights, cash-outs, or delistings have been estimated.

The 15-minute and daily feeds retain native bar timestamps. The 1h and 4h feeds aggregate adjusted 15-minute bars on 1,251 regular XNYS sessions from December 31, 2021 through December 24, 2026. The schedule accounts for daylight saving and early closes. Both use `aggregate_available` to preserve sparse histories. A partial interval uses the available observations. An empty interval stays empty. The backtest engine can still reject incomplete intervals or insufficient warm-up for a particular strategy. Membership in the four-feed list is a coverage check. It does not imply continuous trading, point-in-time eligibility or complete strategy inputs.

Forty histories lacked verified corporate actions across all feeds, and four more lacked them on daily data only. The report counts 164 failed attempts across feeds for these 44 names. Of 380 histories with OTC evidence, 379 have adjusted daily prices and 295 have all four feeds. WVFC has no verified May 8, 2026 close for its May 11 distributions. Its raw history remains intact. AAGR has 474 daily bars from its reported delisting onward.

The [resampling audit by ticker](resampling.csv) separates full and partial bars. Of the saved bars, 9,860,374 hourly and 4,859,192 four-hour bars use partial inputs. Empty intervals over the full calendar include periods before a listing and after trading stopped. The [remaining split warning](split-warnings.csv) concerns `MCVT_2025`. The [issuer confirmed a 1-for-2.25 reverse split](https://www.sec.gov/Archives/edgar/data/1425355/000110465922089262/tm2223211d1_ex99-1.htm) alongside an offering. We retained that adjustment despite the large move.

## Reproduction and verification

All 184,439,930 saved bars across 33,447 datasets passed independent timestamp and OHLCV checks. Two isolated backtests used the same snapshot for AAPL with AAGR on daily bars and AAPL with DFS on all four intervals. Each symbol traded in its test during June 4–7, 2024. The tests establish compatibility for those inputs and dates.

All 44,938 pre-existing files, including 21,650 processed files, retained their hashes and catalog status. The 16,933 provisional daily and 15-minute revisions created during this investigation are now historical. The final build changed exactly the 13 reviewed symbols on each native feed. No files were removed.

The evidence and raw manifests belong to this local project. The scripts use the project root as the working directory. Replaying a different date range or a new download requires fresh identity and action checks.

- [Assemble the snapshot](assemble.py) uses the frozen evidence in `.local/massive-combined-2026-12-25` and the [boundary map](action-windows.csv). The [separation script](../../scripts/publish_massive_identities.py) defaults to a dry run. The [published alias manifest](aliases/aliases-published.csv) records source and destination checksums. A new vendor revision requires rechecking its aliases.
- [Rebuild the four feeds](../../scripts/rebuild_massive_combined.py) with the snapshot above and the published [15m](aliases/15m-published.txt) and [daily](aliases/1d-published.txt) selections. Exit code 1 records individual exclusions. See [final summary](rebuild/summary.json) for the distinction between these and invalid outputs.
- [Independent price validation](rebuild/price-validation.json) recomputes every saved timestamp and OHLCV value from raw prices and the fixed events. It uses absolute and relative tolerances of 1e-12. This tests the calculations and alignment. The vendor's event coverage and identification of each historical security remain separate sources of uncertainty.
- [Preservation audit](preservation.json) checks original catalog entries and SHA-256 file hashes, then reconstructs the raw alias partitions. [Provisional comparison](provisional-audit.json) counts the differences after the continuity review. [Coverage summary](coverage.json) compares against the previously active Massive names.
- [Joint-use test](joint-use.json) uses the actual research engine with temporary runs and caches. [Test code](check_joint_use.py) records the source IDs and requires both symbols to trade. No personal strategy or saved run was changed.
