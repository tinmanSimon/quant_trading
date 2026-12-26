# Massive ticker identity review, December 25, 2026

[Identity windows](../identity_windows.csv) covers 509 ticker histories. It includes the 507 tickers in the [reference review](../identity-review.csv), plus ACH and ALTS. Both had trading in another instrument type before the common stock. This is a retrospective audit. It does not reconstruct historical index membership, establish eligibility to trade on a venue, or value delisting proceeds.

## Findings

- 367 tickers retain their original names. For the other 142 tickers, 136 divide into two histories and six into three. The [148 boundaries](reviewed_boundaries.csv) give the first observed date of each successor.
- All 361,080 daily bars and 5,633,224 intraday bars map to exactly one window. The review holds out one daily and one intraday bar for IPXX on December 24, 2026. A different name appeared after a long gap, with one day of observations and no CIK or FIGI. The earlier series remains included.
- 377 windows have at least one dated OTC observation. AXAC, KIII, ORIA, SCVX and the earlier SKYA rely on the issuer name and timing for the OTC link. The OTC records lack a separate identifier confirming continuity.
- No raw OHLCV file identifies the security independently. The [dated reference observations](window_references.csv) record the name, issuer CIK, FIGIs, venue and security type where available. Dates without a positive reference match do not supply identity evidence.

## Reading the mapping

Dates are inclusive. Daily timestamps label the session date in UTC. Intraday timestamps convert to America/New_York before assignment, including 43,457 bars from the 00 UTC hour. Across the reviewed histories, 793 ticker and local date combinations had intraday bars without daily bars. OPI resumes on June 18, 2026 in the intraday series and June 22 in the daily series.

Only split histories have limits in `start` and `end`. Blank limits mean the outer side is open for this source batch. Empty dates between successive identities remain unassigned. The `first_bar` and `last_bar` fields show actual bounds. The alias suffix uses the delisting year when available and otherwise the first observed year. LOGC has two windows labeled for 2025, so the second adds `_2`. GEw and MDUw use `_WI` to distinguish them from uppercase tickers.

`delisted_on` gives the latest associated event. See `delisting_dates` for repeated events. `otc_start` gives the first confirmed OTC observation from the latest delisting onward, falling back to an earlier observation when needed. For LFLY and LUXH, the OTC reference appears immediately before the recorded delisting. Some securities later returned to an exchange. Consult `otc_observed`, `listed_observed` and the dated references for that history. Sampling cannot establish the exact venue on every trading date.

The review retained matches on share class across changes in composite FIGI, including ACER. A shared issuer CIK alone cannot establish that two instruments are equivalent. Examples include a newly issued share class after a long break, or a switch from common shares to an ETF. Four additional boundaries cover changes with little or no interruption to trading, on ICCT, LION, LOGC and MTAL. Their dates use adjacent reference observations. NMHI and PBLA retained the same issuer CIK and name across pre-delisting FIGI changes. These decisions separate price histories without modeling conversion terms.

## Initial local bar audit

The earlier [summary](summary.json) describes a separate set of 505 histories. It includes 493 with bars after the latest common-stock delisting and 12 other histories with multiple delisting events or different instrument types. The final review also covers ASPC, CCXI, FACT and JATT.

Of the 493, ALPX, COR, JUNS and WYTC had only later bars. WYTC matches the original share class. The other three match later issuers. The remaining 489 had daily bars on both sides. Of those, 319 had no missing XNYS sessions across the boundary, 47 missed 1–19 sessions, and 123 missed at least 20. Of 411 with intraday data, 407 had regular-session bars on both sides and 121 of those missed at least 20 sessions across the boundary.

[Events](events.csv) separates dates before, on and after the date reported in `delisted_utc`. The boundary gap is the larger of the two neighboring gaps when a bar exists on the event date. Otherwise it counts intervening XNYS sessions between observations. Returns compare the next raw open with the prior close. The [regular-hours coverage](intraday_sessions.csv) counts 15-minute slots separately, including partial days and early closes. [Gaps](gaps.csv) lists breaks of at least five sessions. [Segments](segments.csv) separates spans at breaks of 20 or more sessions for investigation. A gap alone does not establish a change of identity.

## Reproduction

Run `./venv/bin/python reports/massive_combined_2026-12-25/identity_local/build_windows.py` from the project root to verify the identity windows and dated evidence byte for byte. It reads the pre-publication manifest and dated Massive responses under `.local/massive-combined-2026-12-25/`, the source files in `data/`, and the saved delisting export in `runs/exports/`. It verifies input checksums and unique assignment of every day. Use `--output-dir` to write fresh CSV copies elsewhere. New downloads or a different ticker universe require renewed boundary review.
