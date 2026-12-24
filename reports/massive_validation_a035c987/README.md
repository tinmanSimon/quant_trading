# Why 4,204 tickers failed validation

[Saved run a035c987](../../runs/a035c987aff149babaef7bad2efeca95/manifest.json) · [Look up a ticker](tickers.txt)

**After the valid-stretches update**, a [new data check](valid-stretches.txt) admitted 5,214 of 5,304 tickers. The remaining 90 lacked sufficient history. Across the three signal groups, 3,901 tickers had a potential entry before filters and 3,445 had one in each group. The check used the original 48 strategies’ feed requirements. The figures below describe the original run and earlier experiments.

**All 48 strategies shared 1,093 tickers.** The 16 strategies using only daily and 15-minute data inherited the exclusions from the other 32. The [comparison logic](../../src/research/multi_timeframe.py#L389) applies each required feed's validation to every strategy before the liquidity and buy filters run.

The saved run used snapshot `9179bec7` on all four timeframes. The observation period ran from May 1 through December 18, 2026, the last trading session before the December 20 end date. The daily and intraday lookbacks include earlier dates.

## Where the other 4,211 went

| Result | Tickers |
|---|---:|
| Missing underlying 15m bars on both 1h and 4h | 4,164 |
| Resampled data ended early on both 1h and 4h | 9 |
| Missing underlying 15m bars on 4h only | 31 |
| No local history in the required window | 7 |

Those first two rows account for all 4,173 failures on both intervals. A further 83 tickers within the validation failures also had insufficient daily history. The seven history-only symbols were EFTY, LAWR, MAGH, MCTA, OST, PC and UCFI.

The processor combined available quarters into each larger bar. The [backtester](../../src/research/processed.py#L143) requires every scheduled quarter inside the selected 1h and 4h bars, including warm-up. It allows late starts, but a single missing input can exclude the ticker for the whole comparison. The gap-fill and valid-stretch settings apply to native feeds. They do not reconstruct partial 1h and 4h bars.

- **ACIW** had 4,173 of 4,174 regular-session 15m bars during the test. October 12 at 14:30 UTC was missing. The 1h bar used three of four inputs and the 4h bar used 15 of 16. The same gap triggered both checks.
- **ROKU** had 3,432 consecutive observations during the test through November 6. The remaining 57 four-hour bars were absent. This is one of the nine early endings.
- **BAND, LUCD and SGMT** explain the change from 1,096 in the [earlier diagnostic](../massive_backtest_readiness_2026-12-24/README.md) to 1,093. Three observations of the 60-bar moving average [require 62 bars](../../src/research/files/library.py#L228). The extra day of four-hour warm-up reached March 18, when each ticker lacked one quarter-hour. Of the 31 failures limited to 4h, 28 had a gap before the hourly warm-up began. ACCV, AYA and BSP began partway through a four-hour interval.

I matched the counts in every 1h and 4h missing-input error against the raw 15m timestamps on the XNYS regular-session calendar, including early closes. Both resampled feeds had a timestamp wherever at least one underlying quarter was present. Of the 4,195 missing-input cases on 4h, 117 reported one missing quarter, 214 reported 2–10, 407 reported 11–100, 877 reported 101–1,000 and 2,580 reported more than 1,000. The median was 1,678. The [local provider records](../../src/data_pipeline/providers/massive.py#L226) cannot distinguish inactivity, halts and data omissions. Reprocessing the same inputs cannot supply the missing timestamps.

## Running each group separately

In Backtest, clear **Run all matching strategies** and select the 16 IDs sharing one prefix. All 48 use a 15m execution clock, so selecting an execution interval alone cannot separate them.

| Strategy prefix | Passed validation | At least one possible entry before signals |
|---|---:|---:|
| `1d_15m_` | 5,214 | 3,522 |
| `1d_1h_` | 1,123 | 1,123 |
| `1d_4h_` | 1,093 | 1,093 |

I used the saved feed requirements and flags with the application's snapshot builder on temporary copies. The 15m group was checked on all 5,304 tickers. For 1h I rechecked every ticker without a saved 1h error. The 4h group follows directly from the saved run because every 1h failure also failed 4h. The possible entry counts for admitted tickers matched the original run. The separate groups have different universes, so performance differences would reflect both ticker selection and strategy changes. Full-period exclusion can also remove a ticker in May because of a gap in October.

## What extending valid stretches could change

I modelled an alternative in which any incomplete aggregate is unavailable until 62 consecutive complete bars have built up again. No missing inputs were invented. Under that policy an estimated 2,479 tickers had a possible entry for the 1h variants and 1,825 for the 4h variants. Of those, 1,986 and 1,635 respectively had potential entries on at least 20 sessions.

This estimate uses daily history through the prior session, completed intraday bars from the current session, and an observed next 15m bar with positive volume. It measures data coverage before strategy rules, orders and portfolio constraints. It is not a simulation of returns. No validation settings, strategies, data or saved runs were changed.
