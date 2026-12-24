# Trading during valid stretches of history

The [December 23 run](../../runs/234348f8fba243919a26332f4a49b2f4/manifest.json) admitted 1,439 of 5,304 tickers. Testing eligibility at each decision would have allowed **3,629** tickers at least one potential entry before applying the strategy's filters. The median number available at one eligible 15-minute open rises from **1,386 to 2,224**.

This is a historical data coverage audit for January 1 through December 20, 2026. The 243 trading sessions run from January 2 through December 18. The audit measures whether there was enough data to evaluate an entry and a real bar with volume to execute it. No strategy signals, orders, portfolio returns or execution costs were simulated.

## Verification after implementation

The dashboard now offers [Trade only during valid stretches](../../docs/factor_backtesting.md#trading-during-valid-stretches). With that option and **Fill isolated missing intraday bars** enabled, the backtest snapshot builder reproduced the potential entry counts for all 5,304 tickers in [tickers.csv](tickers.csv). It used temporary copies of the matching local revisions and the saved strategy's 62-bar lookbacks.

| Validation outcome | Tickers |
|---|---:|
| At least one potential entry before filters and signals | 3,629 |
| Validated but no tradable open after joint warm-up | 1,585 |
| Insufficient daily history | 83 |
| No local 15-minute history in the required window | 7 |
| Other validation errors | 0 |

These counts describe coverage. A separate simulation on AIP, NVMI, LKQ, AACG and ROKU used test callbacks because the original Xiling files were empty. Extending that simulation from June 30 through December 20 left all 2,541 first-half orders, 2,063 fills and 3,199 equity rows unchanged.

## What changed in the saved run

The [previous run](../../runs/b42068a89f0b42d3a99e4ac860aea339/manifest.json) admitted 1,035 tickers. The new run filled 3,152 isolated bars across 404 additional tickers, including the December 31 warm-up gaps for AIP and NVMI. Of the 404, 115 had at least one actual trade. None of the 1,417 fills occurred on synthetic bars. The new run also added a liquidity filter. It runs after validation, so it cannot make an excluded ticker eligible.

Of the 3,860 tickers with validation errors, 2,558 had 15-minute errors only, 8 had daily errors only and 1,294 had both. Five other tickers lacked data or sufficient history. Even a single unhandled gap in December can currently exclude a ticker from January.

## Comparing the policies

| Policy | Tickers ever eligible | Median tickers per possible open | Total possible entries across tickers and opens |
|---|---:|---:|---:|
| Saved universe and recorded start times | 1,439 | 1,386 | 8,445,451 |
| Valid stretches using only observed bars | 3,340 | 1,834 | 11,137,353 |
| Valid stretches with confirmed single gaps filled | 3,629 | 2,224 | 13,504,856 |

These are separate scenarios. The third retains all 1,439 current symbols and adds 2,190. Each newly eligible ticker has a median of 88 sessions with some availability. Of these tickers, 1,717 qualify on at least 20 sessions, 899 on at least 120 and 46 on just one. The remaining 1,675 break down into 767 with no complete daily window, 834 with daily readiness but no qualifying intraday window, and 74 whose two windows never coincide.

- **LKQ** missed its January 26 opening bar. Restricting entries while intraday history recovers would leave 241 eligible sessions.
- **AACG** would qualify at only five possible opens on November 12. Counting every ticker once overstates the breadth available on any given day.
- **ROKU** had 214 eligible sessions through November 6. The local data then stopped, leaving 29 sessions without a tradable price. Selling on November 6 because prices later disappeared would use future information.

## Proposed rules

1. Keep one shared exchange calendar and portfolio. Track availability separately per ticker and interval. A gap on one feed resets only that feed. Maintain daily screens using information known at the previous session close.
2. Require the previous 62 daily bars and 62 completed 15-minute slots, as specified by this run's SMA60 with three observations. Skip the first open of each session for entries. After a longer gap require a fresh window of consecutive observations on that feed. Daily gaps can therefore have a much longer impact than intraday gaps.
3. For the third scenario, allow a single absent 15-minute slot between real bars in the same session, marked at the prior close with zero volume. Wait until the next real bar has **closed** before using that reconstruction. The synthetic close cannot itself generate an entry. This removes 2,905 possible opens among the original tickers relative to the saved policy. Never check the execution bar's final volume to determine screen membership. Use it only to reject an attempted fill, as the existing simulator does.
4. Evaluate exits using their own inputs. The saved sell rule declares a longest SMA of 20 with three observations, requiring 22 consecutive intraday slots. It does not depend on daily filters. Keep protective orders and valid pending exits separate from entry eligibility. Avoid treating missing filter inputs as a failed screen.
5. If a price disappears while a position is open, keep the position, capital and holding slot in the account. Flag the last price as stale. Only allow fills at observed tradable prices. Report any position still unresolved at the end, including exposure and age of its last price. Do not silently book a sale, loss, dividend, or delisting payout. For 71 of the newly eligible tickers at least the last session had no positive-volume bar. For 34 the gap lasted at least 20 sessions. These are potential exposures, not counts of open positions.

## Implementation implications

The current [snapshot builder](../../src/research/multi_timeframe.py) keeps a single start per symbol. The [signal schedule](../../src/research/backtesting/signal_schedule.py) expects a common calendar and the [callback runtime](../../src/research/files/runtime.py) admits tickers once. A new mode needs time-dependent availability masks for history, entries, exits and valuation. [Factor calculations](../../src/research/strategies/rules.py) that retain state must restart after a break. A missing slot must never masquerade as an observed zero-volume bar. Preserve checksums, valid OHLCV, exact raw lineage and calendar checks as hard requirements. The [portfolio engine](../../src/research/backtesting/portfolio.py) should retain capital tied up in suspended positions.

Before enabling this mode, test that appending a future gap cannot change earlier ranks, orders or capital allocation. Test held positions through interruptions, both recoverable and permanent. Preserve the existing strict and single-gap options as controls.

## Reproduction and limits

Run `./venv/bin/python reports/valid_stretches_2026-12-23/audit.py` from the repository root. [Ticker results](tickers.csv) include the first and last possible UTC opens, session counts, trailing unavailable sessions and dataset IDs. [Session results](sessions.csv) count tickers with at least one possible open on each date. A ticker's first and last possible dates can contain interruptions.

The [audit](audit.py) reads the run manifest, local Massive adjusted datasets and raw parents. It verifies timestamp equality across layers, chronological order, native timeframes, and the saved synthetic timestamps. For excluded tickers it uses the matching active revisions created by the run date, since the manifest retains source IDs only for admitted tickers. It does not repeat full data validation or establish why a bar is absent. The snapshot of tickers and retrospective price adjustments are unchanged. The two Xiling Python files were empty on disk during the audit, so the lookbacks and rule dependencies come from the saved run.
