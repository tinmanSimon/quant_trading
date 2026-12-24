# How missing 15-minute bars affect the strategy comparison

[Run a035c987](README.md) · [Look up a ticker](coverage-by-symbol.txt) · May 1 to December 20, 2026, end date exclusive

**The original run admitted 1,093 symbols.** The previous estimate of 1,825 required every 15-minute input across 62 consecutive four-hour bars. That spans about 31 trading days. Among 2,805 symbols with all 383 four-hour bars present, 1,097 had no possible four-hour entry under that rule.

[Massive's stock bar documentation](https://massive.com/docs/rest/stocks/aggregates/custom-bars) explains why a quarter-hour can be absent when no eligible trade occurs. The local files cannot tell us why any individual timestamp is missing. Both saved resampling pipelines use `aggregate_available`, so a price bar can exist even if some quarter-hours are absent. An interval with no inputs has no bar.

## What changes when partial bars are usable

Each count requires at least one potential entry time before strategy filters. All scenarios below allow trading to resume after sufficient uninterrupted history. The 15m strategies use the original gap settings. The last column requires each of the three groups to have an opportunity for that ticker, possibly on different dates.

| History rule for 1h and 4h signals | 1h | 4h | All three groups |
|---|---:|---:|---:|
| Every 15m input must be present in all 62 bars | 2,479 | 1,825 | 1,825 |
| The final 15m slot must be present in all 62 bars | 2,789 | 2,508 | 2,486 |
| All 62 bars must be nonempty and the latest must contain its final 15m slot | 3,533 | 3,883 | 3,445 |
| All 62 bars must be nonempty | 3,535 | 3,909 | 3,446 |

**Recommended research setting** — Use the third row for these close-based moving averages. Requiring a real final quarter in the latest completed signal bar reduces the risk of acting on an old price. Older closes can still be stale. Keep incomplete intervals visible in the results, block confirmed source errors, and retain strict validation for comparison. An empty 1h or 4h interval breaks the consecutive history for that feed. No trades can fill on fabricated prices.

TTEC had all 383 scheduled four-hour bars, including warm-up. Thirteen were partial. The first rule gave TTEC zero eligible sessions, the third gave it 159, and the fourth gave it 160. Across the whole universe, even the fourth rule excludes 1,395 symbols from 4h signals. Of those, 808 lack 62 consecutive prior daily observations, 535 more lack 62 consecutive nonempty four-hour bars, and 52 lack an overlapping history and execution opportunity.

## Applying the liquidity screen

| Signal group | Potential entry | Also passed liquidity | Passed on at least 20 sessions |
|---|---:|---:|---:|
| 15m | 3,522 | 3,477 | 2,937 |
| 1h | 3,533 | 3,504 | 3,130 |
| 4h | 3,883 | 3,789 | 3,420 |
| Each of the three groups | 3,445 | 3,403 | 2,921 |

Under the third rule, 3,901 distinct tickers have an opportunity in at least one group and 3,825 also pass liquidity. The four-hour group can have more candidates than the hourly group because a quiet hour can occur within a four-hour interval that still has observations.

## Scope of the estimates

The audit used the active Massive data, the saved pipeline IDs and snapshot `9179bec7`, regular XNYS sessions, and a 15m execution clock. I checked the observed timestamps against raw parent bars, reproduced the saved entry-window counts for the 1,093 admitted tickers and matched the earlier complete-window estimates. For each opportunity the prior 15m decision bar must be observed and the next quarter-hour must be in the same session and have positive volume. Volume is checked only to measure possible fills. A higher-timeframe signal requires a completed bar from the current session. Daily inputs end at the previous session close.

Liquidity is estimated from the previously observed strategy rule requiring the median of seven adjusted daily volume × low values to reach $100,000. These counts measure opportunities before the remaining buy conditions, position limits and order logic. The estimates do not represent actual trades. The backtester and the saved run remain unchanged.
