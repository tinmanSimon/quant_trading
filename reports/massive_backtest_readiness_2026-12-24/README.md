# Massive backtest readiness · December 24, 2026

All four active pipelines use corporate-action snapshot `9179bec7f445f37a84221d40612faf7b6bdde5549d3477370f7151ee4f1a6d6b`. The [intraday processing exclusions](processing-exclusions.txt) are the same 29 symbols on each interval. They lack the required coverage in this snapshot.

| Processing report | Dashboard pipeline | Saved | Excluded | Bars |
|---|---|---:|---:|---:|
| [15m](../../data/processing_reports/24178061ac1740a982ea148c219dc25b.json) | `23fefbe305e1` | 5,304 | 29 | 102,718,680 |
| [1h](../../data/processing_reports/dd192bfede0047b8bdbd4832292d7976.json) | `70ec7d567e01` | 5,304 | 29 | 26,063,509 |
| [4h](../../data/processing_reports/c2933ee633ad4b9db2dd0b3ffd2375f6.json) | `133e38506e36` | 5,304 | 29 | 8,087,690 |
| [1d](../../data/processing_reports/38e1eed3b67247a6863519426fd0f0f8.json) | `23fefbe305e1` | 5,640 | 34 | 4,402,547 |

The active file checksums and raw input references matched. All 34,151,199 hourly and four-hour bars matched the timestamps and OHLCV calculated from available regular-session 15-minute bars. Some aggregates contain fewer observations than the backtester requires.

## Coverage check

[1,096 passed](passed.txt) and [4,208 were excluded](excluded.txt) out of 5,304 symbols present on all four intervals. Every passing ticker had at least one potential entry window before signal filters. Of those excluded, 4,192 had incomplete 15-minute inputs, nine were missing entire resampled bars, and seven lacked local data in the required window. Some also lacked daily warm-up history. Input counts for 1h and 4h can overlap.

This check used the application's data validation on temporary copies in six batches with the active pipelines, adjusted prices and regular XNYS hours. The test ran from May 1, 2026 inclusive to December 20, 2026 exclusive, with 15-minute execution and a 60-bar moving average on each feed. It allowed late starts, trading during valid stretches, isolated intraday gap fills and skipping problematic tickers. Those gap options still require complete inputs for resampled bars.

The selected private strategy file was empty on disk. Actual strategy lookbacks and feed requirements can change this list. Filtering on data quality across a whole period can bias earlier selections. Use these lists to diagnose coverage and rerun validation for the actual strategy.

## Backtest check

The example strategies `signals` and `multi_15m_1h_4h` ran together on AAPL, MSFT and NVDA in an isolated test. Both produced trades. The trades and equity histories matched after saving and reopening the run. The test left the live dashboard settings and runs unchanged.
