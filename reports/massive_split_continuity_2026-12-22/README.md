# Massive split continuity review

**22 December 2026 · 17 events · 16 tickers · 34 comparisons**

Both timeframes flagged the same seven events. The other ten remain open for review. In seven of those ten, applying the share change actually made the absolute gap smaller on both timeframes. The other three widened the daily gap by less than five percentage points. All ten were classified as stock dividends.

The check warns when the absolute overnight move without the split is at most 20% and the adjustment increases that absolute move by at least 20 percentage points. It holds any verified cash dividend adjustment constant. A warning leaves the reported adjustment in place. The size of an overnight move alone cannot establish what security the holder received.

## Reviewed events

Returns run from the previous regular-session close to the ex-date open. Each arrow shows how the adjustment changes that return. Calculations use unrounded prices and each timeframe's own bars.

| Ticker | Ex-date | New shares per old share | 1d raw → adjusted | 15m raw → adjusted | Both timeframes |
| --- | --- | ---: | ---: | ---: | --- |
| MDXH | 2023-11-14 | 0.1 | -3.13% → -90.31% | -2.82% → -90.28% | **Warning** |
| NEXN | 2025-02-18 | 0.5 | +6.50% → -46.75% | +6.50% → -46.75% | **Warning** |
| ASPS | 2025-04-03 | 2 | -6.24% → +87.52% | -9.08% → +81.84% | **Warning** |
| BTCS | 2023-05-11 | 2 | +4.05% → +108.11% | +6.21% → +112.41% | **Warning** |
| ENVX | 2026-11-13 | 1.25 | +0.83% → +26.04% | +0.83% → +26.04% | **Warning** |
| RNAC | 2023-12-01 | 2 | -13.33% → +73.33% | -13.33% → +73.33% | **Warning** |
| SNES | 2022-09-01 | 2 | +3.55% → +107.11% | +3.55% → +107.11% | **Warning** |
| ENVX | 2025-07-17 | 1.14286 | -4.44% → +9.21% | -4.31% → +9.36% | No warning |
| ECOR | 2022-12-16 | 1.001 | +1.46% → +1.56% | +1.46% → +1.56% | No warning |
| KALA | 2022-08-26 | 1.001 | -0.25% → -0.15% | -0.47% → -0.37% | No warning |
| RKDA | 2022-12-27 | 1.001 | +1.74% → +1.84% | +1.41% → +1.52% | No warning |
| SNGX | 2022-12-30 | 1.001 | -0.20% → -0.10% | -0.20% → -0.10% | No warning |
| DVLT | 2026-01-07 | 1.01667 | -5.71% → -4.14% | -5.04% → -3.45% | No warning |
| OPEN | 2025-11-18 | 1.03333 | -4.97% → -1.81% | -5.22% → -2.06% | No warning |
| LILA | 2026-06-17 | 1.1 | -28.24% → -21.07% | -28.33% → -21.17% | No warning |
| LILAK | 2026-06-17 | 1.1 | -31.32% → -24.45% | -31.28% → -24.41% | No warning |
| METC | 2025-05-30 | 1.00923 | -1.54% → -0.63% | -1.54% → -0.63% | No warning |

The 15-minute check uses bars fully inside adjacent XNYS regular sessions and allows up to one missing interval at each edge. The first available SNES regular bar on the ex-date began at 09:45. ECOR's last available regular bar on the prior day began at 15:30. All other reviewed pairs used 15:45 and 09:30 Eastern. The daily and intraday files have different closing prices for ten events.

## Controls

| Ticker | Ex-date | New shares per old share | 1d raw → adjusted | 15m raw → adjusted | Both timeframes |
| --- | --- | ---: | ---: | ---: | --- |
| MDXH | 2026-12-04 | 0.05 | +1,841.67% → -2.92% | +1,841.67% → -2.92% | No warning |
| NVDA | 2024-06-10 | 10 | -90.04% → -0.43% | -90.04% → -0.41% | No warning |

## Wider replay

The processor replayed the stored recipes in memory for all 1,995 Massive datasets with applicable share events. All 27,415,936 output bars matched the stored processed values, including the 17 questionable adjustments. This confirms reproducibility. The underlying corporate actions still require separate verification.

| Timeframe | Datasets | Events checked | Warnings | Insufficient nearby bars |
| --- | ---: | ---: | ---: | ---: |
| 1d | 1,004 | 1,640 | 7 | 43 |
| 15m | 991 | 1,580 | 7 | 88 |

All 34 requested pairs had sufficient bars. Both files below identify the raw and processed revisions. The reviewed rows retain the evidence links and notes from the [original adjustment audit](../massive_adjustment_audit_2026-12-22/share_adjustments_for_review.csv).

- [Reviewed events with bar timestamps and prices](reviewed_events.csv)
- [Complete split and stock dividend check, including skipped events](all_events.csv)
