# Massive price repair · 22 December 2026

**Active pipeline** `23fefbe305e16bfcfa30ab947930657ef9df48ea07fa6567b96f2b7f143b0df0`

In **Backtest strategies**, select **Processed → Massive → adjust corporate actions · 23fefbe305e1 → Adjusted-price research**. Choose 1d or 15m. Both use a shared [reviewed action snapshot](../../data/corporate_actions/9179bec7f445f37a84221d40612faf7b6bdde5549d3477370f7151ee4f1a6d6b.json) through December 22, 2026.

Use the [saved recipe](../../data/metadata/pipelines/23fefbe305e16bfcfa30ab947930657ef9df48ea07fa6567b96f2b7f143b0df0.json) to reproduce these prices. Reprocessing with a fresh automatic Massive fetch can reintroduce the provider's original classifications.

| Bar size | Active tickers | Revised histories with changed prices | Bars repriced | Bars verified |
| --- | ---: | ---: | ---: | ---: |
| 1d | 5,640 | 16 | 8,475 | 4,402,547 |
| 15m | 5,304 | 18 | 285,734 | 102,718,680 |

## Share events

Seventeen events on 16 tickers are now reported separately. Their share multipliers no longer affect prices or volume. The 13 other reverse splits and seven cash distributions on those tickers remain in the calculation. The arrows show the overnight return before and after the repair. Each corrected overnight move matches the raw price move for that timeframe. Ticker links lead to the evidence used for the correction.

| Ticker | Ex-date | Event | 1d before → after | 15m before → after |
| --- | --- | --- | ---: | ---: |
| [MDXH](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2023-661) | 2023-11-14 | adr ratio change | -90.31% → -3.13% | -90.28% → -2.82% |
| [NEXN](https://www.nasdaqtrader.com/TraderNews.aspx?id=eca2025-75) | 2025-02-18 | adr conversion | -46.75% → +6.50% | -46.75% → +6.50% |
| [ASPS](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2025-66) | 2025-04-03 | warrant distribution | +87.52% → -6.24% | +81.84% → -9.08% |
| [BTCS](https://www.nasdaqtrader.com/TraderNews.aspx?id=eca2023-250) | 2023-05-11 | preferred share distribution | +108.11% → +4.05% | +112.41% → +6.21% |
| [ENVX](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2025-371) | 2025-07-17 | warrant distribution | +9.21% → -4.44% | +9.36% → -4.31% |
| [ENVX](https://www.sec.gov/Archives/edgar/data/1828318/000182831826000063/envx8k-10282026ex991pr.htm) | 2026-11-13 | warrant distribution | +26.04% → +0.83% | +26.04% → +0.83% |
| [RNAC](https://infomemo.theocc.com/infomemos?number=53616#page=1) | 2023-12-01 | contingent value right | +73.33% → -13.33% | +73.33% → -13.33% |
| [SNES](https://www.sec.gov/Archives/edgar/data/1680378/000121390022051470/ea164948-8k_senestech.htm) | 2022-09-01 | preferred share distribution | +107.11% → +3.55% | +107.11% → +3.55% |
| [ECOR](https://www.sec.gov/Archives/edgar/data/1560258/000119380522001663/e618092_8k-electrocore.htm) | 2022-12-16 | preferred share distribution | +1.56% → +1.46% | +1.56% → +1.46% |
| [KALA](https://www.sec.gov/Archives/edgar/data/1479419/000155837022013802/kala-20220818x8k.htm) | 2022-08-26 | preferred share distribution | -0.15% → -0.25% | -0.37% → -0.47% |
| [RKDA](https://www.sec.gov/Archives/edgar/data/1469443/000095017022026239/rkda-20221207.htm) | 2022-12-27 | preferred share distribution | +1.84% → +1.74% | +1.52% → +1.41% |
| [SNGX](https://www.sec.gov/Archives/edgar/data/812796/000155837022018987/tmb-20221221xex99d1.htm) | 2022-12-30 | preferred share distribution | -0.10% → -0.20% | -0.10% → -0.20% |
| [DVLT](https://www.sec.gov/Archives/edgar/data/1682149/000110465926031280/dvlt-20251231x10k.htm) | 2026-01-07 | warrant and collectible distribution | -4.14% → -5.71% | -3.45% → -5.04% |
| [OPEN](https://www.sec.gov/Archives/edgar/data/1801169/000180116926000010/open-20251231.htm) | 2025-11-18 | warrant distribution | -1.81% → -4.97% | -2.06% → -5.22% |
| [LILA](https://lla.com/sites/default/files/2026-06/Liberty%20Latin%20America%20Announces%20Key%20Dates%20Regarding%20Special%20Dividend%20of%20Series%20A%20Preference%20Shares%20to%20Common%20Shareholders-.pdf) | 2026-06-17 | preferred share distribution | -21.07% → -28.24% | -21.17% → -28.33% |
| [LILAK](https://lla.com/sites/default/files/2026-06/Liberty%20Latin%20America%20Announces%20Key%20Dates%20Regarding%20Special%20Dividend%20of%20Series%20A%20Preference%20Shares%20to%20Common%20Shareholders-.pdf) | 2026-06-17 | preferred share distribution | -24.45% → -31.32% | -24.41% → -31.28% |
| [METC](https://www.sec.gov/Archives/edgar/data/1687187/000110465926020479/metc-20251231x10k.htm) | 2025-05-30 | other share class distribution | -0.63% → -1.54% | -0.63% → -1.54% |

The daily MDXH series now goes from $64 to $62 across November 14, 2023. The later 1-for-20 reverse split on December 4, 2026 still adjusts both prices. The 15m comparison uses the nearest available regular-session bars. SNES opens at the 09:45 bar in the available data. ECOR's previous session ends with the 15:30 bar.

**Holding-period caveat.** The series includes split and cash adjustments only. Backtests spanning a noncash distribution can understate the value received. In particular, [LILA and LILAK holders received a separate preferred security](https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2026-363) on June 17, 2026. Their common-share price declines remain visible. No synthetic cash or trades were added.

## Cash consistency

The newer daily Massive snapshot included December 22 distributions missing from the older intraday snapshot. Both snapshots had the same adjustment reference date. The new recipe uses the newer complete cash history for each symbol. Each factor matches one minus the cash amount divided by the December 21 daily close rounded to cents, with the factor rounded to six decimals.

| Ticker | Dividend | Prior close | Price factor |
| --- | ---: | ---: | ---: |
| AMUN | $0.06381 | $26.005 | 0.997547 |
| ICMO | $0.3216 | $22.0669 | 0.985428 |

## Verification and limits

- Recomputed all 107,121,227 open, high, low, close and volume rows independently from the original raw data and reviewed events. All matched within floating-point tolerance. Bar counts and timestamps stayed identical. The 3,186 remaining share-event comparisons with suitable bars produced no continuity warnings.
- The daily backtest preflight passed for MDXH and NVDA across November 13–14, 2023. The intraday preflight passed for MDXH, ENVX and NVDA during the regular session on August 10, 2023.
- For June 7 and 10, 2024, NVDA's 15m multi-session preflight rejected 38 extended-hours bars. In an isolated test, appending **Filter by time window** from 09:30 inclusive to 16:00 exclusive in America/New_York passed with 52 regular bars. The active data keeps all trading hours. A fixed window does not handle early closes or fill missing regular bars. Check coverage for each selected date range.
- Verified original file checksums for all 17,497 raw and 11,042 processed datasets. The two former Massive pipelines (`210ae8a9d53c` daily and `d8c8ad86f001` intraday) remain readable through historical dataset IDs. Their active replacements share a single recipe. The 10,910 unaffected histories retain identical file contents.

## Audit files

- [Overnight moves for the 17 events on both timeframes](gaps.csv)
- [The 34 histories with changed prices](changes.csv)
- [All 10,944 original and replacement IDs, raw parents and output checksums](revisions.csv)
- [Action sources, classifications and dividend calculations](job.json)
- [Original snapshot selected for each ticker, using the earliest complete coverage](coverage.json)
