# Backtest benchmarks

## Entry policy development benchmark

### Entry policy stabilization

The Python engine now reads signals directly when there is no entry policy.
It only builds the complete candidate list for strategies that request one.
The [Cycle 1 fixture](#cycle-1-entry-priority) used 128 securities, 15 sessions,
12 strategies and three workers. The measured engine fingerprint starts with
`41ed69b968`. As in Cycle 3, the timed copy excluded unrelated screening and
storage changes.

For the no-policy controls we alternated the original pre-Cycle 1 code and
the stabilized code, reversing the order on successive pairs. Each engine
and version had one warm-up and six timed runs with Standard reports.

| No policy | Original median | Stabilized warm runs (seconds) | Stabilized median | Change |
|---|---:|---|---:|---:|
| Auto (native) | 1.6349 s | 1.6330, 1.6981, 1.6429, 1.6530, 1.6638, 1.6401 | 1.6480 s | +0.8% |
| Python | 1.7767 s | 1.7796, 1.7796, 1.7859, 1.7942, 1.7934, 1.7766 | 1.7828 s | +0.3% |

The policy runs used the original one warm-up and three timed repeats.
Their [Cycle 3 medians](#cycle-3-native-entry-ranking) were recorded earlier,
so small differences can reflect machine load.

| Momentum policy | Cycle 3 median | Stabilized warm runs (seconds) | Stabilized median | Change |
|---|---:|---|---:|---:|
| Auto, callback (Python) | 1.8872 s | 1.8436, 1.8117, 1.8285 | 1.8285 s | −3.1% |
| Auto, built-in (native) | 1.7090 s | 1.6524, 1.6358, 1.6402 | 1.6402 s | −4.0% |
| Python, built-in | 1.8732 s | 1.7830, 1.8036, 1.8042 | 1.8036 s | −3.7% |

Every repeat matched its Cycle 3 comparison table and Parquet checksums.
The controls matched the original 60 files, with 23,533 orders and 18,832
fills. Each momentum case matched all 72 files, including 14,132 entry
decisions with 8,822 fills and 5,310 skips. Native and Python built-in
ranking also matched each other. All cases shared 12 alpha calculations
and 24 market rules, and the timed repeats hit both snapshot caches.

#### One-slot stress test

The Python account engine ran 128 synthetic tickers with buy signals on
every bar, one holding slot and no policy. The 15 sessions each had 26
15-minute bars. Inputs and signals were prepared before timing. Each run
produced 47,626 attempts with 47,625 rejections. We rotated the three builds
and discarded two warm-ups per build and report mode.

| Report | Timed runs per build | Original median | Cycle 3 median | Stabilized median | vs. Cycle 3 | vs. original |
|---|---:|---:|---:|---:|---:|---:|
| Research | 48 | 17.660 ms | 18.854 ms | 17.181 ms | −8.9% | −2.7% |
| Standard | 24 | 57.190 ms | 58.751 ms | 56.571 ms | −3.7% | −1.1% |

Both modes matched the original metrics, metadata, equity, orders, trades,
completed trades and open positions exactly.

### Cycle 3 native entry ranking

The [built-in ranking](factor_backtesting.md#rank-by-one-alpha) ran the
momentum rule on all 12 native accounts in **1.7090 s**. That is 9.4%
faster than the unchanged Python callback in Cycle 3 and 7.1% faster than
the Cycle 2 callback. The ranking used the same previous-session momentum
and five-fill limit in every case.

| Standard report, 128 securities | Cycle 1 median | Cycle 2 median | Cycle 3 warm runs (seconds) | Cycle 3 median | vs. Cycle 2 |
|---|---:|---:|---|---:|---:|
| Auto, no policy (native) | 1.6585 s | 1.7207 s | 1.6930, 1.7025, 1.7767 | 1.7025 s | −1.1% |
| Python, no policy | 1.8105 s | 1.8239 s | 1.8268, 1.9164, 1.9089 | 1.9089 s | +4.7% |
| Auto, momentum callback (Python) | 1.7984 s | 1.8393 s | 1.9674, 1.8850, 1.8872 | 1.8872 s | +2.6% |
| Auto, built-in momentum (native) | — | — | 1.6942, 1.7090, 1.7285 | 1.7090 s | — |
| Python, built-in momentum | — | — | 1.9101, 1.8732, 1.8711 | 1.8732 s | — |

This used the original [Cycle 1 fixture](#cycle-1-entry-priority) and
warm-up protocol. An isolated copy of the portfolio changes on the original
base excluded concurrent screening and storage edits. The measured engine
fingerprint starts with `980ba69e40`. Auto and Python alternated for the
controls and the built-in policy. Auto selected Python for the callback.
All cases shared 12 alpha calculations and 24 market rules, and both
market snapshots were cache hits on the timed repeats. These are short
development runs. The Python control ranged from 1.8268 to 1.9164 s.

- Across every repeat, all 60 original account and trading files matched
  their Cycle 1 and Cycle 2 counterparts byte for byte. The controls
  produced 23,533 orders and 18,832 fills. All momentum cases produced
  17,622 orders and 17,622 fills, including 8,822 entries.
- All 72 Parquet files matched byte for byte between the native and
  Python implementations of built-in ranking. All 14,132 candidate decisions,
  including 5,310 skips, agreed with the callback on every field except
  `score`. The built-in policy recorded the raw momentum score automatically.
  The original callback left it blank. This increased the total decision
  file size from 159,754 to 235,465 bytes.
- Separate warm profiles measured peak worker RSS of 323 MiB for the
  Python control, 300 MiB for the callback and 300 MiB for native ranking.
  Use [the benchmark script](backtest_performance.md#reproducing-the-benchmark)
  with `--rank-entries` to repeat the built-in case.

### Cycle 2 entry decisions

The [decision report](factor_backtesting.md#inspect-entry-decisions) added
**14,132 candidate rows** across 12 accounts. Of these, 8,822 became filled
entries, 2,740 had no free slot and 2,570 hit the policy's
five-fill limit. All 5,310 skipped signals expired. The 12 new Standard
Parquet tables used 159,754 bytes in total.

| Standard report, 128 securities | Cycle 1 median | Cycle 2 warm runs (seconds) | Cycle 2 median | Change |
|---|---:|---|---:|---:|
| Auto, 12 native accounts | 1.6585 s | 1.7510, 1.7207, 1.6553 | 1.7207 s | +3.8% |
| Python, no policy | 1.8105 s | 1.9067, 1.8070, 1.8239 | 1.8239 s | +0.7% |
| Auto with momentum policy, 12 Python accounts | 1.7984 s | 1.8517, 1.8318, 1.8393 | 1.8393 s | +2.3% |

This repeated the exact [Cycle 1 fixture and timing protocol](#cycle-1-entry-priority).
The saved engine fingerprints start with `551ab8bd33` for Cycle 1 and
`886f288f18` for Cycle 2. Each case kept its Cycle 1 rankings and results.
All 60 original ledger files
matched byte for byte on every repeat. The 12 decision files also matched
across repeats. Reopening the runs confirmed the same input revisions,
strategy definitions, metrics, and exact ledger values. The managed
comparison excluded only the new `entry_summary` from the metadata check.
Every filled candidate matched a trade by time, security and record ID.
All cases continued to share 12 alpha calculations and 24 market rules.

The final managed median increased by 41 ms. An earlier development pass
measured 1.9517 s (+8.5%) before reusing the equity ledger's cash and equity
values. These short runs vary enough that the timing difference cannot be
attributed to that change alone. Separate Python profiles measured warm
peak worker RSS of 338 MiB without a policy and 330 MiB with the policy.
The [benchmark script](backtest_performance.md#reproducing-the-benchmark)
now supports the same ranking rule through `--entry-policy`.

### Cycle 1 entry priority

The control was commit `3d7eddb`, measured before adding
[entry policies](factor_backtesting.md#prioritize-entries). The same 12 SMA
accounts produced **23,533 orders and 18,832 fills** before and after the
change. All 60 Parquet ledgers matched byte for byte across both engines.

| Standard report, 128 securities | Three warm runs (seconds) | Median | Change |
|---|---|---:|---:|
| Auto (12 native), before | 1.6329, 1.6440, 1.6350 | 1.6350 s | |
| Auto (12 native), after | 1.6510, 1.7154, 1.6585 | 1.6585 s | +1.4% |
| Python, before | 1.7950, 1.8294, 1.8105 | 1.8105 s | |
| Python, after | 1.8105, 1.8123, 1.7845 | 1.8105 s | 0.0% |
| Auto with momentum policy (12 Python) | 1.8362, 1.7984, 1.7871 | 1.7984 s | |

The last row orders candidates by descending daily momentum and allows five
successful entries per decision. That changes the trades (17,622 fills) and
skips unfunded candidates, so its timing cannot isolate callback overhead.
All cases shared 12 alpha calculations and 24 market rules across accounts.
Separate Python profiles measured peak worker RSS of 347 MiB for the warm
control and 329 MiB with the policy. These are small development samples.

The benchmark used the [structured grid](../scripts/benchmark_backtest.py)
with three workers, 20 holding slots, $10,000, fractional shares, no costs,
valid stretches and no checkpoint recovery. It timed `Research.backtest`
from November 2 through November 20, 2026, including validation and saving.
Auto and Python runs alternated within each revision. The first run of
each case was excluded. Both feeds hit the snapshot cache on all timed runs.

The main store was busy. An isolated fixture contained local adjusted Massive
15-minute and daily bars from August 1 through November 20, including warm-up,
ingested as raw inputs for this execution comparison. The selection used the
first 128 IDs in the December 26 verified holdings report with at least 1,250
full regular sessions and a last trade on December 24. This exercises the
account engine without measuring production adjustment and lineage checks.

## Strict custom alpha windows

The [new custom alpha API](factor_backtesting.md#strict-custom-windows)
uses `lookback` as a hard boundary. The engine batches supported calculations
over independent windows. Full-history calculations use `@alphas.series`
with an explicit warm-up.

The cached custom backtest took **11.0% less time** on the final run.
All compared ledgers were identical.

| Three months, Standard | Before | After | Wall time change |
|---|---:|---:|---:|
| 3 custom strategies, building feeds | 94.02 s | 82.61 s | −12.1% |
| 3 custom strategies, reusing feeds | 18.00 s | 16.03 s | −11.0% |
| 144 built-in SMA strategies, building feeds | 128.34 s | 118.75 s | −7.5% |
| 144 built-in SMA strategies, reusing feeds | 54.31 s | 52.73 s | −2.9% |

These are individual wall-time observations of `Research.backtest`, including
market validation and report writing. An earlier verification pass before
the final one-row projection and source validation refinements took 131.15 s
and 56.59 s for the SMA grid, and 91.55 s and 16.72 s for the custom cases.
Validation alone varied by 10.36 s between the two fresh SMA runs. The SMA
grid serves as a correctness control. Its timing varies more than the
observed gain and it does not exercise the custom calculations. See the
[timings and output digests](custom_alpha_benchmark.json).

### What was compared

Both experiments used the 5,304 requested symbols from the V2.4 source
run, adjusted Massive 1d and 15m data from 1 September through 30 November
2026 UTC, Standard reports, three workers, 20 slots, fractional shares
and zero trading costs. The comparison used local snapshots of the code
before and after migration. Each timed case used a fresh interpreter, with
checkpoint recovery off and alpha and signal sharing on. Building starts
with an empty output directory. Reusing means both feed caches reported hits.

- **Three custom strategies** use both calculations from
  [examples/alphas.py](../examples/alphas.py). Each requires a ten-day
  mean range above its threshold (0%, 2% or 4%) and a 15-minute SMA spread
  crossing above zero. The shorter history requirements admitted 5,293
  symbols. Each report contained 278,921 orders, 11,113 fills and 267,808
  rejections.
- **144 built-in SMA strategies** use the existing V2.4 grid as a regression
  check. None of its trades depend on the custom formulas. All 144 accounts
  used the native engine, with 5,200 eligible symbols, 10,894,199 orders,
  1,396,751 fills and 9,497,448 rejections.

### Equivalence

Both the fresh and cached comparisons matched all five saved tables per
account byte for byte, **15 files** for the custom strategies and **720
files** for the SMA grid. The verifier checked the original and migrated
alpha source digests separately. It then compared the remaining strategy
definitions, market input revisions, coverage, metrics, timing and sizing
settings, rankings, rejection reasons, exact strings, Float64 bits and
retained signal evidence. Run IDs, source hashes and timing diagnostics
can differ. See the [reproduction commands](backtest_performance.md#benchmarking-strict-custom-windows).

### Direct comparison of alpha values

The two versions also produced byte-identical Float64 arrays across all
**8,915,310** sample positions, including warm-up and gap markers. This
check used all 5,294 symbols in each custom market snapshot, before joint
entry eligibility. Times below are medians of three single-process passes
after a warm-up. Each pass evaluated the factor across the same captured
frames and availability masks, with both upstream SMAs already calculated.

| Calculation | Sample positions | Finite outputs | Before | After |
|---|---:|---:|---:|---:|
| Daily `mean_range` | 373,934 | 283,910 | 1.444 s | 0.385 s |
| Intraday `sma_spread_15m` | 8,541,376 | 4,322,485 | 0.633 s | 0.726 s |

The daily calculation was **3.75× faster** than its old per-window loop.
The spread already used a full-series operation. Enforcing the one-row
expression cost about 0.09 s extra across all symbols. These component
times exclude market loading, signal generation, fills and reporting.

### Why the window calculation is batched

Replacing `.mean()` with a rolling accumulator can keep rounding errors
from an expired price. Instead the optimizer recognizes simple expressions
in the callback's source, checks them against the loaded function and uses
Polars to reduce independent windows in bounded batches. This computes
more arithmetic than an incremental mean, but preserves the scalar formula
and avoids a Python call per bar. The temporary block holds at most 262,144
numeric values. A single-row projection can return Polars buffers directly.

The implementation falls back to the original Python window loop for
unsupported syntax, unavailable source, nulls, multiple chunks, non-Float64
columns and combinations whose numerical semantics can
differ. For example, sums of 128 or more observations use the scalar
calculation. [Optimizer tests](../tests/test_window_optimizer.py) exercise
cancellation, negative zero, chunk boundaries, invalid indexing and Python
exceptions. [Window tests](../tests/test_custom_alpha_windows.py) cover
future and expired prices, dependencies, gaps, warm-up and both examples.

## V2.4 ledger performance

The cached Standard run fell from **62.31 s to 51.19 s**, saving
**11.12 s** per sweep (17.85% less wall time, 1.22× speedup). The
execution stage fell by **22.5%**. With both snapshots built from
scratch, V2.4 saved **14.49 s** (11.1%). Fresh validation still accounts
for about 64% of that first pass.

| Three months, Standard | Planning | Validation | Execution | Publication | Total |
|---|---:|---:|---:|---:|---:|
| V2.3 building both feeds | 1.00 s | 76.23 s | 51.19 s | 2.31 s | 130.73 s |
| V2.4 building both feeds | 0.97 s | 74.56 s | 38.47 s | 2.24 s | 116.24 s |
| V2.3 reusing both feeds | 0.98 s | 9.44 s | 49.68 s | 2.21 s | 62.31 s |
| V2.4 reusing both feeds | 0.96 s | 9.48 s | 38.49 s | 2.26 s | 51.19 s |

These are fresh observations on one machine. The frozen V2.3 timing
controls have the same engine fingerprint as the published V2.3 results.
Against that earlier cached time of 64.17 s, V2.4 saved 20.2%. The
headline uses the faster, freshly measured V2.3 control. Calculations
use unrounded times.

### Comparison settings

All runs used **144 structured SMA variants** in Standard mode from
1 September through 30 November 2026 UTC, with **5,200** of 5,304
requested tickers admitted. The [same strategy grid](#what-the-comparison-measures)
used adjusted Massive daily and 15-minute bars, the same source
revisions, warm-up, gap settings, 20 slots, fractional shares, $10,000
per account and zero trading costs. All 144 accounts selected C++ under
Auto on both versions. Three strategy worker processes ran in each
case. V2.4 additionally permits one background Parquet write per active
account, so CPU usage can overlap within each process.

The runs were serial, each in a fresh interpreter, with checkpoint
recovery and profiling disabled for the timed comparison. The first
case for each engine used an empty results directory and the next
confirmed two snapshot hits. Both used the same cached native library.
The timer covers the entire `Research.backtest` call. Source run loading,
grid construction and additional comparisons were outside the timer.
Each row is one observation with normal filesystem caching. Validation
timings vary slightly between runs. V2.4 leaves market preflight unchanged.

### Where V2.3 spent time

The first run used an instrumented copy of V2.3. Extra timers split
the work by ledger and stage. Two accounts per process also ran under
`cProfile`. This was a diagnostic run, so its timings stay separate from
the wall-time comparisons. The numbers below are **summed seconds across
three workers**. Different workers run concurrently.

| Ledger | Building Arrow arrays | Writing Parquet | Reading back | Hashing before and after |
|---|---:|---:|---:|---:|
| Orders | 8.68 | 8.49 | 5.13 | 4.27 |
| Trades | 3.54 | 2.49 | 1.21 | 0.66 |
| Completed trades | 2.86 | 1.24 | 0.58 | 0.38 |
| **Total** | **15.08** | **12.21** | **6.92** | **5.31** |

Recording order details took a further 23.09 worker-seconds. The samples
showed repeated decimal conversions when projecting the same budget,
quantity and fees into orders, trades and completed positions. In this
grid, a budget such as one third of the available cash can have 800
significant digits. Keeping the original values and reusing their exact
display strings avoids formatting or parsing them again.

### What changed

- Portfolio valuation uses the original numerical quantities and amounts.
  Entry and exit records reuse common fields. Exit fees are calculated
  once. Maximum drawdown is evaluated from the lowest equity reached
  after each running peak.
- The writer builds Arrow columns in batches and caches UTC timestamp
  conversions. It preserves the 2,048-row Parquet group limit and 8 MiB
  evidence flush threshold. Large groups can write concurrently with
  subsequent calculations. One account can have only one outstanding
  write, even across different ledgers.
- The verifier checks the file schema and row count before reading data.
  It can read several small groups at a time. Separate hashes of the
  ordered rows and raw Float64 columns keep the checks independent of
  physical group boundaries. Large evidence groups stay separate.

### Remaining costs

A separate cached V2.4 profile recorded **101.36 worker-seconds** in
total. The largest individual stages were Python account simulation and
valuation (18.95 s), foreground writing (18.43 s), signal preparation
(16.91 s) and order recording (15.03 s). Verification took 7.99 s and
signal evidence 7.50 s. The C++ execution call and copying its decisions
took 2.14 s. For the next optimization, the Python reporting and signal
stages have more room for improvement than the native trading loop.

The V2.4 writing timer includes submission and waiting for background
work. Compression can also proceed while another stage is running, so
the change in foreground writing time alone cannot measure CPU savings.
The highest observed worker memory rose from 1.70 GiB in the V2.3
diagnostic run to 1.76 GiB in the V2.4 profile, about 64 MiB more.
Peak memory includes mapped market data. The two profiles used different
instrumentation and snapshot states, so treat this as an observation.

### Verification

Both timed V2.4 reports were reopened against the corresponding V2.3
controls. Rankings, specifications, market inputs, eligibility, metrics,
result metadata, ordered rows, signal evidence, decimal strings and
Float64 bits matched. The **720 Parquet files** per report were
byte-for-byte identical across all four timed runs and both profiles.
Each report occupied about 869.4 MB. Timing and engine diagnostics in
the manifests differ as expected.

An independent scan grouped every saved order by status and reason for
each account. All runs preserved **10,894,199 orders**, **1,396,751
fills** and **9,497,448 rejections**. Of those rejections, 9,432,686
were for a full portfolio and 64,762 for zero reported volume.

A separate test executed 72 seeded synthetic markets in independent
V2.3 and V2.4 interpreters. It varied reporting detail, share precision,
trading costs, allocation modes, late listings, short positions,
risk controls and zero-volume bars, including legacy bracket strategies.
Metrics, metadata, streamed file checksums and serialized equity and
open positions matched across 34,864 orders (15,085 fills and 19,779
rejections).

The [ledger integrity tests](../tests/test_ledger_integrity.py) cover
missing, duplicated or reordered rows, nulls, signed zero, schema
changes, exact decimal scale, timestamp precision and daylight saving
transitions. The [writer tests](../tests/test_ledger_pipeline.py) check
failure propagation, cancellation and ordering. The
[accounting tests](../tests/test_ledger_projection.py) check repeating
budgets and compare drawdown with a division at every close.

The full offline suite passed **3,983 tests** in three groups, with 3,423
core tests, 542 dashboard tests and 18 browser tests. Four opt-in live
provider checks were skipped.

The [measurements and verification results](backtest_v24_results.json)
retain the run identifiers, manifest checksums and profiles. The
benchmark reports were temporary. See the [ledger guide](backtest_performance.md#writing-and-verifying-ledgers)
and [reproduction commands](backtest_performance.md#reproducing-the-benchmark).

## V2.3 native account execution

The cached Standard run fell from **79.76 s to 64.17 s** on the same
machine. That saves **15.59 s** per sweep, a **19.5%** reduction in
wall time (1.24× speedup). Against the published V2.2 time of 78.81 s,
the reduction was 18.6%. With fresh market snapshots the saving was
13.58 s (9.3%). Validation alone still took about 77 s on that first
pass.

| Three months, Standard | Planning | Validation | Execution | Publication | Total |
|---|---:|---:|---:|---:|---:|
| V2.2 building both feeds | 0.98 s | 76.69 s | 65.83 s | 2.26 s | 145.76 s |
| V2.3 building both feeds | 1.00 s | 77.15 s | 51.78 s | 2.26 s | 132.18 s |
| V2.2 reusing both feeds | 1.01 s | 9.84 s | 66.65 s | 2.26 s | 79.76 s |
| V2.3 reusing both feeds | 1.00 s | 9.74 s | 51.18 s | 2.24 s | 64.17 s |

### How the comparison was run

We first profiled a frozen V2.2 checkout with the same fingerprint as
the published V2.2 results. The table uses separate, unprofiled runs of
the same **144 structured SMA strategies** from 1 September through
30 November 2026 UTC. Of 5,304 requested tickers, **5,200** qualified.
The market selection, source revisions, gap policies, adjusted Massive
15-minute and daily feeds, fractional shares, $10,000 starting cash,
20 slots, zero trading costs and three worker processes were fixed.
The [grid definition](#what-the-comparison-measures) is unchanged.

Each timing covers one call to `Research.backtest` in a fresh interpreter
with checkpoint recovery disabled. Runs were serial, with normal filesystem
caching. Both fresh-snapshot measurements used empty output directories.
The V2.3 build included compilation with system g++ 13.3.0. Both reuse
measurements confirmed cache hits on the two feeds. Grid generation,
loading the source run and extra checks against the reference were outside
the timer. Each table row represents one observation. Percentages use
unrounded times.

All 144 V2.3 accounts used C++ in **Auto** mode. The execution stage
includes worker setup, signals, the native trading loop, Python ledger
accounting, writing and verification. It fell by 23.2% on the repeat.
The result applies to this rejection-heavy holding-slot workload.
Callbacks and strategies with other allocation policies still use Python.

### What the profiles show

The initial V2.2 profile identified simulation as the largest individual
cost. The V2.3 profile shows how much of that work remains in Python.
Times below are **summed seconds across workers** for the same 144
accounts. Concurrent workers overlap, so these numbers cannot be added
to wall time. The V2.2 profile built the snapshots and the V2.3 profile
reused them. The table excludes market validation on the main process.

| Work | V2.2 | V2.3 |
|---|---:|---:|
| Python simulation, accounting and valuation | 74.69 s | 32.41 s |
| Native input preparation | — | 1.44 s |
| C++ execution and returning decisions | — | 2.14 s |
| Order records | 30.13 s | 22.00 s |
| Writing ledgers | 32.32 s | 32.14 s |
| Verifying ledgers | 9.09 s | 9.08 s |
| Signal evidence | 8.27 s | 7.86 s |
| Signal preparation | 15.50 s | 16.03 s |
| Calendar and entry schedule | 7.44 s | 7.52 s |
| Alphas and saving other tables | 5.67 s | 5.64 s |
| **Total** | **183.12 s** | **136.27 s** |

Combining Python simulation with native inputs and execution gives
**35.99 worker-seconds**, down 51.8% from 74.69. C++ checks trading
decisions with bounded decimal arithmetic. Python reconstructs the
original ledger using its 800-digit decimal context, including trailing
zeros. Standard also reuses immutable rejection quotes within a worker
and appends them in groups. The wall-time improvement includes both
changes. Peak observed memory for one worker rose from 1.65 to 1.70 GiB.

The 64.17 s repeat came in above the earlier 45–60 s estimate. Order
records, signal evidence, writing and verifying ledgers now consume
**52.2%** of profiled worker time. The remaining Python accounting and
valuation work takes another 23.8%. These are the next areas worth
profiling before extending the C++ loop.

### Correctness and coverage

Both timed V2.3 reports were reopened and checked against the matching
V2.2 controls. All rankings, strategy definitions, result metadata,
signal evidence, metrics, exact decimal strings and Float64 bits matched.
Every one of the **720 Parquet files** per run had the same checksum in
all six runs, including the two profiles. Each report used about 869.4 MB.

An independent scan regrouped the saved orders by status and reason for
each account. All **10,894,199 orders**, **1,396,751 fills** and
**9,497,448 rejections** were preserved. The rejections comprised
9,432,686 attempts with no free holding slot and 64,762 attempts with
zero reported volume.

The [native portfolio tests](../tests/test_native_portfolio.py) cover
long and short trades, fees, slippage, minimum budgets, standing stops,
overnight gaps, delayed exits, late listings and all three report modes.
All 14 passed again with undefined-behavior sanitization enabled. A
separate parity check ran 60 seeded three-session markets with 13 tickers
per market and varying fees, sizing, risk controls and data gaps. The
two paths agreed across 29,765 attempts, 19,305 rejections and 10,460
fills. The [dispatch tests](../tests/test_native_dispatch.py) cover
fallbacks, strict execution, invalid signals, checkpoints and reloading
profiles from sequential and parallel runs.

The offline suite passed **3,956 tests** across three groups, including
3,396 core tests, 542 dashboard tests and 18 browser tests. Four opt-in
live-provider tests were skipped. A separate package build confirmed
that the bundled C++ source and decimal header were present.

The [measurements](backtest_v23_results.json) retain the run identifiers,
manifest checksums, worker profiles and account engine counts. The
benchmark reports were temporary. See the [engine guide](backtest_performance.md#choosing-an-execution-engine)
and [reproduction commands](backtest_performance.md#reproducing-the-benchmark).

## V2.2 Standard order reporting

The 144-strategy Standard run now takes **78.81 seconds** with both feeds
reused. That is **21.20 seconds less** than the fresh V2.1 repeat
(21.2% less time, 1.27× speedup). Against the previously published
V2.1 repeat of 100.22 seconds, the reduction is 21.4%.

| Three months, Standard | Planning | Validation | Execution | Publication | Total |
|---|---:|---:|---:|---:|---:|
| V2.1 building both feeds | 0.99 s | 76.94 s | 86.12 s | 2.26 s | 166.31 s |
| V2.2 building both feeds | 1.00 s | 77.38 s | 66.40 s | 2.26 s | 147.04 s |
| V2.1 reusing both feeds | 1.00 s | 9.87 s | 86.90 s | 2.24 s | 100.00 s |
| V2.2 reusing both feeds | 0.98 s | 9.59 s | 65.96 s | 2.27 s | 78.81 s |

With new snapshots V2.2 saved **19.27 seconds** (11.6%). The largest
change in both comparisons came from execution, which includes worker
setup, signals, account simulation, writing and verifying ledgers. On the
repeat, that stage fell by **24.1%** and accounted for 83.7% of the total.
The benchmark does not time the writer in isolation. Calculations use
unrounded times.

### Workload and comparison

Four fresh Python processes ran the same **144 structured SMA variants**
in Standard mode with three workers. The period was 1 September through
30 November 2026 UTC. The market selection, adjusted Massive 15-minute
and daily bars, warm-up, gap settings, 20 holding slots and other account
settings matched V2.1. Of 5,304 requested tickers, 5,200 qualified.
The [grid definition](#what-the-comparison-measures) stays fixed across
the tests. No five-year run or live data request was involved.

For each version, the first run built both market snapshots in an empty
results directory. The second reused both snapshots. The V2.1 control
used a frozen copy of the pre-V2.2 code with the same engine fingerprint
as the earlier published results. Runs were timed serially on the same
machine, with profiling and account recovery disabled. The timer covered
the full backtest call. Source selection from the saved run, grid creation
and additional comparisons took place outside it. Each cell represents one
observation with normal file caching.

### Why the workload benefits

Every run recorded **10,894,199 attempts**. Of these, **9,432,686** were
rejected for lack of an available holding slot and **64,762** for zero
reported volume. All **9,497,448 rejections** (87.18% of orders) remain
individually searchable. There were **1,396,751 fills**.

Once an open runs out of slots, the writer can share the clock and exact
cash fields for those rejected entries. It reads a single opening price
per candidate, then expands the group in order before Parquet verification.
There is little opportunity for this optimization when the portfolio has
spare capacity. The timings apply to this rejection-heavy grid.

### Verification

The script reopened each V2.2 report and compared it with the matching
V2.1 run. Rankings, specifications, market inputs, eligibility, metrics,
order totals and all saved account metadata matched. The comparison
checked ordered rows, retained evidence, exact decimal strings and Float64
bits in orders, trades, completed trades, open positions and equity.

An independent pass reopened all four reports and checked the file
checksums. All **720 Parquet files** in each report were byte-for-byte
identical across versions. Counts grouped by reason from the saved order
rows agreed with the account summaries. File size was unchanged at about
**869.4 MB** per report. The two market snapshots occupied an additional
649.4 MB per results directory.

The new tests cover fractional and whole shares, daily and intraday clocks,
late listings, simultaneous exits and entries, short positions, zero-volume
retries, live callbacks, exact price formatting, splitting one open across
row groups and detecting a damaged saved price.

A separate check compared the two engines on 32 seeded synthetic markets
of ten tickers across two sessions. It varied one to four slots, late
starts, short and long entries, stops, targets, zero volume and share
precision with fees and slippage. Across 10,401 attempts (9,642 rejections
and 759 fills), metrics, metadata, table schemas, ordered rows and raw
Float64 bits matched.

The full offline suite passed **3,913 tests** in three groups, with 3,353
core tests, 542 non-browser dashboard tests and 18 browser tests. Four
opt-in live provider checks were skipped. The focused
[Standard rejection tests](../tests/test_standard_rejections.py) cover
both direct engine calls and saved reports. The benchmark directories were
temporary. The JSON file retains run identifiers, manifest checksums and
measurements for each case.

See the [measurements and verification results](backtest_v22_results.json),
[Standard reporting behavior](backtest_performance.md#standard-reports-with-holding-slots)
and [benchmark commands](backtest_performance.md#reproducing-the-benchmark).

## V2.1 market snapshots

The 144-strategy Standard run took **100.22 seconds** with both feeds
reused. That saved **68.74 seconds per repeat** against a fresh V1 run
(40.7% less time, 1.69× speedup). Against V1's previously recorded
164.60 seconds, the same repeat saved 39.1% (1.64×).

| Three months, Standard | Planning | Validation | Execution | Publication | Total |
|---|---:|---:|---:|---:|---:|
| V1 recorded | 1.00 s | 75.38 s | 85.94 s | 2.28 s | 164.60 s |
| V1 fresh control | 1.00 s | 78.78 s | 86.91 s | 2.28 s | 168.96 s |
| V2.1 building both feeds | 0.98 s | 83.12 s | 87.15 s | 2.26 s | 173.51 s |
| V2.1 reusing both feeds | 1.00 s | 9.91 s | 87.06 s | 2.25 s | 100.22 s |

Building the snapshots cost 4.55 extra seconds compared with fresh V1.
The first repeat more than recovered the difference. One build and one
repeat took 273.72 seconds, an estimated 64.20 seconds less than two
runs at the fresh V1 time. Workloads that continually change both input
windows may see only the build cost.

On reuse, validation time fell by 87.4% versus fresh V1. Execution still
took about 87 seconds, now 86.9% of the total. This stage includes worker
setup, signals, account simulation and writing report tables. The timing
does not isolate any one of those costs.

### What stayed fixed

All cases used **Standard** and the same structured 144-account SMA grid
as V1, with three worker processes, 5,304 requested tickers and 5,200 eligible.
Dates were 1 September through 30 November 2026 UTC, with 1 December
excluded. The inputs were adjusted Massive 15-minute and daily bars,
including the same warm-up and gap settings. The saved source run supplied
the data selection. The strategies came from the reproducible grid described
below. No five-year run was needed for V2.1.

The fresh V1 control used a copy of the pre-V2.1 working tree. Its engine
fingerprint matched the earlier V1 benchmark, `362d451489f5`. The two
V2.1 cases used `caa14f88f129` in separate interpreters with the same
results directory, first empty and then containing both snapshots. The
timed calls ran serially. Recovery and profiling were off. All accounts
started from scratch. Source-run loading, grid construction and the
subsequent correctness check were outside the timer.

### Upgrade cost and disk use

On the initial development pass, the storage code change invalidated
older per-file validation receipts. Validation took 116.56 seconds and the
whole pass 206.97 seconds. That pass used an earlier cache format and also
matched all 144 V1 accounts. The table uses the final build after the storage
receipts had been regenerated. Ordinary coverage receipts also depend on
the validation code and may need refreshing. A snapshot build measures
all validation and cache work together. These observations are single runs
on this workstation with normal filesystem caching.

The final reusable files took **649.4 MB** of additional storage, 595.1 MB
for 15-minute data and 54.3 MB for daily data. Each saved Standard report
used approximately 869.4 MB. The snapshot directory stays separate from
the reports and temporary worker files.

### Correctness

Both final runs passed the comparison against the same fresh V1 reference.
Every account retained the same strategy specification, market inputs,
eligibility, warnings, metrics, rejection breakdown and valuation details.
The verifier compared all rows in the order, trade, equity, completed-trade
and open-position tables, including retained signal evidence and the exact
bits of Float64 values. Each run produced **10,894,199 attempts,
9,497,448 rejections (87.18%) and 1,396,751 fills**. All three used
24 shared rules with 552 reuses.

After reopening the three reports, the rankings matched exactly. All
**720 Parquet files** in each V2.1 report had the same verified SHA-256
checksums as their V1 equivalents. The only differences in the manifests
were the run ID, creation time, engine fingerprint and snapshot diagnostics.

The full offline suite (`./venv/bin/python -m pytest -q --run-browser`)
passed 3,904 tests on the first complete run and skipped four opt-in live
provider checks. One browser test, `test_windowed_chart_browser_navigation`,
reported that Chrome's inspected target navigated or closed. It passed
without changes in isolation, with all five tests in its file, and again
using pytest's last-failed selection. All 3,905 offline cases therefore
passed across the run and retries. The suite includes 17 snapshot
integration cases and 10 bulk source verification cases.

See the [machine-readable results](backtest_v21_results.json) and
[reproduction instructions](backtest_performance.md#reproducing-the-benchmark).

## V1 measurements

### Recommended settings

For quick checks, use **12 accounts, 100 requested tickers and three months**
of data. The structured run took 7.72 seconds. Use the same dates with all
144 accounts and 5,304 requested tickers to measure scaling. This keeps the
universe and competition for slots realistic while bounding the test period.

For a sweep that needs individual rejected orders, choose **Standard**.
The three-month, 144-account run took 2m 45s with Standard and 3m 30s with
Full audit. Use Full audit when you need the exact signal trace of a
rejection. Use Research when counts and reasons will suffice.

### What the comparison measures

The starting point is commit `b5b071d`. V1 keeps the Python engine and
introduces structured market rules, reuse across accounts, reporting choices
and optional profiling. Both versions use the same execution model. See
[how to run the benchmarks](backtest_performance.md#reproducing-the-benchmark)
and the [measurements in CSV format](backtest_benchmarks.csv).

A saved 144-account run supplied the market selection and execution settings.
Its manifest contains source fingerprints but cannot recreate the callbacks.
These tests use the same requested universe and data settings with a
reproducible grid based on the existing SMA strategies. The results describe
this grid.
Strategies with fewer shared signals, different rejection rates or substantial
position-dependent Python code can have different runtimes.

The 12 variants require positive 20-session momentum and a daily close above
a 20- or 50-session SMA. A 15-minute close crossing above a 10-, 20- or
50-bar SMA triggers a buy. A close below that average triggers a sell.
The holding limit is three or five sessions. The 144-account grid also varies
stop losses (off, 2%, 5%) and profit targets (off, 3%, 6%, 9%).
The structured example and callback reference use the same conditions.

### Three months, 12 accounts

From 1 September through 30 November 2026 UTC, 5,200 of 5,304 requested
tickers qualified for all variants. All full-audit runs produced the same
903,793 order attempts, 801,821 rejections and 101,972 fills.

| Engine and rules | Validation | Execution | End to end | Time saved |
|---|---:|---:|---:|---:|
| Original callbacks | 91.5 s | 51.2 s | 143.5 s | — |
| V1, unchanged callbacks | 82.2 s | 41.8 s | 124.8 s | 13.1% |
| V1, structured | 74.9 s | 20.9 s | 96.6 s | 32.7% |

The execution stage alone was about 2.45 times as fast with the structured
rules. Validation accounted for 78% of the structured wall time. This limits
the overall gain for a small comparison. On the first 100 requested tickers,
98 qualified. The original and structured runs took 12.18 s and 7.72 s with
the same 22,099 attempts and 517 rejections.

### Three months, 144 accounts

The larger grid used the same 5,200 eligible tickers and dates. Every mode
counted **10,894,199 attempts** with **9,497,448 rejections** (87.18%).
The remaining 1,396,751 attempts filled. The structured comparison evaluated
24 distinct shared rules and reused them 552 times. The packed rule cache
used 27.7 MB.

| Rules and report detail | Validation | Execution | End to end | Speedup | Saved size |
|---|---:|---:|---:|---:|---:|
| Original callbacks, Full audit | 84.6 s | 474.1 s | 562.4 s | 1.00× | 1,421 MB |
| V1 structured, Full audit, signal sharing off | 75.2 s | 207.9 s | 286.4 s | 1.96× | 1,612 MB |
| V1 structured, Full audit | 75.2 s | 132.0 s | 210.5 s | 2.67× | 1,612 MB |
| V1 structured, Standard | 75.4 s | 85.9 s | 164.6 s | 3.42× | 869 MB |
| V1 structured, Research | 75.3 s | 49.6 s | 128.2 s | 4.39× | 490 MB |

The two structured Full audit cases both shared indicators and each
computed 50,970 shared ticker series. Reusing the market rules cut
end-to-end time by 26.5% and execution time by 36.5%. The complete
order and trade evidence also matched between those cases.

Full audit kept every attempt and decision trace. The structured traces
made the saved run about 13% larger than the original. Standard saved
about 46% of the space compared with structured Full audit and kept every
rejected order searchable. Research preserved the rejection breakdown and
all financial results but omitted the 9.5 million rejected rows. The order
table in that run contains 1,396,751 rows. Use the saved metrics to measure
the rejection rate. The speedups for Standard and Research include the
benefit of saving less detail. Sizes use decimal MB.

### January 2022 through December 2026

This supplemental 12-account check covers 1 January 2022 up to, but excluding, 20 December
2026 UTC. On this interval, 5,269 tickers qualified. Validation determines
the eligible universe independently for each date range. The interrupted
144-account long-window trial is excluded from all measurements.

With 12 accounts, the original callbacks took 22m 06s and V1 structured
rules took 8m 46s, both at Full audit detail. Execution took 1,106.0 s and
320.3 s respectively. The original run overlapped some offline testing, so
this is an indicative timing. The exact comparisons covered 19,403,949 order
attempts, 17,506,042 rejections, 1,897,907 fills and 376,248 equity rows.

### Where the time went

In a separate profiled 12-account structured run over the three-month
period, validation took 75.1 s and execution took 21.4 s. Across the three
workers, signal evidence took 18.0 worker-seconds, account simulation 10.1,
signal preparation 7.3 and alpha calculation and retrieval 3.5. Worker
times overlap. These measurements explain why the report setting matters
on a rejection-heavy grid. They also show that speeding up account
arithmetic alone would leave the validation and reporting work in place.

### Test conditions

- The machine had an AMD Ryzen 7 9800X3D, eight physical cores and about
  30 GiB of RAM. The environment used Python 3.12.3, Polars 1.44.1,
  NumPy 2.5.2, PyArrow 25.0.1, TA-Lib 0.8.2 and loky 3.7.0.
  Both engines used three worker processes and enabled
  indicator sharing. V1 enabled signal sharing except in the explicit
  control case.
- The inputs were local adjusted Massive 15-minute and daily bars with
  regular XNYS sessions. The data settings allowed skipping problematic
  tickers, starting after missing prefixes, trading during valid stretches
  and filling verified isolated intraday gaps. The as-of time was
  24 December 2026 at 12:47:25.769501 UTC.
- Each independent account started with $10,000, 20 holding slots,
  fractional shares and zero commissions and slippage. Those are the
  benchmark settings. The automated tests also exercise trading costs,
  short positions, zero-volume bars and delayed entry.
- Each case used a fresh interpreter, a new output directory and disabled
  checkpoint recovery. End-to-end wall time includes planning, validation,
  worker setup, simulation, Parquet writing, verification, publication
  and returning the saved result. Execution runs from the preparation
  progress event to the saving event. The other columns omit planning
  and final publication. Timing instrumentation inside the engine was
  disabled for the main comparisons.
- Timings are observations on this workstation. Filesystem caches and
  normal validation receipts were retained. No cache was force-cleared.
  The original 12-account three-month run took 175.1 s on the first pass.
  The table uses the faster 143.5 s repeat to reduce the effect of warming
  those caches. Small differences in validation time can occur even when
  only the report settings change.

### Correctness checks

- Each candidate was checked against its reference account by account.
  The checks compared market revisions, eligibility, settings, metrics,
  order counts and reasons, ordered fills, completed trades, open positions
  and every equity row. They compared decimal strings and the exact bits of
  Float64 columns. Callback and structured trace JSON identify different
  operations, so cross-API comparisons excluded that field.
- Unchanged callbacks on the two engines produced identical evidence on
  the 12-account grid. Sharing on and off also produced identical structured
  traces. The 144-account Standard and Research reports were reopened and
  verified against Full audit, including retained traces, omitted rows and
  null evidence where expected.
- A separate check used 30 seeded synthetic markets, each with eight
  tickers, three timeframes, short and long positions, costs, gaps,
  zero-volume bars and staggered admission. Across 10,171 reference
  attempts, callback and structured accounts agreed in every report mode.
  An additional [capacity test](../tests/test_report_modes.py) made 509
  attempts with a single slot. The engine counted all 508 rejections even
  when it skipped materializing those rejected bars.
- The full offline suite ran with `./venv/bin/python -m pytest -q --run-browser`.
  All 3,876 tests passed, including 18 browser cases. Four live-provider
  checks were skipped. The suite emitted existing exchange calendar
  deprecation warnings and price adjustment warnings from test fixtures.
