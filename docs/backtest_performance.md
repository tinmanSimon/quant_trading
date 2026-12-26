# Backtest performance

See the [entry policy benchmarks and one-slot stress test](backtest_benchmark_results.md#entry-policy-stabilization),
[custom alpha comparison](backtest_benchmark_results.md#strict-custom-alpha-windows),
[V2.4 ledger comparison](backtest_benchmark_results.md#v24-ledger-performance),
[V2.3 native comparison](backtest_benchmark_results.md#v23-native-account-execution),
[V2.2 Standard comparison](backtest_benchmark_results.md#v22-standard-order-reporting),
[V2.1 market snapshots](backtest_benchmark_results.md#v21-market-snapshots)
and [V1 benchmark results](backtest_benchmark_results.md#three-months-144-accounts)
for timings, output sizes and equivalence checks.

## Running a large comparison

For a first sweep, choose **Backtest → Compare strategies** and pair
[structured_strategies.py](../examples/structured_strategies.py) with
[alphas.py](../examples/alphas.py). Select all 12 strategies. These use daily
momentum and trend screens, a 15-minute crossover, a sell below the moving
average, and a three- or five-session holding limit.

Leave **Share indicator calculations** and **Share market signals** enabled
for deterministic calculations. Keep **Report detail** at **Full audit** if
you want to inspect why a particular rejected order was attempted. Select
**Standard** when you need the rejected orders but only need traces for
executed orders. For a screening run where reason totals suffice, select
**Research**. Enable **Profile performance** to inspect **Backtest
performance** on a result, including after reopening it.

In Python, supply your existing data selection and execution settings in
`query`. The chosen data must cover both feeds and their warm-up periods.

```python
from research import Research, load_files

files = load_files("examples/alphas.py", "examples/structured_strategies.py")
strategies = [files.resolve(key) for key in files.strategies]
run = Research("data", "runs").backtest(
    **query, strategies=strategies, workers=3, execution_engine="auto",
    allocation_mode="holding_slots", initial_available_holdings=20,
    share_alphas=True, share_signals=True, report_mode="standard", profile=True,
)
print(run.manifest["batch_execution"])
print(run.manifest["snapshot_cache"])
print(run.manifest["profile"])
top = run.comparison["result_index"][0]
print(run.manifest["strategy_runs"][top]["account_profile"])
print(run.manifest["strategy_runs"][top]["execution_engine_used"])
print(run.results[top].metadata["order_rejections"])
```

The same controls work with the CLI.

```bash
quant-research backtest --tickers AAPL MSFT NVDA --provider massive \
  --start 2026-09-01 --end 2026-12-01 \
  --alpha-file examples/alphas.py --strategy-file examples/structured_strategies.py \
  --all-strategies --workers 3 --report-mode standard --profile \
  --allocation-mode holding_slots --holding-slots 20 --execution-engine auto
```

Add the appropriate layer, adjustment and pipeline options for your data.
Use `--no-share-signals` to isolate the effect of market rule reuse. Use
`--workers 1 --no-share-alphas --no-resume` for a fresh sequential reference.
The Python equivalents are `share_signals=False` and
`workers=1, share_alphas=False, resume=False`.

## Choosing an execution engine

The dashboard, Python `execution_engine` argument and CLI `--execution-engine`
use the same three choices.

| Choice | Behavior |
|---|---|
| `auto` (default) | Use C++ for eligible accounts and fall back to Python independently for each remaining account. |
| `python` | Always run the Python reference loop. Skip native loading and compilation. |
| `native` | Require C++ for every account. Stop with an error if any account cannot run natively. |

Use **holding slots** and structured market signals to enable C++. This
includes [ranking by one alpha](factor_backtesting.md#rank-by-one-alpha).
The ranked path reads scores for the packed entry signals on the existing
market clock. The account filters out held and blocked names, sorts by
score and ticker, then applies the shortlist and fill limits. Only this
path allocates score and decision buffers. If the combined sparse buffers
would exceed 64 MiB per account, Auto uses Python before placing any orders.
The native engine limit also applies to Research mode.

The allocation setting changes position sizing, so preserve your intended
trading rules when choosing an engine. Custom entry policies, live Python callbacks, legacy bracket
hooks, custom portfolios, factor targets, `per_entry` and `fixed_tenth`
continue to run in Python under Auto. The initial portfolio, cash,
positions, risk policy and pending orders are private to each strategy.

On Linux the first eligible call compiles the bundled sources using the
system `g++` with C++17, floating-point `to_chars` and 128-bit integer
support. No network access or Python development headers are needed.
Workers share the compiled library in the private, disposable directory
`/tmp/quant-trading-native-<uid>`. Its key includes the sources, headers,
compiler identity, architecture, flags and ABI. Builds use a directory lock
and atomic publication. Source changes affect engine and checkpoint
identities. The library never comes from a saved backtest or a strategy.
Machines with a missing compiler or a non-executable cache use Python in
Auto mode. Opening saved reports requires no compilation.

Python prepares the price feeds, alphas and signal grid. The C++ loop
processes the account in time order. It settles exits before entries,
applies strict risk thresholds, retries eligible zero-volume exits, sizes
whole or fractional trades, reserves short collateral, and accounts for
rounded fees and slippage. It returns the ordered decisions to Python.
Python values the account, reconstructs the exact ledger with its original
decimal scales, retains evidence according to report detail, and verifies
the saved tables. This keeps the report format and reconciliation checks
common to both engines.

Trading decisions use checked decimal arithmetic with at most 38 coefficient
digits, a maximum scale of 38 and signed 64-bit share increments. The
native path limits private input copies to 64 MiB per grid, and each
account to 1,048,576 ordinary orders and 8,388,608 capacity rejections.
On unsupported inputs, overflow or an exceeded limit, Auto switches to
Python before writing any orders. Invalid strategies and unexpected
execution errors still fail. The manifest records `execution_engine` for
the request, `execution_engine_used` for each account and `engine_fallback`
when Auto needed Python. Single-account diagnostics are at the top level.
For comparisons, inspect `strategy_runs` in selection order.

With profiling enabled, `native_inputs` measures the array and clock
preparation, `native_execution` measures the C++ call and copying the
decision stream, and `simulation` includes the remaining Python accounting
and valuation work. Signal preparation, evidence, order records, writing
and verification have separate timers. Summed worker times overlap across
processes. Use unprofiled wall time to compare end-to-end performance.

## What can be reused

1. **Market data**. Backtests can reuse verified price feeds between runs.
   Preflight verifies each file and its raw parents. It can reuse an identical
   built-in adjustment recipe and calendar across tickers and feeds.
   Exchange sessions use actual UTC opens and closes, including early closes.
2. **Alphas**. The batch shares matching series by ticker, source window,
   implementation, version, settings and upstream alpha identities. Raw price
   fields can be read directly with unavailable bars masked. For a gappy
   simple moving average the engine validates the input once and starts a
   fresh TA-Lib calculation on each usable stretch. A valuation placeholder
   never enters a rolling calculation.
3. **Market rules**. [Structured file strategies](factor_backtesting.md#express-market-rules-directly)
   and declarative signal graphs can reuse a condition when the timeframes,
   lookbacks, prerequisites, inputs and rule semantics match. A cross-sectional
   rank is computed for the entire eligible universe, including tie handling.
   A later entrant waits for a new screen. A different threshold or warm-up
   may prevent reuse even for the same ticker and dates.
4. **Account simulation**. Each variant still evaluates its stops, holding
   periods, cash, capacity and exits separately. At a shared open, exits
   settle first. A full holding-slot portfolio rejects further eligible
   entries with `no_available_holdings`, even when it has cash. Research
   detail can count that rejection without constructing a fill or reading
   the candidate's open price.

Python callbacks can still inspect live positions and cash. They run for
each eligible decision and share only their deterministic indicator inputs.
Use them when a market expression cannot describe the rule. Structured
rules may evaluate an exit indicator for a symbol that never becomes a
holding. If a custom calculation is expensive and rarely reached, measure
both approaches with the same report detail and universe. Custom portfolio
hooks still own their execution. For their eager results the engine applies
report retention after simulation, so any time spent creating their original
ledgers is still incurred. Portfolio ranking and target tables are retained
in all modes.

The rule cache is private to one comparison. It stores availability and pass
bits plus scores and ranks where needed. Its shared allocation is bounded at
512 MiB. Frequently reused rules have priority. Other rules are evaluated
privately. A worker can keep its most recent fully shared graph and packed
entry schedule while consecutive accounts use the identical definition.
On repeated use it can keep up to about 64 MiB of structured market evidence.
This memory is separate from the shared market and alpha arrays. All order
statuses, position state and financial values stay local to the account.

## Reusing market snapshots

Leave **Reuse market snapshots** enabled when changing rules or trading
settings against the same history. The first successful validation of each
eligible feed saves its prepared bars and gap masks. Later backtests can
read those Arrow files in a fresh Python process. The engine rebuilds the
common universe, strategy windows and readiness for each request. Positions,
signals, order decisions and results are computed for the current run.

- Use the same data and results directories between runs. A longer warm-up
  for just one feed can let the other feeds hit. Switching report detail,
  worker count, stops or targets alone leaves the feed key unchanged.
- Matching requires the same ordered ticker request, provider, layer,
  pipeline, execution or signal role, window, calendar grid, gap and skip
  policies, research mode, code and relevant package versions. The effective
  cutoff is the earlier of the feed end and `as_of`. Each run checks that
  `as_of` is valid and records its actual value, including on a hit.
- Each hit requires a current active selection, including empty selections
  and symbols excluded for short histories. The store resolves pinned raw
  parents by ID, including archived parents. It checks metadata, recipes,
  schemas and fresh SHA-256 file checksums. It groups up to 512 symbols per
  store lock and uses up to four file verification threads. This avoids
  repeatedly decoding the Parquet bars and running the same coverage work.
- Cache artifacts have their own checksums. Damage or a source mismatch
  falls back to normal validation and the configured skip or abort policy.
  Feeds with validation errors and custom processors bypass publication.
  The standalone `Research.preflight` check always uses ordinary validation.
- Set `reuse_snapshot=False`, uncheck **Reuse market snapshots** or use
  `--no-snapshot-cache` to skip both reads and writes. Existing copies stay
  on disk. Checkpoint recovery and indicator and signal sharing have their
  own switches. Use `resume=False` to measure a complete simulation.

Inspect `run.manifest["snapshot_cache"]` or the CLI's `--profile` output.
The `enabled` flag records the setting. Each entry under `feeds` gives
`bytes` and a status. `hit` means reuse succeeded, `built` means a fresh
feed was saved, `bypassed` means the feed or storage was ineligible and
`unavailable` means the cache could not be used or written. Older saved
runs can lack this field.

### Storage and removal

The private directory `<runs_dir>/.market-snapshots/` holds **price and
volume data**, availability and observation masks when needed, and JSON
provenance. Treat it as sensitive local market data. It retains the latest
published entry per timeframe up to 2 GiB each. A new build needs space for
the previous entry, staging files, worker inputs and saved tables. Readers
map files read-only. Publication replaces a complete feed under a local
lock. Existing readers can finish on the earlier files.

When backtests are idle, the whole cache directory can be removed without
affecting saved runs or account checkpoints. Do this in each results root
to remove retained copies after deleting market data. Source deletion
prevents future hits against those files but does not erase the cached bytes.
An interrupted build can leave a private staging directory there.

## Reading saved reports

| Saved information | Full audit (`full`) | Standard (`standard`) | Research (`research`) |
|---|---|---|---|
| All attempt counts, rejection rates and reasons | Yes | Yes | Yes |
| Rejected order rows including symbol and timestamp | Yes | Yes | No |
| Signal evidence for rejected orders | When available | No | No |
| Signal evidence for executed orders and trades | When available | When available | No |
| Fills, trades, open positions, equity and financial metrics | Yes | Yes | Yes |

Full audit remains the default. The report setting is recorded in the
manifest, result metadata and summary CSV. Existing runs without a setting
are read as full audits. A ZIP contains the selected detail level.
`report_mode` is separate from the price-basis setting `research_mode`.

Use `result.metrics["order_count"]`, `result.metrics["rejected_order_count"]`
and `result.metrics["order_rejection_rate"]` for all three modes. A rate is
a fraction, or `None` if there were no attempts. In Research mode the row
count of the saved orders table excludes rejections. To inspect one of those
orders later, repeat the comparison with Full audit or Standard and the same
source revisions. Keep the same strategy set when validating parity because
removing a variant can change the common eligible universe. See also
[inspecting rejected orders](factor_backtesting.md#inspect-rejected-orders).

For [entry policies](factor_backtesting.md#inspect-entry-decisions), every
mode counts candidates that were skipped before submission. Only Standard
and Full audit stream a separate `entry_decisions` table. Full audit also
records the account snapshot and alpha inputs at the decision close.
The dashboard opens that table on demand and projects out the input
columns until you select **Show decision inputs**.

### Standard reports with holding slots

Since V2.2 the engine batches capacity rejections for signal strategies using
`report_mode="standard"` and `allocation_mode="holding_slots"`. It works
with file callbacks and structured rules. No migration or additional
switch is needed. The saved columns and report readers stay the same.

At each open the engine settles exits, checks signal eligibility and
processes entries in ticker order. After the last slot fills, further
eligible entries at that open share the same cash balance and decision
clock. The writer records those fields once per group. It reads only the
opening price for each rejected candidate, retaining the symbol, direction,
side and exact price. A late listing uses its own local bar index.

The writer expands these rows in order into Arrow columns before hashing,
saving and checking the Parquet round trip. A group can split within one
open. The 2,048-row streaming limit counts individual orders. Rejected
rows keep their normal zero sizes and null fields. This saves CPU time
while retaining the full Standard ledger, so expect similar file sizes.

Full audit continues to collect each decision trace. Research counts
capacity rejections without reading their opening prices. Rejections for
other reasons, including zero-volume exits that can retry, keep their
existing handling. Expect smaller gains when capacity rejections are rare,
or for account types without the shared signal calendar.

### Writing and verifying ledgers

V2.4 keeps the report settings, column types and order of events unchanged.
Both execution engines use the same reporting code. A position retains its
original quantities, prices, fees and collateral for calculations. The order,
trade and position records can reuse previously formatted values, including
trailing zeros on repeating entry budgets. The ledger still reconciles
realized and unrealized profit with final equity. For maximum drawdown,
the engine tracks the lowest equity reached since the current peak. It
calculates the percentage when a new peak arrives and at the end of the
run. This also covers periods when equity falls below zero.

The writer builds typed Arrow columns directly from the records. It
caches up to 8,192 UTC timestamps as integer microseconds. Local times
go directly to Arrow so the repeated hour at the end of daylight saving
time stays unambiguous. A record group flushes at 2,048 rows or when its
signal evidence reaches 8 MiB. Groups of at least 1,024 records can write
in the background while the simulation continues. Each active account
has at most one such write in progress across its ledgers. The next write
waits for the previous one. Small groups and prebuilt factor panels use
the synchronous writer.

All writes finish before the account checkpoint is committed. A write
error fails the account. Cancellation waits for the active write before
closing the file and discarding the incomplete account. Previously
completed checkpoints remain available under the usual resume settings.

Verification reopens every streamed file, checks the schema and row count,
then compares hashes of ordered rows and each Float64 column's raw bits.
This catches changed nulls, exact strings, row order and signed zeros.
The read batch can combine up to four groups, with an 8 MiB sizing target
based on the largest uncompressed Arrow group. Large evidence groups
and factor panels are checked one group at a time. Independent file
checksums still protect saved reports and resumed checkpoints.

## Understanding the timings

Profiling is optional and adds per-stage timing overhead. Use a fresh run
with `resume=False` for performance measurements. A resumed comparison can
include account timings from its earlier attempt. The requested engine,
report detail, profiling and sharing settings are part of checkpoint
compatibility.

- `manifest["profile"]` reports planning, validation and execution wall
  seconds through the start of final publication. Execution includes worker
  startup, shared data setup, scheduling and account checkpoints. Time the
  entire `backtest()` call to include final publication and opening the result.
- `account_profile` is in the manifest for a single account and in each
  `strategy_runs` entry for a comparison. The `seconds` mapping includes
  only stages used. Within the simulation, nested operations are charged to
  one stage. Worker times can overlap, so their sum can exceed elapsed time.
- `peak_rss_bytes` is the high-water mark of the main process or worker
  process when sampled. It includes earlier work and resident shared pages.
  Summing worker peaks double counts memory.
- `batch_execution` reports the number of workers and the backend used.
  `alpha_hits` and `alpha_misses` count series accesses. When rules are
  shared, `shared_signals`, `signal_hits`, `signal_misses` and
  `signal_cache_bytes` describe the shared rules. One rule evaluation
  covers the entire universe. Reusing the prepared graph avoids some alpha
  lookups entirely, so a lower alpha hit count can accompany a faster run.

| Worker stage | Work included |
|---|---|
| `signal_preparation` | Clocks, eligibility, market rule evaluation and reuse |
| `alphas` | Indicator computation, cache reads and lock waits |
| `schedule` | Signal execution grid and entry candidates |
| `native_inputs` | Preparing or reusing the array views and preparing the session clock |
| `native_execution` | Running the C++ account loop and copying the resulting orders |
| `callbacks` | Live decision logic, including assembling the account view |
| `simulation` | Remaining work such as fills, risk, account valuation and metrics |
| `signal_evidence` | Producing or retrieving order decision traces |
| `order_records` | Building order and trade records, including rejection handling |
| `write_ledger` | Foreground time building Arrow groups, hashing rows, starting writes, waiting for outstanding writes and closing writers |
| `verify_ledger` | Reopening Parquet files and checking schema, row count and logical content |
| `save_tables` | Saving remaining tables, syncing files and recording their checksums |

Background compression can overlap other work. For a queued write, the
foreground timer includes only the time spent submitting and waiting for
that write. Compare end-to-end wall time when evaluating the writer.

## Reproducing the benchmark

[scripts/benchmark_backtest.py](../scripts/benchmark_backtest.py) reads
the universe, date bounds, provider, price basis, pipelines and gap settings
from an existing verified local run. It generates an SMA grid in a temporary
directory using the repository's example alphas. It does not import the
source run's strategy files or fetch data. The local catalog needs both 15m
and 1d data. The script revalidates the current market data and checks active
revision identities when `--check` is supplied.

For the [entry policy benchmark](backtest_benchmark_results.md#entry-policy-stabilization),
add `--entry-policy` for a Python callback or `--rank-entries` for built-in
ranking. Both use descending daily momentum and allow up to five successful
entries per decision. For built-in ranking, compare `--execution-engine python`
with `--execution-engine native` using the same structured rules. The output includes candidate
and skip counts and bytes used for decision tables. For a parity check,
use a reference created with the same policy. The script compares the
summary in every mode and the retained decision columns in Standard and
Full audit.

To repeat the [one-slot stress test](backtest_benchmark_results.md#one-slot-stress-test)
without market files, run the following command once per revision. Point
`PYTHONPATH` at that revision's source directory. The script prepares the
same 128 synthetic tickers outside the timed loop and checks order and
rejection counts on every run.

```bash
POLARS_MAX_THREADS=1 PYTHONPATH=src ./venv/bin/python scripts/benchmark_entry_contention.py
```

Use a new interpreter for each case. In the following Bash commands set
`SOURCE_RUN` to a saved run ID and replace the example dates as appropriate.
`BASE` holds the original Python package, leaving the working tree unchanged.

```bash
BASE=$(mktemp -d)
git archive b5b071d src | tar -x -C "$BASE"
common=(--source-run "$SOURCE_RUN" --start 2026-09-01 --end 2026-12-01
        --accounts 12 --limit 100 --workers 3 --output-dir runs/benchmarks)
PYTHONPATH="$BASE/src" ./venv/bin/python scripts/benchmark_backtest.py "${common[@]}" --case callbacks
```

Set `REFERENCE` to the baseline's printed run directory. The script prints
a JSON summary before the optional verification. Check the exit code and
the final verification line.

```bash
for variant in callbacks structured unshared standard research
do
  PYTHONPATH=src ./venv/bin/python scripts/benchmark_backtest.py "${common[@]}" \
    --case "$variant" --check "$REFERENCE" || break
done
```

The example starts with the small check. To measure scaling on the same
dates, change `--accounts 12` to `--accounts 144`, remove `--limit 100` and
create a matching baseline. Omitting both dates uses the entire source
interval and can take hours. Add `--profile` to a V1 run for
account diagnostics. The `unshared` case uses structured rules with signal
sharing disabled and indicator sharing enabled. The `standard` and
`research` cases use shared structured rules. Each invocation saves a fresh
run to the output directory. Plan enough free disk for the results and the
temporary market snapshot.

The timer starts just before `Research.backtest` and stops on return.
Source run loading, grid generation and comparison checks are outside the
timer. Verification checks account identity, coverage, metrics, rejection
totals and the order, trade, equity, completed-trade and open-position
tables. It compares exact values and Float64 bits, including signed zeros.
Callback traces identify Python functions while structured traces identify
the operators. Cross-API checks exclude this JSON field. Use the structured
Full audit directory as the reference to compare retained evidence across
report modes or to verify a run with sharing disabled.

To compare V2.2 with V2.1, run the following loop first from the V2.1
checkout with the `--check` option omitted. Use the same data directory
and source run for both engines. Keep the two printed run directories
as `V21_BUILD` and `V21_REUSE` respectively. In the V2.2 checkout, start
with a new output directory and use it for both passes. To reproduce the
earlier V2.1 comparison, use V1 Standard as the reference instead.

```bash
output=$(mktemp -d)
for reference in "$V21_BUILD" "$V21_REUSE"
do
  PYTHONPATH=src ./venv/bin/python scripts/benchmark_backtest.py \
    --source-run "$SOURCE_RUN" --start 2026-09-01 --end 2026-12-01 \
    --case standard --accounts 144 --workers 3 --output-dir "$output" \
    --check "$reference" || break
done
```

Confirm both feeds report `built` and then `hit`. The script disables
checkpoint recovery and prints rejection counts by reason. With
`--check`, it reopens the reports after timing. Standard comparisons
check rankings, complete result metadata and all retained evidence. They
also report how many Parquet files have identical checksums.
To measure the effect of market snapshots alone, run the installed version
with `--no-snapshot-cache` and without `--check`, then use that directory
as the reference for repeat runs of the same version.

For the V2.3 comparison, substitute the two V2.2 Standard directories as
references in the loop above. Leave `--execution-engine auto` at its default
and check that the JSON reports `"engines_used": {"native": 144}` with no
fallbacks. To check both paths in one checkout, run the loop first with
`--execution-engine python` and no `--check`. Use the printed report
directories for a second loop with `--execution-engine native` and
`--check`. Each loop needs its own empty output directory to time the
initial market preparation. Start each invocation in a fresh interpreter.
The first native invocation may include a one-time compilation.

To reproduce the V2.4 comparison, run the two Standard cases in the V2.3
checkout first. Use a fresh output directory for V2.4. Repeat the loop
above with the V2.3 build and reuse directories as the two references.
Keep Auto enabled in both checkouts. Check for 144 native accounts, no
fallbacks, 720 matching Parquet checksums and the final verification line.
Run any `--profile` cases separately from these timed comparisons.

## Benchmarking strict custom windows

The standard 144-account grid reads built-in SMAs. Use
[benchmark_custom_alphas.py](../scripts/benchmark_custom_alphas.py) to time
the example library's two custom alphas as well. The three accounts screen
on the ten-day mean range above 0%, 2% or 4%, enter when the intraday SMA
spread crosses above zero, and sell below zero or at the holding limit.
The benchmark reuses the source run's market settings, requests the first
200 symbols by default, and writes separate Standard reports.

Point `BASE` at a saved pre-migration checkout containing both `src/` and
`examples/`. Set `SOURCE_RUN` as [above](#reproducing-the-benchmark). The
following Bash example requests the full 5,304-symbol universe and compares
both fresh and cached runs. Each path printed in the JSON identifies a
verified local report. The verification runs outside the backtest timer.

```bash
output=$(mktemp -d)
alpha_bench=scripts/benchmark_custom_alphas.py
prior="$BASE/examples/alphas.py"
args=(--source-run "$SOURCE_RUN" --start 2026-09-01 --end 2026-12-01
      --workers 3 --limit 5304)
for pass in build hit
do
  PYTHONPATH="$BASE/src" ./venv/bin/python "$alpha_bench" "${args[@]}" \
    --alphas "$prior" --output-dir "$output/before" > "$output/$pass.json" || break
  ref=$(./venv/bin/python -c 'import json,sys; print(json.load(open(sys.argv[1]))["path"])' "$output/$pass.json")
  PYTHONPATH=src ./venv/bin/python "$alpha_bench" "${args[@]}" \
    --output-dir "$output/after" --check "$ref" --reference-alphas "$prior" || break
done
```

For the built-in grid, run each revision's own `scripts/benchmark_backtest.py`
with `--case standard --accounts 144` and separate output directories.
The old and new example libraries have different source hashes. Keep
the standard verifier strict for ordinary comparisons. For this migration,
use the following command on each pair of saved report directories.

```bash
PYTHONPATH=src ./venv/bin/python scripts/benchmark_custom_alphas.py \
  --check "$BEFORE_REPORT" --reference-alphas "$BASE/examples/alphas.py" \
  --candidate "$AFTER_REPORT"
```

This checks each report's alpha digest against the supplied source before
excluding that single digest from the strategy comparison. It retains the
strategy file hash and compares market inputs, eligibility, timing rules,
results, rankings, all five ledgers, signal evidence, Float64 bits and
Parquet checksums. No saved report is edited.
