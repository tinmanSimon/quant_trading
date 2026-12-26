# Screen stocks at a completed bar

Open **Screening** with local raw or processed data. Choose a provider,
an alpha file, a screen file and the tickers to check. For processed data,
choose a pipeline for each required timeframe. Click **Run screen**.

Try [examples/alphas.py](../examples/alphas.py) with
[examples/screens.py](../examples/screens.py).

| Screen | Data needed | Match |
| --- | --- | --- |
| Daily uptrend | 21 daily bars | Close above the 20-day SMA and positive 20-session momentum |
| 15-minute crossover in a daily uptrend | 21 daily and 11 fifteen-minute bars | Daily uptrend plus a close crossing above the 10-bar intraday SMA |

The results show the cutoff, the completed bar for each interval and one row
per selected ticker. **Matches** passed. **Nonmatches** failed a condition or
fell outside a ranking. **Unknown** includes a reason, such as a missing
current bar or insufficient history. A missing input cannot become a match
through negation. An unknown ticker cannot take a slot in a ranking that
requires its missing input.

In any result tab or a decision you inspect in **History**, click a column
heading to sort. Click it again to reverse the order. Sorting clears any
previous row selection. Tick individual rows, Shift-click a second checkbox
to select a range, or use the header checkbox to select all rows in that
table. **Inspect screen** and **Filter changes** determine which rows appear.

Choose **Send to Market data** to open the first available selected ticker
on the screen's provider and layer. The **Ticker** dropdown lists the selected
tickers first in the order shown in the table, each marked **from screening**.
An arrow between tickers indicates a name change for the same security.

The list stays fixed in this tab as active screens refresh. Sending another
list replaces it. Choose **Remove ticker highlight** beside **Ticker** to
restore alphabetical order while keeping the selected ticker. Switching
workspaces or simulations also clears the list.

## Active screens

Select **Daily uptrend** and add **15-minute crossover in a daily uptrend**
under **Additional screens**. Both use the same daily close, 20-day SMA and
momentum. Each screen keeps its own decision time and ranking pool.

- **Run screen** takes a manual snapshot of the selection. **Refresh screen**
  updates it on demand.
- **Activate screens** runs the selected set in the background. In normal
  research, the latest-data selection follows local catalog updates. An
  explicit cutoff stays fixed. In a historic simulation, advancing the clock
  triggers a refresh from any page. Trading and navigating at the same clock
  do not schedule calculations. The historic simulation page also shows the
  active summary.
- Use **Refresh active screens** to recheck the files immediately, including
  after a repair outside the catalog. Scheduling uses catalog changes as
  a hint. Each actual refresh verifies the market files. **All tickers**
  follows the available universe. An explicit selection keeps its symbols.
- Edit the selection and choose **Update active screens** to apply it.
  If a Python source or imported helper changes, review the edits and use
  **Reload files** before applying them. **Deactivate** stops monitoring
  and forgets the saved selection and comparisons.
- After restarting, return to **Screening** in the same workspace and run.
  Review the saved selection and choose **Resume screens**. Changed Python
  files require review and reloading. The dashboard rechecks market data
  before displaying results and rediscovers the universe for **All tickers**.
  The last two accepted decisions let it compare across a restart. Missing
  comparisons start a fresh baseline. **Forget saved screens** removes the
  selection and comparisons while keeping the calculation cache.

The worker processes one request at a time. If you advance several times
while a refresh is running, only the newest requested cutoff can replace
the displayed results. A failed refresh leaves the last successful batch
visible with a warning. A time jump advances indicators through intervening
bars. **Current** compares the last two displayed decisions. Enable
**Record screening history** to see temporary matches during the jump in
**History**.

### Reading changes

Use **Inspect screen** to select a result, **Filter changes** to narrow
the table, and **Explain ticker** to inspect the recorded inputs, individual
comparisons, prerequisites and ranking. Python filters show their declared inputs and selection.
Inspecting a result never calls a Python filter again.

| Previous decision | Current decision | Change |
|---|---|---|
| Failed | Passed | Entered |
| Passed | Failed | Exited |
| Passed | Passed | Still matched |
| Failed | Failed | Still unmatched |
| Unknown | Passed or failed | Newly evaluable |
| Any | Unknown | Unavailable |

The first decision is a baseline. A repeat at the same close keeps the
last change. A correction that changes the result or its recorded inputs
at that close starts a new baseline. So do rewinds, changed definitions
and market selection changes. Newly discovered tickers start with a
baseline. Tickers removed from the universe do not count as exits.

## Screen history and returns

There are two ways to build a history from **Current**.

- Enable **Record screening history** before running or activating screens.
  The first completed decision establishes a baseline. Each successful
  refresh saves the observed result and fills intermediate scheduled closes
  since the last recorded decision for that screen. This includes advances
  made while the dashboard was closed. Resume the same selection after a
  restart. A failed or superseded job cannot publish a partial batch.
- Open **Historical screening** and select an inclusive UTC date range.
  Select **Run historical screening**, then **Open history**. Each screen
  runs on its own primary clock. The end is capped at your cutoff or the
  simulation clock. In a simulation, the study begins no earlier than the
  run start. Earlier bars can warm up indicators. A study never reads
  later bars into an earlier decision.

Use **History** to filter by dates, ticker or change, export CSV files, or
open a decision and inspect the inputs and explanation for a ticker.
`observed` means a refresh produced the decision. `replay` means it was
reconstructed, including intermediate closes in a jump. Reconstruction uses
the verified data available at replay time. It cannot recover an unrecorded
earlier revision of an ordinary market file. A simulation uses its pinned
revisions. After ending a run, choose it under **Past simulations** and
open **Screening history**.

The first decision for each ticker is a baseline. Missing observations
interrupt a qualification period. A later known result is newly evaluable.
**History** tracks each period from the first passing observation to the
first exit or interruption. An open period has no end date. Each close
counts once in the current history. Earlier revisions remain available in
the decision inspector.

### Extend, verify or delete a study

Keep the start, definitions, tickers and market settings unchanged and
move the end forward. You can also use **Resume historical calculation**
in **Definition and history settings**. V5 verifies the saved market
sources and processes the additional decisions with compatible V4
checkpoints. An unchanged, verified range needs no price rows or alpha
outputs. Losing the calculation cache can require warming up the next
extension. An earlier end opens a bounded study separate from a longer
one. Live recording only moves forward.

A market correction affecting a study prompts a replay. **Recheck the
entire range** also requests one. Revisions preserve the original evidence.
If verification fails or the data no longer covers the saved decisions,
the previous history remains available. A new definition, ticker list,
market selection, simulation or incompatible engine version has its own
history. A threshold edit can reuse verified observations from a study
covering the same range with the same screen IDs, indicators, clocks and
declared input requirements.

Saved decisions live under the research view's runs directory in
`screening-history/history.sqlite`. A transaction saves the decisions and
their source information together. Its checksummed records include compressed
frames, explanations and the declared observations needed to reevaluate
rules. Viewing those decisions needs no Python definitions. Replaying a
study, using it in a strategy or resuming active screens executes local
Python files. Review their contents before running them.

**Clear cache** and **Forget saved screens** leave recorded histories intact.
Storage grows with the number of decisions, tickers, inputs and revisions.
Use **Delete saved history** to remove a history and all of its revisions.
Deactivate a recording first if you want to stop creating new records.

### Interpret the performance tables

**Performance** measures returns for one history. **Compare** shows several
histories side by side using the same measurement settings. Each retains
its original dates, price units and universe. Use comparable ranges and
ticker lists to isolate the effect of a rule change.

- **New entries** samples a change from failed to passed. **Every match**
  also includes baseline and continuing matches. Successive returns can overlap.
- The default horizons are 1, 5 and 20 subsequent exchange sessions. Each
  ends at the actual closing bell, including early closes. Choose **bars**
  for a count of the screen's native bars. **Next bar open** changes the
  entry price to the following native open and keeps the same target close.
- Each return is exit price divided by entry price minus one. Favorable
  and adverse excursions use the highest high and lowest low over the
  following bars. The comparison is the equal-weight return of tickers
  with a known decision and complete prices at that same close and horizon.
  Excess return subtracts that comparison from the ticker return.
- The research clock limits available outcomes. Future horizons are
  pending. Missing prices and revised inputs are identified separately.
  Only complete observations enter the averages and positive rate. Break
  results down by ticker or decision month. The dashboard shows percentages.
  The API and CSV files use fractions.

These are price measurements without portfolio constraints, fills or costs.
Choose **Use in Backtest** to [apply the same screen to a strategy](factor_backtesting.md#reuse-a-screen-from-screening).

## Define your own conditions

Create `private_strategies/screens/leaders.py` in the project. This example
uses the existing IDs in `examples/alphas.py`. To use your own
`private_strategies/alphas/*.py` file, reference its IDs and select that file
in the dashboard. Choose **Reload files** after editing. Only load trusted
Python files. Selecting a file imports it and its relative helpers.

```python
from research import Alpha, ScreenLibrary

screens = ScreenLibrary()
leaders = screens.create("leaders", "Uptrend leaders", timeframe="1d")
close = Alpha("close_1d")
trend = leaders.filter(close > Alpha("sma_1d_20"), close > close.lag(), id="rising")
leaders.filter(Alpha("momentum").top_n(10), requires=[trend], id="top_ten")
leaders.show("close_1d", "sma_1d_20", "momentum")
```

- The file can create multiple named screens. Each uses the existing
  [alpha definitions and dependencies](factor_backtesting.md#reuse-other-alphas)
  from the paired library. Only the selected screens' filters, display columns
  and their inputs are calculated.
- Use comparisons, `.lag(n)`, `.cross_above(...)`, `.cross_below(...)` and
  parenthesized expressions with `&`, `|` and `~`. Multiple arguments to one
  filter must all pass. Offsets count observations on the alpha's own interval.
- Put rankings in separate filters. Use `.top_n(10)` or `.percentile(0.10)`
  for the highest ten or top 10%. Fractions round up and ties use alphabetical
  ticker order. Pass `prefer="lower"` to prefer smaller values.
- Use `requires=[trend]` to rank **within** the stocks passing that filter.
  Independent final filters must all pass. Without `requires`, an independent
  ranking considers all eligible tickers before intersecting its winners
  with the other results.
- `.show(...)` adds the most recent values as columns. A missing display
  value stays blank without changing a filter's outcome.

For custom Python logic, add a callback to the same file. This creates a
second screen and ranks the eligible stocks by their lowest volatility.

```python
steady = screens.create("steady", timeframe="1d")
positive = steady.filter(Alpha("momentum") > 0)

@steady.filter(alphas=["volatility"], history=2, requires=[positive])
def falling_volatility(ctx):
    eligible = []
    for ticker in ctx.universe:
        previous, current = ctx.history(ticker, "volatility", 2)
        if current < previous:
            eligible.append(ticker)
    return eligible

steady.filter(Alpha("volatility").top_n(5, prefer="lower"), requires=[falling_volatility])
steady.show("volatility", "momentum")
```

A callback receives the rule's close as `ctx.timestamp`, the eligible
`ctx.universe`, and the declared history, oldest first. It can also use
`ctx.frame` (Polars) and `ctx.top_n(...)`. Return a collection of distinct
eligible ticker strings. Keep callbacks deterministic and full-series custom
alphas causal. The engine clips market data at the cutoff. Python code runs
with the permissions of your local process.

## Clocks and data checks

- **Normal research** defaults to the latest completed regular bar in the
  selected local primary series. **Set a cutoff** specifies an instant in UTC.
- **Historic simulation** uses the run's pinned revisions, symbols, provider,
  layer and clock. After **Advance time**, active screens update automatically.
  Click **Refresh screen** to update a manual snapshot.
- At an explicit or simulated cutoff, the latest scheduled completed bar
  sets a common decision time. A stale ticker remains unknown. A daily bar
  becomes available at the XNYS close, including shortened sessions.
  Intraday inputs must have closed in the decision session. Slower filters
  read their inputs and prerequisites at their own close. A structured
  filter defaults to its fastest input and a callback to the screen interval.
- The regular XNYS schedule, verified source revisions, gap masks and alpha
  calculations are shared with Backtest. Missing bars break rolling history.
  A valuation placeholder cannot trigger a match. Processed feeds must share
  compatible units and validated raw parents. Strict mode requires causal
  processors. Adjusted-price research explicitly opts into retrospective
  split and dividend adjustments in normal research. In simulation, adjusted
  prices use fixed units from the start of the run.

## Python API

```python
from research import Research, load_screens
from research.simulation import Simulator

research = Research("data", "runs")
plan = load_screens("examples/alphas.py", "examples/screens.py").resolve("daily_uptrend")
symbols = ["AAPL", "MSFT"]
result = research.screen(plan, tickers=symbols, provider="yahoo")
print(result.closed_at, result.feed_closes, result.stats)
print(result.frame.filter("matched"))

simulator = Simulator(research)
run = simulator.active()
if run and run.layer == "raw":
    scoped = simulator.research(run)
    result = scoped.screen(plan, tickers=list(run.by_symbol))
    print(result.simulation_id, result.as_of, result.frame)
```

Pass a timezone-aware `as_of` to choose an earlier cutoff. Use
`layer="processed", pipeline_ids={"1d": daily_id, "15m": intraday_id}`
for a screen requiring those two feeds. Add `research_mode="adjusted_price"`
for an adjusted pipeline. After advancing a simulation, obtain a new
`simulator.research(updated_run)` for the updated clock.

### Evaluate several screens in one batch

```python
from research import Research, load_screens
from research.screening import track

research = Research("data", "runs")
catalog = load_screens("examples/alphas.py", "examples/screens.py")
plans = [catalog.resolve(key) for key in ("daily_uptrend", "intraday_cross")]
snapshots = {}

def refresh(view):
    results = view.screen_many(plans, tickers=["AAPL", "MSFT"], provider="yahoo")
    for key, result in results.items():
        snapshots[key] = track(snapshots.get(key), result)
        print(key, result.closed_at, snapshots[key].changes)
    print(results["daily_uptrend"].explain("AAPL"))

refresh(research)
# Call refresh(research) again after ingesting new bars.
```

In a simulation, pass the current scoped view and use the run's provider.
For processed inputs, pass the union of required timeframes in `pipeline_ids`.
Use one ticker selection and source per batch, with unique screen IDs.
`screen_many` returns the results in request order. Each result has the
same columns as a separate `screen` call. Read `stats` once per batch.
The results share that dictionary, which counts physical work across the set.
Use a fresh `snapshots` dictionary when switching workspaces, sources or
explicit ticker selections. Each tracked snapshot holds at most two decisions.

The engine groups compatible inputs by native timeframe and required close,
including the underlying calculation, parameters, helper files and dependencies.
Two screens using the same SMA can share it even under different aliases.
Different daily cutoffs stay separate if the latest local feeds disagree.
Filters always run against their own eligible tickers.
Only a completely evaluated batch replaces the shared checkpoint.

### Record a refresh or run a historical study

Using the plan and symbols above, opt in to recording or supply an explicit
range. Pass the same market options as for `screen_many`. Both calls also
work on a simulation's scoped research view.

```python
from datetime import UTC, datetime

live = research.screen(plan, tickers=symbols, record_history=True)
journal = research.load_screen_history(live.stats["history_id"])
print(journal.events)

start = datetime(2026, 12, 1, tzinfo=UTC)
study = research.screen_history(
    [plan], tickers=symbols, start=start, end=datetime(2026, 12, 17, 21, tzinfo=UTC)
)
print(study.history_id, study.stats, study.decisions, study.episodes)
for row in study.decisions.tail(1).iter_rows(named=True):
    saved = study.result(row["screen_id"], row["closed_at"])
    print(saved.explain(symbols[0]))

report = study.performance(
    [1, 5, 20], horizon_unit="sessions", entry="next_open",
    sample="entered", group_by=("screen_id", "period")
)
print(report.summary)
report.rows.write_csv("outcomes.csv")
```

Increase `end` on a subsequent call to extend the study. Use
`rebuild=True` to revisit the full range. The API accepts a single resolved
screen or several with distinct IDs. Recording requires incremental mode.
`research.list_screen_histories()` lists histories visible to the current
view. `research.load_screen_history(history_id)` restores one for inspection.
Pass `revision=` to `study.result` to open a prior revision listed in
`study.revisions`. Use `research.delete_screen_history(history_id)` to
delete that study. Reopen through the updated simulation view before
requesting outcomes at a later clock.

## Reusing calculations after a restart

Both `screen` and `screen_many` share the same in-memory state and automatically
look for compatible disk checkpoints. Reopen `Research` on the same data and
results directories. For simulation, reopen the same run with
`Simulator(research).active()` and obtain its scoped research view. The
dashboard requires **Resume screens** before running the saved Python files.

| Action | Work performed |
| --- | --- |
| Reopen at a completed close | Verify sources, restore the requested inputs, evaluate the rules |
| Advance one or more bars | Update each feed from its own verified close, in timestamp order |
| Edit a threshold or add a ranking using retained inputs | Evaluate the conditions with the current eligible universe |
| Add a ticker or a new indicator | Initialize the ticker or backfill the new indicator and any missing inputs |
| Remove and reactivate a screen at the same close | Reuse retained calculations. Disabled indicators do no background work as the clock advances |
| Rewind | Restore a checkpoint at or before the requested close, or rebuild |

Calculation identities include the native timeframe, parameters, implementation
and named dependencies. Imported alpha files and helpers contribute source
fingerprints. Editing a shared Python file can invalidate several custom
alphas. Unpinned dynamic factories are local to the process. Indicators retain
their arithmetic state and the last 64 observations when available,
with additional history for longer requested lags. Deeper lags or reactivating
an indicator after an advance can require reloading historical rows. The
engine limits the backfill to missing calculations and their required inputs.

Open **Screening cache** for disk use, **Clear cache** to discard calculation
checkpoints for this view, or **Rebuild cache** to clear and refresh. Saved
screens and comparison history are independent of these two actions.

```python
research = Research("data", "runs", screen_cache_bytes=256 * 1024**2)
print(research.screen_cache_info())
# Optional maintenance for this view
research.clear_screen_cache()
```

The default budget is 512 MiB of encoded records per SQLite database, with
two cutoffs per key and eviction in write order. SQLite metadata, journals
and one quarantined database can use additional space. Set
`screen_cache_bytes=0` for in-memory calculation reuse only. The existing
normal-market snapshot cache is separate. Locations relative to the results
directory are `screening/cache.sqlite` for normal research and
`historic_simulation/<run_id>/screening/cache.sqlite` for each simulation.

Entries contain checksummed metadata, numeric buffers and Arrow frames.
Functions, registries and executable objects are never restored
from the database. The engine and runtime versions must match. Writes cover
only changed feeds in one transaction. A concurrent clear or newer save
invalidates an older writer. An unreadable record is a cache miss. An
unavailable cache leaves the screen running with in-memory state.
The dashboard saves its selection and comparisons only after accepting the
completed job.

For a previously validated, single-step built-in corporate-action adjustment,
V4 checks the live recipe fingerprint and output metadata before reusing
the timing contract. This avoids reconstructing the full action snapshot.
Calendar, input contract, raw coverage and file checks still run for each
advance. Other processors follow the standard validation path.

## Incremental refreshes in V2.3

V4 keeps the V2.3 incremental path for both single and batched screens. Run the same
screen again after adding local bars, increasing `as_of` or advancing a
simulation. The first call initializes each ticker and timeframe from
verified history. Later calls update each interval independently.

Once the previous history is verified, each feed starts at the next
scheduled label. The Parquet scan stops at the new completed close and
excludes intervening overnight hours. Daily labels are UTC midnights.
Processed feeds also read the relevant timestamps from their exact raw
parents to check coverage. A simulation uses its pinned revisions, bar
completion clock and starting price units. An unchanged close needs no
market rows.

In a simulation the relevant step size is the number of completed bars
on each feed. A one-second advance can cross a close, while several hours
can pass without a new bar. For short steps, the screen groups up to 2,048
tickers per catalog lookup and still checks each selected file. Price
reads and calculations stay in batches of at most 128 tickers. Larger
jumps and substantial backfills use smaller catalog groups to release
the read lock more often.

For a single built-in corporate-action adjustment, tickers with the same
verified processing contract can share its calendar check within a batch.
Each ticker must have a complete set of new bars and matching timestamps
from its own raw parent. Gaps, mismatches and other transformations go
through the individual coverage checks. The screen also reuses starting
price and volume factors only when the simulation start, event details,
timestamp convention, reference date and overnight rules agree.

For example, a 15-minute crossover with a daily trend filter behaves as
follows for 32 tickers with complete data.

| Change since the last run | New 15-minute bars | New daily bars |
| --- | ---: | ---: |
| One second later, same completed bars | 0 | 0 |
| One more regular intraday close | 32 | 0 |
| Three intraday closes without a daily close | 96 | 0 |
| One more close at the end of the session | 32 | 32 |

Expand **Screening performance** for the breakdown or read `result.stats`
in Python. Counts refer to this refresh across all selected tickers.

| Key | Meaning |
|---|---|
| `loaded_bars` | Price rows returned by range reads, plus observed or partial price rows accepted by full preflight |
| `prepared_bars` | Rows prepared for alpha processing, including missing slots carried at the previous close |
| `parent_rows` | Raw timestamps read separately to validate new processed bars |
| `full_feeds` | Ticker and timeframe pairs sent to full preflight, including first loads and rebuilds |
| `verified_files` | Distinct revisions successfully verified for the checkpoint, including visible raw parents |
| `reused_schemas` | Verified files whose matching revision and fresh checksum allowed reuse of the previous schema check |
| `verification_seconds` | Time inside incremental source selection and verification, already included in `data_seconds` |
| `new_bars`, `reused_bars` | Input rows advanced or retained on each feed, including gap slots that reset rolling calculations |
| `new_alpha_outputs` | Finite outputs on new or rebuilt rows, including intermediate dependencies |
| `reused_alpha_outputs` | Previously computed finite outputs represented by the checkpoint and skipped this time |
| `backfilled_alpha_outputs` | Finite historical outputs calculated for a new node, deeper lag or required input |
| `replayed_alpha_outputs`, `fallbacks` | Recomputed historical outputs, including deeper history. Fallbacks name unbounded alphas that require replay |
| `restored_feeds`, `restored_alphas` | Verified ticker/timeframe histories and individual calculation states reused from disk |
| `cache_status`, `cache_reasons` | Recovery or publication status and diagnostic messages |
| `cache_load_seconds`, `cache_write_seconds`, `cache_bytes_written` | Time to open and read the store, time to publish, and changed encoded bytes |
| `batched_windows`, `scalar_windows` | Complete custom windows evaluated in bulk or individually, including callbacks returning no value |
| `reused_rules` | Filters that reused a previous decision |
| `data_seconds` | Feed preparation and verification, including projection of unchanged history |
| `alpha_seconds` | Reducing incoming feeds to alpha histories, including updating checkpoints |
| `filter_seconds` | Applying conditions, ranking and constructing the result table |

For a complete, verified advance, `loaded_bars`, `prepared_bars` and
`new_bars` agree. A missing close adds a gap slot with no new price.
A partial aggregate with a stale close can contribute to subsequent
history while remaining ineligible at its own decision time. Both cases
advance the checkpoint once. Rolling windows can use retained inputs.

- **History and rankings.** Rolling indicators retain their required inputs
  or arithmetic state. A jump processes the intervening bars in chronological
  order. The screen evaluates filters for the requested decision time.
  It reuses a filter result only when its close, eligible tickers and all
  declared inputs agree. A change to one ticker can affect an entire ranking.
- **Validation.** Every reuse verifies the SHA-256 checksums of selected
  revisions and visible raw parents, including retired simulation pins.
  The screen reuses an earlier Parquet schema check only for an unchanged
  revision after the bytes pass verification again. A repeated close
  checks the same files, including slower intervals.
  Verified paths expire when the batch releases its read lock. Checksums
  still read file bytes and Parquet can read entire row groups. The counters
  measure rows, not disk traffic. Full preflight can read complete files.
  New disjoint revisions can extend verified history. Merged or replaced
  files require a full prefix check of timestamps, prices, volume and
  both validity masks before prior alpha state can be reused. Unproven
  sources and invalid updates go through full preflight for diagnostics.
  A failed calculation never publishes partial state.
- **Lifetime.** Keep the same `Research` instance for the fastest updates,
  including when obtaining new views with `simulator.research(updated_run)`.
  The workspace keeps separate in-memory checkpoints for normal research
  and the current simulation. Disk records are scoped to the workspace,
  run, source, pipeline, native interval and ticker.
- **Custom calculations.** Use `@alphas.custom(..., lookback=n)` for a
  fixed window. Each new ready output gets its own window, including any
  required earlier inputs. For a registered calculation class, declare
  `window_bounded = True` only if each result depends exclusively on the
  last `spec.lookback` rows. Arbitrary `@alphas.series` functions and
  unmarked registry calculations can depend on the entire uninterrupted
  stretch. For those alphas alone, the engine replays the required stretch on an
  advance and lists the IDs in `fallbacks`. Repeating a verified close
  requires no such replay.

### How the screen chooses an execution method

The shared calculator identifies native indicators with running state,
fixed windows and full series. Screening and backtesting identify a
calculation by its implementation, parameters, interval, observations
and upstream inputs. Screening separately checks the market source, clock
and screen definition. Each mode retains the latest single screen and batch.

For `@alphas.custom`, the shared calculator chooses individual or batched execution
on each uninterrupted stretch. It counts windows ready to emit after
warm-up. An indexed projection can batch immediately, while a mean over
a computed column starts batching at nine outputs. On this workstation,
one ten-day `mean_range` window cost 6.6 µs individually and 38.8 µs in
bulk. For 26 windows the corresponding times were 106.1 µs and 39.4 µs.
The one-row `sma_spread_15m` projection was already faster in bulk.
The thresholds are heuristics. Unsupported expressions still use the
original callback on exactly the declared input rows.

### Compare with V1

Pass `incremental=False` to run the original full-history evaluator without
reading or updating the incremental checkpoint. Use the same cutoff for both calls.

```python
from polars.testing import assert_frame_equal

cutoff = result.closed_at  # Choose a completed close present in your local data.
reference = research.screen(plan, tickers=symbols, as_of=cutoff, incremental=False)
current = research.screen(plan, tickers=symbols, as_of=cutoff)
assert current.closed_at == reference.closed_at
assert current.feed_closes == reference.feed_closes
assert_frame_equal(current.frame, reference.frame, check_exact=True)
```

Run the single-screen synthetic comparison from the project root. With the current
source alone it compares the full evaluator against V4. To include V3,
provide `--v3-src` with its frozen source tree. To include
V2.3 or V2.2, point `--v23-src` or `--v22-src` to a trusted copy of its Python source
tree. Add `--v21-src` or `--v2-src` for older versions. The oldest supplied source
provides the full evaluator. Use one Polars thread for the older engines
to control physical chunk layout.

```bash
PYTHONPATH=src python scripts/benchmark_screening.py --case mixed --tickers 32 --steps 3 --jump 3
POLARS_MAX_THREADS=1 PYTHONPATH=src python scripts/benchmark_screening.py \
  --v22-src /path/to/v22/src --case mixed --short-history --tickers 129 \
  --steps 3 --jump 3 --json /tmp/screening-129.json
```

The benchmark uses separate temporary catalogs, validation receipts and
result directories for each version and mode. It checks every output column,
each feed's close, the cutoff and expected simulation identity. It times
`Research.screen` including data preparation, excluding setup and clock
advancement. Cold, same-bar and forward refreshes are reported separately.
The optional JSON records individual timings and process peak memory.
Use `--case builtins` for the SMA crossover, `--case mixed` for the daily
range and intraday spread, or `--case python` to add an unoptimized Python
loop that reads five consecutive spreads.

### Measured results

The following historical results compare V1 with V2. For the current
version see the [V4 benchmarks](#v4-benchmarks).

The table shows median times in seconds for forward refreshes of
`intraday_cross` on this workstation. Synthetic data included 124 daily
bars and 3,224 intraday bars per ticker. The 32-ticker run used five
advances. A 129-ticker run used three and crossed the batch boundary.
The local Massive sample used eight tickers on temporary copies at 15-minute
intervals from 20:15 to 21:00 UTC on December 17, 2026. Its three advances
included the daily close. The processed sample used adjusted-price research.

| Data | Mode | V1 | V2 | Speedup |
| --- | --- | ---: | ---: | ---: |
| Synthetic raw, 32 tickers | Normal | 0.433 | 0.204 | 2.13× |
| Synthetic raw, 32 tickers | Simulation | 0.555 | 0.248 | 2.24× |
| Synthetic raw, 129 tickers | Normal | 1.247 | 0.693 | 1.80× |
| Synthetic raw, 129 tickers | Simulation | 1.724 | 0.971 | 1.77× |
| Massive raw | Normal | 0.812 | 0.181 | 4.49× |
| Massive raw | Simulation | 0.816 | 0.236 | 3.45× |
| Massive adjusted | Normal | 4.929 | 0.224 | 21.99× |
| Massive adjusted | Simulation | 5.020 | 0.293 | 17.14× |

Every tested table and clock matched V1 exactly. The Massive sample started
with 267,928 input rows. V2 processed zero new rows on repeat, eight per
ordinary advance and 16 at the final close. Its median same-bar refreshes
took 0.020–0.051 seconds. Initial adjusted runs still took about five seconds
in both versions. A refresh that advances both feeds can spend most of its
time reading and validating data. For example, the last simulated advance
with 129 tickers took 1.842 seconds in V1 and 1.738 seconds in V2.
Performance depends on data size, processors, storage, calendar boundaries
and the selected alpha definitions.

## V2.1 benchmarks

For 5,000 synthetic tickers, the median simulated refresh fell from
25.87 seconds in V2 to 16.16 seconds in V2.1. In normal research it fell
from 23.81 to 13.89 seconds. The improvement came mainly from reusing
catalog metadata inside a locked read session. A one-bar simulation test
on 129 tickers reduced individual catalog lookups by revision ID from
776 to 2, with four batched queries for pinned inputs.

The table reports seconds per forward refresh. Each median covers one
15-minute advance, a three-bar jump and the daily close. The
[phase measurements and peak process memory](screening_benchmark.csv)
also include cold and repeat calls, smaller universe sizes, built-ins,
an ordinary Python loop and two privately registered strategy examples.

| Data | Mode | V1 | V2 | V2.1 | Time saved vs V2 |
|---|---|---:|---:|---:|---:|
| Synthetic mixed, 32 | Normal | 0.423 | 0.229 | 0.182 | 20.6% |
| Synthetic mixed, 32 | Simulation | 0.541 | 0.278 | 0.208 | 25.3% |
| Synthetic mixed, 129 | Normal | 1.163 | 0.632 | 0.469 | 25.8% |
| Synthetic mixed, 129 | Simulation | 1.412 | 0.830 | 0.503 | 39.4% |
| Synthetic mixed, 500 | Normal | 3.504 | 2.082 | 1.265 | 39.3% |
| Synthetic mixed, 500 | Simulation | 4.144 | 2.516 | 1.739 | 30.9% |
| Synthetic mixed, 1,000 | Normal | 6.893 | 4.279 | 2.632 | 38.5% |
| Synthetic mixed, 1,000 | Simulation | 8.106 | 5.257 | 3.354 | 36.2% |
| Synthetic mixed, 5,000 | Normal | 36.429 | 23.805 | 13.890 | 41.6% |
| Synthetic mixed, 5,000 | Simulation | 40.815 | 25.867 | 16.159 | 37.5% |
| Massive raw, 8 | Normal | 1.001 | 0.175 | 0.179 | −2.1% |
| Massive raw, 8 | Simulation | 0.940 | 0.216 | 0.208 | 3.4% |
| Massive adjusted, 8 | Normal | 6.253 | 0.275 | 0.260 | 5.6% |
| Massive adjusted, 8 | Simulation | 6.208 | 0.372 | 0.341 | 8.3% |

### What still costs time

The 5,000-ticker simulation illustrates why a refresh can still take
seconds even when it calculates only new outputs. The single-bar call
spent 15.33 seconds preparing data, 0.55 seconds on alpha work and 0.02
seconds building the result. A repeated close still verifies the inputs.
Peak process memory for this simulation was 285 MiB in V1, 387 MiB in
V2 and 396 MiB in V2.1.

| Phase | V1 seconds | V2 seconds | V2.1 seconds | V2.1 new bars | New finite outputs | Reused outputs |
|---|---:|---:|---:|---:|---:|---:|
| First run | 54.376 | 55.626 | 37.790 | 345,000 | 535,000 | 0 |
| Same close | 39.837 | 6.728 | 3.775 | 0 | 0 | 535,000 |
| One bar | 40.656 | 25.867 | 15.904 | 5,000 | 15,000 | 535,000 |
| Three bars | 41.445 | 24.858 | 16.159 | 15,000 | 45,000 | 550,000 |
| Daily close | 40.815 | 42.708 | 28.915 | 10,000 | 20,000 | 595,000 |

### How results were checked

- V1 and V2 ran from a copy of the pre-change source, using full and
  incremental execution respectively. Each case used separate temporary
  catalogs and fresh processes. Checks covered every ticker, decision,
  reason, displayed value, cutoff and feed clock, including Float64 bits.
  Each simulated call had to identify its own expected run.
- An initial four-thread test found that the old engines could disagree.
  At the 5,000-ticker daily close, 1,870 mean ranges differed by up to
  four units in the last place (about 1.39 × 10⁻¹⁷). The selections matched.
  A threshold within that difference could change a decision. Polars had
  summed two chunks in the full scan and one contiguous window in the
  incremental scan. Strict windows now get contiguous inputs in backtests
  and both screening evaluators. This can change the last bits of
  historical results obtained with fragmented inputs.
- With a single Polars thread to give the old engines a common layout,
  the three versions matched exactly across the synthetic sweep. Separate
  four-thread checks of both fragmented layouts against contiguous
  scalar references matched all 20,000 range outputs in V2.1.
  At 500, 1,000 and 5,000 tickers the timed runs covered 195,000 result
  rows. A further four-thread run of the final code checked all 5,000
  tickers at all five cutoffs in both modes. The four displayed alphas and
  decisions matched independent calculations from the raw bars exactly.
  [Independent tests](../tests/test_screen_alpha_parity.py) also compare
  full and incremental screens with scalar formulas and backtest portfolio
  decisions across a gap, warm-up, an overnight advance and the daily close.
- The eight-ticker raw and adjusted comparisons matched all three versions
  using the normal 16-thread setting. The two private examples matched on
  both clocks. For the registered interval scores, two tickers required
  zero optimizations on repeat or intraday advances and four on rollover.

### Workloads and timing limits

The mixed synthetic screen uses 23 daily and 52 intraday bars per ticker.
It requires a ten-day mean range above 3% and a 15-minute SMA spread
crossing above zero. Cutoffs on June 28, 2024 were 18:45, 18:45:01, 19:00,
19:45 and 20:00 UTC. For the built-in and Python cases the input contains
124 daily and 3,224 intraday bars. Synthetic timings use one run per case.
The 500, 1,000 and 5,000 ticker runs used two physical cores per process
with separate CPU assignments for concurrent workers.

The local sample used AAPL, AMD, NVDA, TSLA, MSFT, META, AMZN and GOOG
on December 17, 2026 from 19:45 to 21:00 UTC. It required mean range above
2% and positive intraday spread. These timings are medians across three
runs per configuration, with V2 and V2.1 measured side by side and V1
separately. The two private cases used two tickers and one run each.
On small universes the extra work can exceed the savings. For example,
the two-ticker registered-window screen rose from 117 to 130 ms in normal
research. Machine load varied, so small differences should be treated as
indicative. All timings include market preparation and exclude dataset
setup, clock advancement and comparison.

## V2.2 benchmarks

On the eight-ticker local raw feed a one-bar simulation advance loaded
**8 price rows**, down from **1,241,756** in V2.1. The screen prepared 8
bars instead of 16 because the checkpoint now supplies the prior close.
An unchanged close loaded and prepared zero rows in both versions.

### Forward refresh time

The table shows median seconds per screen call across a single 15-minute
advance, a three-bar jump and the closing bell. Each comparison uses the
same screen, data and cutoffs for the two versions. The V2.1 measurements
here are fresh runs of a frozen copy of V2.1. See the [phase timings and
peak memory](screening_v22_benchmark.csv) for cold starts, repeats and
two more screens using privately registered alphas.

| Data | Mode | V2.1 | V2.2 | Speedup |
|---|---|---:|---:|---:|
| Synthetic mixed, 129 | Normal | 0.390 | 0.144 | 2.71× |
| Synthetic mixed, 129 | Simulation | 0.615 | 0.216 | 2.85× |
| Synthetic mixed, 500 | Normal | 1.254 | 0.455 | 2.76× |
| Synthetic mixed, 500 | Simulation | 1.519 | 0.507 | 3.00× |
| Synthetic mixed, 1,000 | Normal | 2.466 | 0.925 | 2.67× |
| Synthetic mixed, 1,000 | Simulation | 2.907 | 0.890 | 3.27× |
| Synthetic mixed, 5,000 | Normal | 12.382 | 4.918 | 2.52× |
| Synthetic mixed, 5,000 | Simulation | 15.042 | 5.208 | 2.89× |
| Massive raw, 8 | Normal | 0.135 | 0.027 | 4.93× |
| Massive raw, 8 | Simulation | 0.182 | 0.026 | 7.10× |
| Massive adjusted, 8 | Normal | 0.205 | 0.060 | 3.40× |
| Massive adjusted, 8 | Simulation | 0.260 | 0.069 | 3.75× |

The first run still constructs the full history. With 5,000 tickers the
normal cold start went from 28.98 to 29.11 seconds and the simulated
cold start went from 35.76 to 35.19 seconds. Same-close repeats still
took about 3.5 seconds to verify sources. Peak process memory went from
384 to 400 MiB normally and from 395 to 398 MiB in simulation.

### Rows actually read

Separate [storage and preparation probes](screening_v22_reads.csv)
counted all OHLCV rows materialized by readers, including duplicate reads
and raw parent prices. The table covers one new bar per local ticker.
The last column counts additional raw timestamps without prices.

| Data | Mode | V2.1 price rows | V2.2 price rows | V2.2 parent timestamps |
|---|---|---:|---:|---:|
| Raw | Normal | 620,878 | 8 | 0 |
| Raw | Simulation | 1,241,756 | 8 | 0 |
| Adjusted | Normal | 1,241,756 | 8 | 8 |
| Adjusted | Simulation | 1,862,634 | 8 | 8 |

In both modes the 5,000-ticker screen loaded and prepared 0, 5,000,
15,000 and 10,000 rows on the repeat, single advance, jump and closing
bell. The last call updated both intervals. No warm call used full
preflight. Integrity verification still hashed 11.6 MB per raw call and
27.3 MB per adjusted call in the local eight-ticker comparison.

### Checks and measurement conditions

- Ordered tables matched V2.1 exactly, including reasons, nulls and
  floating-point bits. Each run also checked the selected clocks and
  simulation identity. Independent scalar calculations verified the
  synthetic decisions and all four displayed alphas. The 129-ticker
  run included V1 and V2 as additional references.
- The eight-ticker local screens and two private two-ticker cases matched
  V2.1 and the full evaluator across 120 timed comparisons. Another 44
  calls covered a daylight-saving transition, a holiday, an early close,
  a multiweek jump totaling 970 new bars and adjusted prices across
  a dividend. Each mode used its own price basis for comparison.
- Timings cover `Research.screen`, excluding data setup, simulation
  advancement and comparison. Synthetic cases used the short mixed
  workload described above with one Polars thread and one run per phase.
  The three largest sizes used two physical cores per worker. Local
  measurements used 16 Polars threads and three fresh process pairs per
  case. Each reported forward time is the median of the three run medians.
  Speedups use unrounded times. Background load varied.

## V2.3 benchmarks

The 5,000-ticker mixed screen took **2.08 seconds per forward refresh in
normal research and 2.17 seconds in historic simulation**, down from about
4.95 seconds in V2.2. A refresh at the same close took 0.77 and 0.81
seconds respectively. Both modes verified all 10,000 files on each call,
including the daily files between daily closes.

### What the screen verifies

The screen selects current catalog rows for the requested tickers or
looks up the simulation's visible pins. It compares a digest of each live
metadata record, the active flag and pipeline identity with the last
successful refresh. Matching revisions can reuse their decoded metadata.
The screen still checks the catalog index, exact parent IDs and processing
recipes. A simulation can keep using a retired revision as long as it
matches its pin.

For each locked batch the store checks common directory components once
and resolves links through its usual containment check. It hashes the
contents of each selected file again. An unchanged catalog revision with
a matching checksum can reuse its earlier Parquet schema validation. File
size and timestamps alone never authorize reuse. Short files are checked
inline and larger batches of long histories share four workers.

In these V2.3 measurements, warm source selection grouped up to 512 tickers
per catalog session. Price reads and calculations stayed in batches of at
most 128. If verification fails, the screen isolates the affected ticker
and uses full preflight to report the problem. It can still advance healthy
tickers. The next refresh can use a restored file after verifying it again.

### End-to-end comparison

Forward times are in seconds. Each run takes the median of a one-bar
advance, a three-bar jump and the closing bell. The [full benchmark
table](screening_v23_benchmark.csv) also gives the individual phases,
repeat times, cold starts, peak process memory and two private screens.

| Workload | Mode | V2.2 | V2.3 | Speedup |
|---|---|---:|---:|---:|
| Synthetic mixed, 129 | Normal | 0.153 | 0.091 | 1.68× |
| Synthetic mixed, 129 | Simulation | 0.163 | 0.096 | 1.70× |
| Synthetic mixed, 500 | Normal | 0.459 | 0.199 | 2.30× |
| Synthetic mixed, 500 | Simulation | 0.506 | 0.194 | 2.60× |
| Synthetic mixed, 1,000 | Normal | 0.895 | 0.406 | 2.20× |
| Synthetic mixed, 1,000 | Simulation | 0.878 | 0.406 | 2.16× |
| Synthetic mixed, 5,000 | Normal | 4.945 | 2.084 | 2.37× |
| Synthetic mixed, 5,000 | Simulation | 4.953 | 2.166 | 2.29× |
| Massive raw, 8 | Normal | 0.0266 | 0.0234 | 1.14× |
| Massive raw, 8 | Simulation | 0.0245 | 0.0226 | 1.08× |
| Massive adjusted, 8 | Normal | 0.0687 | 0.0500 | 1.37× |
| Massive adjusted, 8 | Simulation | 0.0708 | 0.0605 | 1.17× |

The first run still builds history. Cold starts on 5,000 tickers went
from 29.43 to 29.09 seconds normally and stayed at 35.61 seconds in
simulation. Median peak memory went from 396 to 394 MiB normally and
from 394 to 403 MiB in simulation. On small screens the differences
can be slight. The two-ticker moving-average simulation took 18.77 ms
in V2.3 compared with 18.06 ms in V2.2.

### Verification time and coverage

On the synthetic 5,000-ticker single advance, time inside source
selection and verification fell from 2.560 to 0.423 seconds normally
and from 2.732 to 0.469 seconds in simulation. These times are included
in the screen timings above.

A separate [read-only measurement on 5,000 local Massive tickers](screening_v23_verification.csv)
timed catalog selection and file checks for the same daily and 15-minute
sources. It excluded connection setup, price loading, alpha computation
and filtering. Each version had a cold pass and five warm passes. The
table shows median warm times on two physical cores.

| Local sources | Files | Bytes hashed per pass | V2.2 | V2.3 |
|---|---:|---:|---:|---:|
| Raw | 10,000 | 1.61 GB | 2.17 s | 0.69 s |
| Adjusted with raw parents | 20,000 | 3.52 GB | 5.88 s | 1.95 s |

[Storage probes on eight tickers](screening_v23_reads.csv) confirmed
the same checksum counts and bytes in each version. One new intraday
close loaded eight price rows and, for adjusted prices, eight parent
timestamps. On that call V2.3 reused all 16 raw or 32 adjusted schema
checks. A repeat loaded zero market rows.

### Reproducibility and correctness

- Both versions used the same short mixed synthetic workload and local
  examples documented in the V2.1 and V2.2 sections. Each measurement
  used a fresh process and independent catalog. Timings cover
  `Research.screen` and exclude setup and advancing the simulation.
- Synthetic runs used one Polars thread. The three largest sizes used
  separate CPU assignments with two physical cores per process. The
  5,000-ticker cases ran twice with the order reversed. Smaller synthetic
  cases ran once. Local screens used three alternating process pairs and
  16 Polars threads. The table uses medians of the run medians and
  unrounded timings for speedups. Small differences can reflect machine load.
- Comparisons checked ordered frames, floating-point bits, decisions,
  reasons, cutoffs, feed clocks, expected simulation identity and common
  calculation counts. The 500 to 5,000 ticker runs checked 230,000
  result rows across both versions against independent scalar calculations.
  The local runs matched V2.2 and full evaluation across 120 paired
  frames and 44 additional calendar checks, including a multiweek jump,
  a daylight-saving change, an early close and a dividend.
- Regression tests cover edits through open memory mappings, same-size
  rewrites with restored modification times, missing files, redirected
  directories, altered catalog checksums, damaged adjustments and raw
  parents, unchanged daily feeds, retired pins and recovery.

## V3 benchmarks

V3 ran the same screens as a frozen copy of V2.3 on **eight stocks**
(AAPL, AMD, AMZN, GOOG, META, MSFT, NVDA and TSLA). The comparison
used isolated copies of the local Massive 15-minute and daily feeds.
Each V2.3 screen had its own warm checkpoint, so switching screens
never forced V2.3 to rebuild history. V3 used one `screen_many` call
including explanation capture and `track` for every result.

The table reports median **milliseconds per batch for one additional
15-minute bar**, across three runs with alternating execution order.
Each cell shows V2.3 → V3. The [full measurements](screening_v3_benchmark.csv)
include cold start, repeat, one bar, a three-bar jump and the closing
bell, along with peak process memory and work counts.

| Data | Screens | Normal (ms) | Speedup | Simulation (ms) | Speedup |
|---|---:|---:|---:|---:|---:|
| Raw | 1 | 43.72 → 42.71 | 1.02× | 43.96 → 41.82 | 1.05× |
| Raw | 3 | 97.34 → 40.53 | 2.40× | 98.07 → 41.73 | 2.35× |
| Raw | 5 | 154.60 → 40.15 | 3.85× | 137.25 → 45.88 | 2.99× |
| Raw | 10 | 311.43 → 47.58 | 6.55× | 319.49 → 40.63 | 7.86× |
| Adjusted | 3 | 620.42 → 82.00 | 7.57× | 184.47 → 83.08 | 2.22× |

With ten screens, a one-bar advance loaded and prepared eight price rows
instead of 64, verified 16 files instead of 96 repeated checks and computed
32 new alpha outputs instead of 208. The repeated cutoff verified the same
16 files with zero new rows or outputs. At the closing bell V3 processed
16 rows, one daily and one intraday per ticker. Adjusted data also required
the corresponding parent timestamps and checksums.

Single-screen changes were small and mixed. The three-bar jump took
45.95 ms vs 42.24 ms in normal research and 39.34 ms vs 36.99 ms in
simulation. The adjusted V2.3 normal timing varied considerably by step.
Its three-bar jump took 181 ms vs 76 ms for V3. Treat each speedup as
specific to the tested step and overlap between screens. Cold starts still
need full history. For three adjusted screens, V3 took 8.78 s normally
and 8.90 s in simulation. Peak process memory fell from 745 to 584 MiB
and from 823 to 655 MiB respectively.

### Measurement and checks

- Each side ran in a fresh process with two physical cores and two Polars
  threads. The raw and adjusted jobs used different cores. Times include
  market preparation, verification, calculations and filtering. They exclude
  imports, simulation advancement, dashboard polling and rendering.
- The run started on December 17, 2026 at 19:45 UTC. The other cutoffs were
  one second later, 20:00, 20:45 and 21:00 UTC. Normal calls used explicit
  cutoffs. Simulations advanced a real pinned run in a temporary workspace.
- The first screen was `intraday_cross`. The three-screen set added
  `daily_uptrend` and a custom daily range and intraday spread filter.
  Five added a momentum ranking and a Python filter. Ten added five
  rankings with different lags and cutoffs that reused the existing alphas.
- V3 matched V2.3 on 5,280 paired ticker rows across 660 result frames,
  counting all three rounds. Checks covered order, schema, values including
  exact floating-point representations, decisions, reasons, cutoffs, feed
  closes and the expected run identity. A separate eight-ticker synthetic
  check compared all four batch sizes to full recalculation in both modes.
  Tests also damaged temporary raw files and processed parents, verified
  rejection at an unchanged close, and checked recovery after repair.

Run the small synthetic comparison from the project root using a trusted
snapshot of the earlier source tree.

```bash
POLARS_MAX_THREADS=2 PYTHONPATH=src python scripts/benchmark_screen_batch.py \
  --v23-src /path/to/v23/src --v3-src /path/to/v3/src --screens 1 3 5 10 --rounds 3 --full \
  --csv /tmp/screen-batch.csv
```

For a local comparison, pass `--sample` with a JSON file containing
`data` (the path to a small isolated store), `provider`, `tickers` and
`start` (an ISO timestamp 75 minutes before a regular close). Supply
`pipeline` for one adjusted pipeline covering both intervals. The benchmark
copies that store for each trial and expects complete, warmed-up feeds.

## V4 benchmarks

V4 matched frozen V3 and full recalculation on all **468 paired screen
results, covering 3,744 ticker rows**. This replay used the same eight
Massive stocks as V3 (AAPL, AMD, NVDA, TSLA, MSFT, META, AMZN, GOOG), with
daily and 15-minute raw or corporate-action-adjusted feeds. Three screens
ran together, with an additional ranking or SMA50 screen during edits.

Each cell shows median **V3 → V4** engine time in milliseconds. The
[restart measurements](screening_v4_benchmark.csv) include three runs per
case and separate work, memory and disk counters. The
[continuous measurements](screening_v4_steady.csv) cover 23 consecutive
one-bar advances in each of two runs. The continuous column takes the
median of the 23 per-step timings after averaging each pair.

| Data and clock | Cold | Continuous advance | Restart at same close | Restart and advance one bar |
| --- | ---: | ---: | ---: | ---: |
| Raw, normal | 908 → 903 | 40.9 → 43.1 | 823 → 126 | 834 → 152 |
| Raw, simulation | 906 → 848 | 37.6 → 40.0 | 862 → 123 | 859 → 151 |
| Adjusted, normal | 8,764 → 4,969 | 73.1 → 80.4 | 8,158 → 153 | 8,123 → 273 |
| Adjusted, simulation | 8,863 → 4,968 | 88.4 → 89.9 | 8,840 → 409 | 8,822 → 519 |

- A restart restored 16 feeds and 64 alpha states. At the same close V4
  loaded zero price rows, computed zero new outputs and wrote zero
  calculation records. At the next close it loaded and prepared eight
  price rows, checked eight parent timestamps for adjusted feeds and
  computed 32 outputs. V3 computed 1,061,106 and 1,061,138 outputs
  respectively. Every V4 step verified 16 raw files or 32 files including
  adjusted outputs and their raw parents.
- Continuous refreshes cost an additional 1.6–7.2 ms in these samples.
  Checkpoint writes took about 3.3–3.6 ms per step. The first regular
  advance in the shorter replay varied more, including 85 → 100 ms in
  adjusted simulation. Sharing the validated adjustment recipe between
  timeframes also reduced adjusted cold-start cost.
- Changing the momentum threshold from 0% to 3%, adding a ranking with an
  existing alpha, removing SMA50 and reactivating it at the same close all
  took zero new V4 alpha outputs. Introducing SMA50 initially required
  daily history and produced 9,459 outputs, versus 48,508 in V3. On raw
  data this step took about 163 ms in both versions. On adjusted data it
  took 193–195 ms in V4, down from about 4 seconds. Reactivating SMA50 in
  adjusted simulation went from 3,975 ms to 48 ms.
- The V4 calculation database reached 312–316 KiB by the last step. Loading
  checkpoints at the same close took about 8 ms. The remainder includes
  clock setup, market checks and evaluation. Peak process memory at that
  restart fell from 316 to 228 MiB in raw normal research and from 623 to
  323 MiB in adjusted simulation. These figures exclude retained market
  snapshots, dashboard decision history and UI rendering.

### How to reproduce the restart comparison

Each run used an isolated copy of the small store, two CPU cores and two
Polars threads. The first interpreter started on December 17, 2026 at 19:45
UTC, repeated one second later and advanced to 20:00. A second interpreter
reopened at 20:00 and exited. A third reopened at 20:15, advanced to 20:45
and 21:00, then edited the screens. Simulation used the same persistent
run ID across all three processes. Normal research used explicit cutoffs.
The continuous run covered 15:00 to 20:45 UTC with no restart.

Times cover `Research.screen_many`, including verification and calculation
cache I/O. Python startup, file-definition loading, time advancement and
dashboard work are outside the timer. The restart table uses a frozen V3
baseline and separate final V4 trials. The continuous runs alternated
versions. Comparisons checked schema, order, exact float representations,
matches, reasons, ticker explanations and feed clocks. Each run also
checked its own cutoff and simulation identity. In the continuous test,
V3 and V4 matched across another 576 frames including the cold runs.

Use the small sample JSON described in the V3 section, once for each
layer. Provide a trusted source snapshot from before V4.

```bash
POLARS_MAX_THREADS=2 PYTHONPATH=src python scripts/benchmark_screen_restart.py \
  --sample /path/to/sample.json --v3-src /path/to/v3/src --rounds 3 \
  --check-full --csv /tmp/screen-restart.csv
POLARS_MAX_THREADS=2 PYTHONPATH=src python scripts/benchmark_screen_restart.py \
  --sample /path/to/sample.json --v3-src /path/to/v3/src --rounds 2 \
  --steady --csv /tmp/screen-steady.csv
```

## V5 benchmarks

The same eight Massive tickers as V4 were used throughout. AAPL, AMD, NVDA,
TSLA, MSFT, META, AMZN and GOOG had daily and 15-minute raw and
corporate-action-adjusted data. All **1,752 V5 result frames matched V4**
across **14,016 ticker rows**. This count includes repeats, restored decisions
and all three trials. Each comparison checked column order, data types,
ticker order, exact floats, nulls, decisions, reasons, rule explanations
and native feed clocks. The worker checked its own requested cutoff and
simulation identity separately.

### Current and recorded screens

These tables show median milliseconds for **V4 → V5 → V5 with recording**.
The [full measurements](screening_v5_benchmark.csv) include the close,
work counters and peak process memory. The three screens were the
15-minute crossover, daily uptrend and 15-minute SMA spread.

| Data and clock | One new bar | Restart at same close | Restart and advance |
|---|---:|---:|---:|
| Raw, normal | 46.4 → 51.0 → 52.6 | 131.2 → 130.5 → 141.3 | 152.8 → 156.0 → 165.2 |
| Raw, simulation | 45.0 → 49.7 → 55.6 | 128.2 → 126.3 → 136.5 | 158.7 → 154.2 → 157.7 |
| Adjusted, normal | 87.2 → 84.0 → 90.8 | 151.7 → 152.7 → 164.5 | 278.2 → 280.8 → 282.2 |
| Adjusted, simulation | 80.1 → 85.2 → 90.1 | 402.1 → 404.4 → 419.0 | 519.9 → 529.0 → 538.6 |

| Data and clock | Cold start | Same close in memory | Two-bar jump |
|---|---:|---:|---:|
| Raw, normal | 906.0 → 904.8 → 937.9 | 21.6 → 29.1 → 24.7 | 51.2 → 44.6 → 111.5 |
| Raw, simulation | 858.0 → 862.0 → 877.2 | 22.0 → 20.6 → 32.4 | 44.3 → 45.5 → 105.1 |
| Adjusted, normal | 4,901.1 → 4,961.4 → 4,956.4 | 52.2 → 46.0 → 56.6 | 74.3 → 86.2 → 168.9 |
| Adjusted, simulation | 4,944.2 → 4,960.1 → 4,970.3 | 55.4 → 57.8 → 62.4 | 82.9 → 94.2 → 171.8 |

On December 17, 2026 the first process screened at 19:45 UTC, repeated
one second later and advanced to 20:00. A second process reopened at
20:00. A third reopened at 20:15 and advanced to 20:45 and 21:00.
Normal research used explicit cutoffs. The simulation held its original
run ID and market revisions across all three processes.

- Both V5 modes restored 16 feeds. The same close required zero new bars
  or alpha outputs. Advancing one bar after restart loaded and prepared
  eight rows and produced 32 new alpha outputs.
- The jump loaded and prepared exactly 16 rows and produced 64 new outputs
  in each version. Recording also reconstructed both 20:30 screen decisions
  and saved them alongside both 20:45 decisions. This requires another
  source check and rule evaluation. Leave recording off for the lowest
  cost when only the latest result matters.
- The first 21 checks per V5 mode and trial cover seven live refreshes
  across three screens. Recording adds 13 archived decisions checked
  against the corresponding V4 closes, including the skipped close.

### Historical studies

V4 has no persistent study API. Its baseline calls `screen_many` at each
15-minute cutoff and collects the screens due there. V5 calls
`screen_history` once per range and stores the decisions. Each cell shows
median milliseconds for **V4 loop → V5 study**.

| Data and clock | First 20 closes | Reopen after restart | Extend after restart |
|---|---:|---:|---:|
| Raw, normal | 1,831.4 → 960.7 | 1,310.2 → 59.6 | 346.5 → 202.3 |
| Raw, simulation | 1,713.5 → 922.3 | 1,483.2 → 59.8 | 352.7 → 200.3 |
| Adjusted, normal | 6,435.5 → 5,055.5 | 5,650.1 → 84.8 | 610.4 → 346.9 |
| Adjusted, simulation | 6,505.8 → 5,004.7 | 6,243.4 → 341.4 | 833.6 → 611.7 |

The first process covered 15:00 through 19:45 UTC. A new process requested
the same range. V4 regenerated it. V5 verified the prior market files and
reused all 40 decisions with zero price loads, new outputs or new decisions.
A third process added five intraday closes through 21:00 and the daily
close. Both loaded and prepared 48 rows. V5 wrote 11 decisions, retaining
the original 40. The comparisons checked 40 initial, 40 reopened and 11
additional frames per trial and data/clock combination.

Replay shares native calculations across up to 256 closes per chunk,
with smaller chunks for large universes and at market source boundaries.
A full-series Python callback can inspect its entire input. Those screens
use one close per chunk to restrict the callback to its historical prefix.
The timings above apply to this small batch and its indicator definitions.

### Backtest parity

The [strategy measurements](screening_v5_strategy.csv) compare V4 filters
written inside each strategy with the same V5 screen imported by ID. The
screen ranks the top three by prior daily 20-session momentum. Structured
and Python signals use a seven-bar SMA and a daily screen exit. The
portfolio rebalances daily with equal weights. On December 10–17, 2026,
**all 12 pairs** matched metrics and the ordered orders, trades, completed
trades, open positions, positions, equity, rebalances, targets and factor
values tables. The signal runs produced 96 fills each. The portfolios
produced six rebalances and 20 fills each.

Each strategy case used one fresh-process trial per version with one
Polars thread and Python execution. Timing covered `Research.backtest`,
including validation and saving. The largest elapsed-time difference
was about 39 ms. One trial cannot establish a strategy speedup.

### Measurement setup

Screening used the V4 source frozen at `a81819c` and V5 on isolated store
copies. Each data and clock combination ran three trials on two assigned
CPU cores with two Polars threads, reversing the variant order on the
second trial. The combinations ran in parallel. Timers include the engine,
source verification and cache or history writes. They exclude Python startup,
loading definitions, advancing the simulation, reading back decisions to
check parity, dashboard rendering and forward-return analytics. Small timing
differences can reflect machine load.

Use the small sample JSON format from the V3 section with
`start="2026-12-17T19:45:00+00:00"` and the adjusted pipeline ID only in
the adjusted sample. Provide a trusted snapshot of the V4 source directory.

```bash
POLARS_MAX_THREADS=2 PYTHONPATH=src python scripts/benchmark_screen_history.py \
  --sample /path/to/raw.json --v4-src /path/to/v4/src --rounds 3 --csv /tmp/raw.csv
POLARS_MAX_THREADS=2 PYTHONPATH=src python scripts/benchmark_screen_history.py \
  --sample /path/to/adjusted.json --v4-src /path/to/v4/src --rounds 3 --csv /tmp/adjusted.csv
POLARS_MAX_THREADS=1 PYTHONPATH=src python scripts/benchmark_screen_strategy.py \
  --sample /path/to/raw.json --sample /path/to/adjusted.json --v4-src /path/to/v4/src \
  --rounds 1 --csv /tmp/strategies.csv
```

## Short simulation advances

The following replay used a local custom daily screen with adjusted prices
for 5,571–5,572 tickers. It started on July 18, 2022 at 19:59 UTC and ran
the steps in order. Each measurement covers one **Refresh screen** server
rerun in Streamlit AppTest, including file checks and cache writes. It
excludes moving the clock and painting the page in a browser.

| Advance | New daily closes | Before | After |
|---|---:|---:|---:|
| 1 minute to the closing bell | 1 | 11.97 s | 3.98 s |
| 1 hour after the bell | 0 | 2.31 s | 1.30 s |
| 1 day | 1 | 12.71 s | 4.19 s |
| 2 days, one ticker added | 2 | 13.12 s | 4.36 s |
| 1 more day | 1 | 12.45 s | 4.20 s |

The initial run with an empty screen cache took 53.26 s before and 40.99 s
after. All six result tables and change lists matched exactly. Each refresh
verified 11,142 or 11,144 files. On the first one-day step, data preparation
fell from 8.81 s to 1.86 s, including 1.10 s and 0.60 s respectively for
source verification. Most of the savings came from sharing work on large
processing recipes and adjusted feeds across tickers.

A separate run of the example 15-minute crossover with a daily filter used
5,526 tickers. Starting at 14:44:59 UTC on July 19, 2022, advancing one
second, one minute, 30 minutes and one hour added one, zero, two and four
intraday closes respectively. These calls to `Research.screen` took 5.96 s,
2.13 s, 6.30 s and 6.45 s, including verification of 22,104 files each time.
These are engine timings. Workload, file sizes and machine load affect both
sets of results.
