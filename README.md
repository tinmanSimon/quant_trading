# Quant Trading

An OHLCV ingestion package with interchangeable providers, local raw/processed
Parquet storage, ordered processors, revision history, and a Python/CLI query API.
Yahoo Finance, Massive (formerly Polygon.io), and Databento are the included vendor adapters.

The `data_pipeline` package also handles batch fetching and per-ticker outcomes.
The `research` package adds strict local-data preflight, [stock screening](docs/screening.md),
independent-account backtests, versioned strategies and saved comparisons.
A local Streamlit dashboard provides dataset navigation and interactive charts.

## Research quick start

Create the environment with Python 3.12 or newer (required by the pinned
dependencies), then activate it once per terminal:

```bash
python3.12 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pip install -e . --no-deps
```

Fetch every ticker independently. Failures identify their ticker, other tickers
are still attempted, and the command exits nonzero if any request failed:

```bash
quant-research fetch --tickers AAPL MSFT --timeframe 1d \
  --start 2024-01-01 --end 2025-01-01 --skip-missing-ohlc
```

Omitting `--skip-missing-ohlc` keeps strict Yahoo validation. Enabling it records
each wholly missing OHLC bar's UTC timestamp and reason alongside its immutable
dataset revision; missing volume is never silently changed to zero. By default,
existing overlapping data raises an error instead of being overwritten. The
optional policies described below can skip covered requests, refresh overlapping
ranges, or fetch only missing portions and merge locally. Fetch requests still
obey Yahoo's availability/retention limits.

Batch fetching can also be used directly without creating a research service:

```python
from datetime import UTC, datetime
from data_pipeline import DataPipeline

pipeline = DataPipeline("data")
report = pipeline.fetch_many(
    ["AAPL", "MSFT"], timeframe="1d",
    start=datetime(2024, 1, 1, tzinfo=UTC),
    end=datetime(2025, 1, 1, tzinfo=UTC),
    skip_missing_ohlc=True,
)
print(report.to_frame())
```

`BatchFetchReport`, `FetchOutcome`, and the standalone `fetch_many(pipeline, ...)`
function now live in `data_pipeline`. Omitting the Python `skip_missing_ohlc`
option preserves the pipeline's registered provider configuration; an explicit
boolean uses a Yahoo provider configured just for that batch. Each successful
ticker is saved independently, even if another fails. Call
`pipeline.fetch_many(...)` (or `research.pipeline.fetch_many(...)` when using a
research service), and import reports directly from `data_pipeline`.
Invalid batch options raise `InvalidDataRequestError`.

`overlap_policy="error"` is the default. Use
`pipeline.fetch_many(..., overlap_policy="refresh_overlap")` to skip requests
whose entire range is already covered by matching active raw datasets, without
contacting the vendor. For a partial overlap, the pipeline expands the fetch to
the union of the request and all overlapping datasets, including any additional
datasets reached by that expansion. A successful validated response becomes
one active raw revision, retaining the old revisions as history. For example,
a request for October 1–10 overlapping stored October 6–15 fetches October 1–15
instead. API date bounds remain inclusive-start/exclusive-end.

Use `pipeline.fetch_many(..., overlap_policy="fetch_missing")` to download only
the uncovered portions of the original requested range. Fully covered requests
are skipped without a vendor call. For example, existing October 1–10 plus a
request for October 1–15 downloads only October 11–15 (with API end bounds still
exclusive). Downloaded bars are merged locally with overlapping or adjacent
active datasets into one new revision. Existing bar values remain unchanged;
the old revisions stay readable by ID. Multiple missing ranges are requested
separately, while the combined result is published atomically after all requests
and validations finish. Any failed range leaves the original datasets active.
An empty range is recorded and other ranges continue: if all return no bars,
nothing is published; if some return bars, those bars are saved with a warning
identifying the empty ranges. No prices or bars are invented for those gaps.
After a merge, an empty internal gap is inside the combined first-to-last span
and is considered covered on subsequent requests; empty leading or trailing
ranges remain outside stored coverage.

Coverage starts at the actual first stored timestamp and extends through one
nominal bar interval after the last timestamp (calendar months for monthly bars),
not through the original request bounds. Daily and longer bars use date labels;
coverage does not infer exchange sessions, holidays, or shortened closing bars.
Gaps between these spans remain uncovered, while this option does not detect
missing bars inside a dataset's first-to-last interval. Each new revision must
contain every previously stored timestamp it supersedes. In refresh mode, failed
or empty responses and incomplete replacements leave the old datasets active.
Concurrent conflicts are reported without overwriting another writer's updates.
Processed datasets derived from replaced inputs become inactive and need
rebuilding in either optional mode.

Reports distinguish `saved`, `refreshed`, `merged`, `skipped`, `empty`, and `failed`.
They include requested bounds, returned first/last timestamps, replaced dataset
IDs, and `fetch_ranges`, a JSON list of exact planned vendor ranges and their
statuses (`pending`, `fetching`, `fetched`, `empty`, or `failed`). `fetch_start/end`
is the envelope of these ranges; it does not imply that intervening stored data
was downloaded again or that a pending range was attempted after an earlier
failure. `row_count` is the total size of the saved revision, while
`fetched_row_count` counts newly downloaded bars. `warning_message` identifies
empty ranges when other ranges succeeded. For a skipped request, `dataset_ids`
lists the covering datasets and both row counts are zero.

The dashboard shows each ticker's planned vendor ranges before downloading and
updates their status as requests finish. Python callers can pass
`progress=callback` to receive the same events: `ticker`, one-based `index`,
`total`, `status`, requested bounds, and `fetch_ranges` with ISO start/end bounds,
status, and downloaded `row_count`. Progress reporting does not change storage
validation or publication.

The dashboard and `quant-research fetch` use the pipeline API directly.
As with other research source changes, this refactor changes the code fingerprint
recorded in new backtests. Existing runs remain readable; comparisons still
require matching fingerprints.

Run one daily strategy over the selected tickers with a shared cash account.

```bash
quant-research backtest --tickers AAPL MSFT --timeframe 1d \
  --start 2024-03-01 --end 2025-01-01 --strategies strategies.example.json \
  --initial-cash 10000 --commission-bps 5 --slippage-bps 5
quant-research list-runs
```

All dates have an inclusive start and exclusive end. The fetch begins earlier
than the backtest because strategies need preceding warm-up history. These are
example historical daily ranges; choose recent ranges for Yahoo intraday data.
`python -m research` also works in place of `quant-research`.

Launch the dashboard from the repository root. Including `src` in
`PYTHONPATH` lets Streamlit watch the pipeline and research packages along
with the dashboard.

```bash
PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}" python -m streamlit run src/dashboard/app.py
```

If a new dashboard version cannot import a name that exists on disk, wait
for any active job to finish, stop the old server with Ctrl+C and run the
command again. A browser refresh can leave older Python modules in memory.
The saved workspace and completed Massive action checkpoints survive a restart.

### Historic simulation

Open **Historic simulation** to practice manual trading with local bars. Pick
**raw** or **processed**, one provider and individual tickers or **All tickers**.
If several processed recipes produce the same interval, choose one for that
interval. **Simulation and chart timezone** defaults to **America/New_York**
and shares the intraday chart's timezone setting. Enter the start date and
24-hour local time including seconds, such as `09:29:59`. Starting cash
defaults to $10,000. **Start new simulation** freezes
the selection and its active revision IDs, including the current membership of
an all-ticker selection. Starting another run saves the previous account
automatically. Invalid settings leave the current run in place.

Change the timezone in **Historic simulation** or **Market data** to update
both views. The sidebar clock, portfolio chart, orders, trades, simulation CSVs
and run history use that zone. Stored instants stay in UTC, so changing the
display leaves the account and available bars unchanged. New York switches
between EST and EDT automatically. For a repeated start time, choose which
occurrence you mean. A skipped local time requires another choice.

**Market data**, its indicators and CSV
exports, **Analysis**, **Screening**, and **Backtest** use only completed bars from the frozen
selection. An intraday bar's label is its opening time. A daily UTC-midnight
label becomes readable at that session's close, including XNYS daylight-saving
changes and early closes. Longer calendar bars open with the first US session
in the period and become readable once the full labelled New York period ends.
Saved resampling schedules supply their own session times. For example, at
11:00 New York time the regular-session 09:30 hourly candle is visible.
The 10:30 candle appears at 11:30. Market data exports and date filters
labelled UTC retain their UTC convention.

Use **Advance time** below the sidebar navigation to move the clock without
leaving your current page. The shortcut and the controls on **Historic
simulation** share the same amount and unit, including across visits. A day
advances exactly 24 hours, including weekends and holidays. The sidebar
shows the new local time, fill count, equity and cash.

In **Market data**, the default date window follows completed bars. When a
new bar closes, the chart follows the latest candle at your current zoom
and updates the indicators you last applied. Draft edits wait for **Apply**.
A manually shortened date range stays fixed. In **Screening**, choose
**Activate screens** to follow the clock in the background. After a restart,
choose **Resume screens** in the same run to catch up to its current clock.
The simulation page summarizes matches, entries and exits. Enable **Record
screening history** to keep decisions between refreshes, including brief
matches during a jump. Finished runs retain their own screening history.
Manual runs keep their original cutoff until you choose **Refresh screen**.
**Analysis** and **Backtest** refresh their available inputs. Start a new calculation to use those inputs
in a report. Existing jobs and saved results keep their original cutoff.

Enter shares (up to eight decimal places) and a limit price to buy or sell.
For a stop-limit order, enter the trigger price too. **Fractional shares and
partial fills require an original order value above $5** (shares × limit
price). For example, 0.25 shares at a $20 limit is exactly $5 and is rejected.
At $20.01 the order qualifies, even if a better price brings the actual cost
below $5. Whole-share orders worth $5 or less must fill in one trade.

Pending buys reserve cash at the limit price for the unfilled shares.
Pending sells reserve the unfilled shares. Cancelling releases the reservation
and keeps all prior fills. A remainder can fill for $5 or less, but a new
fractional order must meet the minimum again. There is no short selling,
borrowing or commission.

- A queued order becomes active at the first stored bar **opening strictly after**
  submission on that ticker's shortest selected interval. The ticket does not
  preview the next timestamp or indicate whether another bar exists. On a
  partially aggregated bar, an order can become active before the first
  underlying observation. The opening quote becomes available only once
  that observation arrives.
- Fills are confirmed **at bar close**, when total volume becomes available.
  A marketable order gets the opening price. Otherwise a touch of the limit
  gets the limit price. A bar already in progress when you submit cannot
  fill that order.
- Buys and sells share the ticker's reported bar volume. Opening matches
  have priority over later touches, with submission order breaking ties in
  each group. Zero-volume bars cannot fill orders. If volume runs out, the
  remainder waits for the next eligible bar. **Trades** shows each fill.
  **Orders** shows the filled and unfilled shares and weighted average price.
- A sell stop triggers at or below its stop price and requires a limit at or
  below the stop. A buy stop uses the reverse conditions. If the opening price
  jumps past both levels, the triggered order waits for its limit. A stop
  crossed within a bar assumes continuous movement through the stop and fills
  there at bar completion. OHLCV cannot establish the exact intrabar path.
- Equity is cash plus the last observed value of open positions. Realized P&L
  uses average cost. The curve records the starting balance, fills, day boundaries
  and advances. During gaps a position can retain a stale mark.

**End simulation** cancels remaining orders and saves the open positions at
their last marks without forcing a sale. **Past simulations** shows the account
curves, holdings, orders, fills and P&L, with CSV downloads. The active account
and finished simulations persist in `historic_simulation/simulations.sqlite`
under the selected research runs directory. Reopening the same data and results
directories resumes the account. Outside results, imports, directory changes,
fetching, processing and deletion are unavailable during a run. Backtests and
saved analyses have separate storage per simulation. After a run ends, open
them under **Saved research from this simulation** in its results.

**Price basis and scope.** Stored raw prices retain their vendor basis. For a
processed series with the built-in split and dividend adjustment, the simulator
removes the effect of actions after the start from the initial price and volume
units. It keeps those units fixed throughout the run. Later actions affect
returns as time advances, with no separate dividend credit or share-count
change. To backtest this type of pipeline, choose **Adjusted-price research**
in **Backtest**. Other processed steps must declare causality. The simulation cannot
undo vendor revisions, reconstruct historical index membership or remove
adjustments already embedded by the source. It limits the dashboard and the
data passed to research code. The local filesystem, CLI and independently
executed Python scripts remain outside that boundary.

### Processing data in the dashboard

Open **Process data**, choose a provider and **Source bar size**, then select
your inputs.

- Use **Tickers to process** and **Raw batches** to choose individual batches.
- Check **Paste a ticker list** to process just the symbols you enter, such as
  `AAPL, MSFT, NVDA`. Spaces and new lines also work. The dashboard ignores
  duplicates, includes every active raw batch for each match and lists skipped
  symbols under **Skipped tickers**. Use exact case for Massive and Databento.
  Yahoo symbols are converted to uppercase.
- Check **Select all available tickers** to include every active raw batch for
  that provider and bar size. Uncheck it to return to your pasted list or
  manual selection.

Check the selection count before previewing or saving. Selecting tickers alone
does not fetch actions or start processing. If you added the adjustment
processor manually, fetch a new snapshot when the selection exceeds its
coverage. A session schedule can be reused across tickers on the same
calendar if it covers all the sessions you want to resample.

To reuse a Massive snapshot, go to **Processing pipeline** and select
**Saved corporate-action snapshot**. Choose the output interval under
**Pipeline for this snapshot**, then click **Load snapshot pipeline**.
The choices come from active processed data for the source bar size.
With 15m input, for example, you can load a saved 1h or 4h pipeline with
its exact session schedule. Loading replaces the current steps while
keeping your selected tickers. It does not fetch or process data.

#### Massive histories with permanent security IDs

The [December 2026 review](reports/security_history_verified_2026-12-26/README.md)
links each holding to a permanent `SID_` key. In **Process data**, choose
**massive**, turn on **Follow ticker changes**, and load the saved
snapshot **9be574eb8603** as described above. Use **15m** as the source for
15m, 1h and 4h, or **1d** for native daily bars. These recipes include
the reviewed corporate actions and the applicable schedules and exclusions.
All four run offline and use security master `d671700f172e`.

Paste old or current names, dated aliases, or permanent IDs. For example,
`AACI_2025, XRPN` selects one history. Pasting `AACI` selects three separate
histories because different securities used that name. Check **Selected
histories** to see the ticker periods, exchange changes and trade dates.
The [input mapping](reports/security_history_verified_2026-12-26/tickers-2940-final.csv)
links all 2,940 downloaded names to their IDs.

In **Backtest** choose **Processed**, **massive** and **Adjusted-price
research**. When using several intervals, enable **Choose pipelines by
timeframe** and select the permanent-ID pipelines with the same snapshot.
Only one date-compatible security may match a typed name. Choose its dated
alias or ID if the name is ambiguous. A position, working order and
indicator history all use the same ID across a documented ticker change.
Strategy code that tests a symbol string should use the ID. The ticker
history in saved results is retrospective.

Splits change historical price and volume units. Gross payouts and priced
distributions enter returns through prices. A backtest does not issue
separate dividend cash, warrants or new positions for spin-offs. Some
distribution valuations use the ex-date open or close, so they can be
unavailable at an earlier intraday decision. See the [review and exceptions](reports/security_history_verified_2026-12-26/REVIEW.md).

The [December 26 cleanup](reports/massive_processed_cleanup_2026-12-26/README.md)
kept the four Massive pipelines for `9be574eb8603`. Older snapshots such as
`d708fcbe2e34` no longer appear in the processed data selector. Their
corporate action records remain on disk. To browse dated raw inputs, turn
off **Follow ticker changes** and keep **Use separate histories for
reused tickers** on. Turn both options off for the original vendor inputs.

#### Fetching actions and processing vendor inputs

For Massive bars, **Adjust splits and cash dividends with Massive**
is on by default. You can preview and save with just this step. It runs before
any filters or resamplers you add. Turn it off to run only your own steps.
Loading a saved dashboard recipe restores its exact settings, including
older recipes that leave prices unadjusted.

Set **Corporate-action workers** to control how many tickers download in
parallel. The default is **8**. Choose 1–32, with 1 for sequential requests.
This setting is separate from the worker count on **Fetch**. Both automatic
and manual Massive adjustments show completed, cached and failed counts,
download speed, tickers per minute, elapsed time and estimated finish.
The estimate covers action fetching only and excludes cached hits from the
download rate.

Add processors in execution order and edit their settings. Steps can be
reordered or removed. **Preview processing** runs the entire selected input and
shows input/output counts plus the first 100 rows without saving datasets.
For more than 20 tickers, the summary includes all results and **Preview ticker**
lets you inspect one pair of before and after tables at a time.
**Process and save** commits each ticker independently and leaves raw bars
unchanged. The processing panel shows how many tickers were saved, reused or
failed, the processing rate, elapsed time and estimated finish. This stage
starts after action retrieval. The worker setting controls downloads only.

Use **Stop processing** to stop between tickers. The Streamlit toolbar's
Stop control also takes effect at a ticker boundary. Completed outputs stay
available. A stopped save writes a partial report under
`<data-dir>/processing_reports/`. To resume, keep the same raw selection and
recipe and click **Process and save** again. After restarting the dashboard,
load the saved pipeline to reuse its exact action snapshot. A new snapshot
can change the pipeline ID even if the price adjustments look identical.

Before skipping a ticker the pipeline checks the exact active input IDs,
the recipe fingerprint and the stored files' checksums. A verification failure
is reported for that ticker. Preview always calculates fresh samples.
During a batch, short groups of tickers share a database connection. Actions
are indexed by ticker and their adjustment factors are computed once for
each relevant date range and timestamp convention.

The catalog stores each processed revision's recipe by fingerprint. Keep
`<data-dir>/metadata/pipelines/` with `metadata/catalog.duckdb` when backing
up or moving the store. A missing or damaged recipe fails verification.
Older catalog entries with inline recipes remain readable.

Use **Save pipeline recipe** to name and reuse an ordered configuration. Draft
steps, parameter edits, source selections, recipes, and the last save report are
stored per data directory in `.local/market_workspaces/`, including across new
dashboard sessions. Preview tables stay in the current session and disappear
when their inputs or configuration change. Recipes include exact processor
versions and effective configuration; identical configurations share a pipeline
ID even if their display name changes.

To strip bars outside a recurring clock window, add **Filter by time window**
(`filter_time_window`, version `1`). Configure **Start time (inclusive)**,
**End time (exclusive)** as local times such as `09:00` and `16:00`, and choose
**Window timezone** (default `America/New_York`). This keeps bars whose start
timestamps satisfy `09:00 <= local time < 16:00` on each date. Named timezones
handle daylight-saving offsets automatically; retained timestamps remain UTC
and their OHLCV values stay unchanged. The filter supports intraday bars only.
An end earlier than the start crosses midnight; equal times keep the full day.
If no bars match, processing reports the empty result instead of saving an empty
dataset. The fixed window does not infer holidays or early closes.

Place this step **before resampling** when removing unwanted hours. Filtering
uses bar start timestamps and does not split bars: a 09:00–10:00 bar is removed
by a window starting at 09:30, including its regular-session portion. A retained
bar that crosses the window's end stays whole. Accurate partial-bar trimming
requires finer input data. The subsequent resampler still requires bars aligned
to its own session opening and checks session completeness.

Python callers can import the class from its module:

```python
from datetime import time
from data_pipeline.processing.processors.time_window import TimeWindowFilter

window = TimeWindowFilter(start_time=time(9), end_time=time(16),
                          timezone="America/New_York")
processed = pipeline.process(raw_id, processors=[window])
```

For **Resample OHLCV**, choose inclusive session dates and a calendar from the
searchable dropdown, then select **Exchange regular hours** or **Custom session
hours**. The dropdown discovers calendars from the installed `exchange_calendars`
library, groups aliases under their canonical name, and offers calendars with
continuous sessions for the chosen dates. Examples include `XNYS` (also used by
the library for aliases such as `XNAS`), `XLON`, `XTSE`, and `XASX`. Calendars with
scheduled intraday breaks, or unavailable date coverage, are excluded with the
reason shown in **Calendars unavailable for these dates**. This is support for
the library's modeled schedules; consult the provider's bar conventions when
matching data to a calendar.

**Exchange regular hours** uses the calendar's exact openings, closings, holidays,
and early closes. **Custom session hours** uses its trading-date list and
holidays, but replaces opening and closing times with the local times you enter.
Choose a named timezone, initially the calendar's timezone, so daylight-saving
offsets are calculated separately for every date. Custom hours override early
closes as well; edit individual session JSON entries if a date needs different
hours. Select **Previous calendar day** when the opening belongs to the evening
before the session label. A closing clock time at or before the opening clock
time closes on the following day; equal times mean a full day. Ambiguous or
nonexistent local times at daylight-saving transitions are rejected explicitly.

Click **Generate session schedule** to apply those controls. Editing generator
controls alone leaves the current schedule unchanged; the JSON is the actual
processor configuration and remains directly editable. Generated timestamps
are UTC. For example, 04:00–20:00 America/New_York on 2024-10-11 becomes
08:00 UTC that day through 00:00 UTC the following day. Settings persist across
page navigation and new dashboard sessions.

**Resample OHLCV** converts hourly bars into daily OHLCV. Its incomplete-session
policy can raise or drop; out-of-session and off-grid bars are always rejected.
Custom hours do not split mixed regular/extended-hours bars or repair alignment:
input must already match an hourly grid anchored to the configured opening.
The schedule is part of the saved pipeline identity. Review it when applying a
saved recipe to different dates. These calendar choices apply to processing;
the dashboard's Backtest page still uses XNYS and requires resampled session
boundaries to match its calendar.

For Massive `15m` data, choose **Regular hours: 15m to 1h** or
**Regular hours: 15m to 4h**. Generate the session schedule, preview and save.
To build both, remove the first resampler and repeat with the other one on
the same raw inputs. See [15-minute resampling](#regular-hours-15-minute-resampling).

For regular-hours daily bars from minute data, add **Regular hours: 1m to 1d**
(`resample_regular_hours_1d`, version `1`). Generate the session schedule, preview,
then save. This processor enforces XNYS regular hours, including DST, holidays,
and early closes; pre-market and after-hours minutes are excluded and reported.
It produces one daily OHLCV bar per symbol/session, labeled at midnight UTC.
**Incomplete sessions** defaults to `raise`; `drop` omits affected days, and
`aggregate_available` uses observed minutes with a warning. See
[minute-to-daily resampling](#regular-hours-minute-to-daily-resampling) for details.

Saved outputs have **Open in Market data** and **Use in Backtest** shortcuts.
Market data's processed layer and Backtest's processed source let you choose a
specific named pipeline. In Backtest, enable **Choose pipelines by timeframe**
when the strategy needs outputs from different recipes. Backtest remembers
selections and date/time bounds and checks the requested tickers and warm-up
against each selected pipeline. A shortcut initially selects the output's full
date range, so adjust the backtest start to allow the strategy's warm-up bars.
Backtest manifests record pipeline settings, processed revisions, and raw-parent
revisions. Keep the raw parent files for processed backtests: preflight verifies
their checksums and contracts as well as the processed output. Processed charts
can still be viewed after their raw parents are deleted. Transformed prices have
a distinct price-basis label in saved results.

### Saved Market data workspace

Choose **Layer**, **Ticker**, and **Data series** in the first row. Open
**Ticker** and type to search. Set **Start date**, **End date**, and
**Display timezone** in the second row. Hover over **?** for details.
Use **Source & revisions** to change providers or open a specific revision.

Candlesticks, volume and any applied indicator panels appear together directly
under the date controls. Scroll below the chart for **Dataset metadata**,
**Reload analyses**, and **Chart logic**.

Market data automatically remembers its provider, ticker selection,
series/timeframe, revision, date window, timezone, selected chart logic instances,
logic settings, original-bar page, and expanded sections. Returning from another page
or reopening the dashboard restores those controls. Calculation parameter edits are
saved when committed in their inputs, even before **Apply**; results continue
to use the last applied calculation settings. Removals also remain pending
until Apply. Display settings are saved separately per instance and update
the existing chart immediately, including while calculation edits are pending.

Each data directory has a separate workspace in `.local/market_workspaces/`.
The latest applied result bundle is saved as compressed JSON and restored without
recomputation only when the source contents, selection, applied parameters, and
logic versions still match. Outside historic simulation, changed data requires
**Apply**. Missing logic modules
retain their saved configurations with a warning; remove or restore them before
applying. Unavailable dataset selections fall back to available options. Sidebar data and
runs directories are remembered too. These project-local files are ignored by Git.

Chart zoom, pan, and drag mode are remembered in the same browser for the most
recent 32 chart identities. Reopening the same data at the same dashboard address
restores that view. Changing datasets starts a fresh view. Within a simulation,
advancing the clock preserves the zoom span on the selected series. Browser
storage must be available for chart-view persistence.

### Dynamic chart logic

The **Chart logic** panel supports any number of independent analysis instances.
Choose a logic, click **Add logic**, configure it, and click the shared **Apply**
button. Add the same logic again to compare parameter sets. **Remove** changes
only the draft; Apply removes its output. Apply with no selected logic clears all
analysis overlays. Original candles, volume, and navigation remain available.

Apply validates all configurations before calculating. Calculations use original
selected bars, never grouped display candles or the zoom window. Each logic is
cached independently by its version, settings, and verified source contents.
Successful results remain available if another calculation fails; the failed
logic's old output is cleared and its error is shown. Chart navigation changes
only bounded display samples. Results include each instance's applied settings.
Finding navigation and viewport loading refresh only the chart section, reusing
the verified snapshot and prepared layers instead of rebuilding the entire page.

After Apply, **Chart display and filters** appears below **Chart logic**.
Every logic has a **Show on chart** toggle; plugins can provide their own display
settings in the same panel. Display changes never call `calculate`, alter the
complete saved result, or enter its cache key. Hiding, filtering, or showing a
result again takes effect immediately and preserves zoom. Invalid display
settings show an error and retain the last valid display. Calculation drafts
remain independent and still require Apply.

Trend's λ control is a searchable multiselect populated from the actual accepted
results, not a JSON editor or a guessed grid. Options stay available when other
filters hide the matching lines. **Show all λ values** bypasses the selection;
turn it off to select individual suggestions. An empty selection deliberately
hides λ-derived lines and produces an explanatory message. Redundancy and slope
filters are also display settings. Open-price bands have separate upper, lower,
and opening-reference visibility toggles.

Saved configurations from the earlier combined-settings interface are split
into calculation and display settings automatically. Older result snapshots
may contain only filtered overlays, so they require one Apply to rebuild the
complete archive. Subsequent display changes and restored complete results do
not rerun analysis.

**Open price bands** defaults to 5% above and below each bar's own open, so intraday
bands follow the opening price of each bar (including Databento 30-minute bars).
Its reference can instead be the session open or the first selected bar's open.
Saved configurations keep their reference: to change existing flat daily bands,
set **Open reference** to `each_bar` and click **Apply**. For intraday
session mode, regular hours follow the XNYS exchange calendar, including holidays,
DST and early closes. Extended hours use the explicit US-equity convention of
04:00–20:00 New York time (17:00 close on early-close days). The display timezone
never changes the reference. A session needs its actual opening bar in the
selected data or the available earlier history from the same source; missing
opens are reported and skipped, never replaced with the first visible bar. Daily bars use the
provider's daily open; extended-hours opens cannot be inferred from daily bars.
Weekly/monthly bars support first-bar and each-bar references. Session outputs
do not connect overnight.

### Flat analysis

Choose **Flat analysis** in **Market data** or **Analysis** to find periods whose
candles all fit within a narrow horizontal price band, including every high and
low. The default maximum total width is 2% of the band's midpoint, with durations
from 20 to 200 observed bars, inclusive. For example, low 99 and high 101 give
midpoint 100 and total width 2%. These are illustrative settings, not validated
trading thresholds. Both durations are integers, with maximum strictly greater
than minimum. The same registered `flat` logic runs on both pages using selected
completed bars; historical analysis considers the entire selected date range.

At each evaluated endpoint, the earliest qualifying start wins. The default
summary works backward from the latest endpoint and retains strictly disjoint
periods, moving to the bar before each retained period's start. It supplies
**Flat periods** and **Flat summary** tables; Market data also draws horizontal
lower, midpoint, and upper lines bounded by each period, with display-only
visibility controls. Analysis uses its existing
multi-ticker text/table and saved-run workflow.

Each endpoint result is causal, but later bars can change which periods the final summary
selects. Use a historical prefix or `replay` for decisions as of an earlier bar.
Large opposing moves cannot cancel through averaging; drift qualifies only while
all prices remain within the band. Candle heights need not be equal. Monotonic
queues find endpoint periods in linear time, with compact results. A long flat
history can produce adjacent periods capped by the maximum duration.

Restored older flat selections migrate to the new band definition in their draft
settings, retaining duration limits and replacing slope bounds with a default
2% total width. Review the changed definition and width, then click **Apply** or
**Run analysis**. Applied snapshots and saved batch results retain their original
settings and outputs.
See [Flat analysis](docs/flat_analysis.md) for formulas, selection semantics,
Python APIs, and scaling limits.

### Flat-period bar statistics

On **Analysis**, add **Flat-period bar statistics** to count red bars whose high
is above or at/below a configurable percentage of open, and all flat-period bars
whose high is above that threshold. Enter **102** for `high > open × 1.02`.
The analysis reuses the flat detector's settings and disjoint periods, counts
each bar once, and reports close-to-close return volatility within those periods.
Results include both the full selected range and the last calendar month ending
at the latest completed source bar, with recent window dates shown explicitly.
Ticker summaries and period details support the existing save/reopen workflow.
See [Flat-period bar statistics](docs/flat_bar_statistics.md) for the definitions.

### Private research analyses

Reusable analysis infrastructure, indicators, and trend analysis now live under
`research.analysis`. Import trend analysis from `research.analysis.trend`.
Import indicators from `research.analysis.indicators`.

Write ordinary decorated Python functions in the ignored root package
`secrete_analysis/analyses/`. Typed settings become dashboard controls; scripts
can use aligned indicator/trend helpers and return custom text, tables, points,
lines, bands, and navigation events. Add multiple instances through **Chart logic**
and click **Apply**. Layer display changes reuse calculated results. Above the
chart, use the searchable findings, **Previous**/**Next**, or select a signal
table row to jump to the corresponding bars.

The local `ma_rsi_example.py` demonstrates configurable MA crossovers, RSI, and
optional causal trend confirmation. A generic copy is tracked under
`examples/secrete_analysis/` for fresh checkouts. **Reload analyses** discovers
scripts and imports edits; script/helper fingerprints invalidate stale results
while preserving configured instances. Private Python runs with application
permissions and should come from trusted local authors.

Use **Screening** to check conditions across tickers at completed bars.
Pair [examples/alphas.py](examples/alphas.py) with
[examples/screens.py](examples/screens.py), select **Daily uptrend** and choose
**Run screen**. The page separates matches, nonmatches and unknowns. You can
[define your own screens](docs/screening.md) using the same alpha files as Backtest.
Reports and CSVs show the exchange ticker at each decision. Periods spanning
a rename show both tickers. Sort a result table by clicking a column heading,
then select rows with the checkboxes. Shift-click a second checkbox for a
range, or use the header checkbox for all rows. **Send to Market data** pins
only the selected tickers at the top of the **Ticker** dropdown in table
order. Choose **Remove ticker highlight** to restore alphabetical order
and keep the current chart.
Select **Additional screens** to share market data and alpha calculations.
Choose **Activate screens** to follow new local data or the simulation clock.
[Active screens](docs/screening.md#active-screens) track changes and show the
inputs behind each decision. **Resume screens** restores a saved selection
and rechecks the market data before displaying the results.
[V4 checkpoints](docs/screening.md#reusing-calculations-after-a-restart) let
both single and batched screens reuse calculations across restarts and edits.
[Incremental screening](docs/screening.md#incremental-refreshes-in-v23)
checks each selected file's checksum and prepares only newly completed
bars on verified advances. Expand **Screening performance** to see source
verification time, schema reuse, price rows loaded and alpha calculations.

Use **Historical screening** to study a date range and extend it as new data
arrives. **History** shows recorded and reconstructed decisions. **Performance**
and **Compare** measure forward returns against the eligible tickers at each
decision. **Use in Backtest** applies the definition to the historical universe.
See [screen history and returns](docs/screening.md#screen-history-and-returns),
[strategy integration](docs/factor_backtesting.md#reuse-a-screen-from-screening)
and [V5 measurements against V4](docs/screening.md#v5-benchmarks).

The **Analysis** page runs these same scripts across multiple local tickers,
without charts. It shows overall metrics, ranked ticker summaries, and individual
text/table results. Counts are summed automatically; other metrics and ratios
can be configured in **Summary settings** without changing scripts. Runs are temporary
by default. Click **Save analysis** after a run finishes to keep it
under `<runs directory>/analysis/`. Reopen it through **Saved analysis run**,
or use **Delete analysis** to remove the selected saved run. Market data continues
to save only its latest workspace snapshot. Concurrency is bounded, and stopping a batch preserves completed results.

**Strict data validation** defaults off for Yahoo screening and on for Databento.
You can override either default; choices are remembered separately per provider
and saved with each run. Both modes check stored-file checksums and OHLCV values.
Strict mode additionally rejects missing, off-grid, or unfinished bars against
the selected regular-session calendar (default `XNYS`), including all supplied
indicator initialization history and the exact raw inputs of processed bars.
Extended-hours bars do not match that regular-session grid; use an appropriate
regular-hours processing recipe or turn strict validation off for screening.
Failures stop the affected ticker before its analyses run, with timestamp details.
Results show validation status and any recorded screening omissions. Older saved
runs remain identified as unchecked; opening them does not retroactively validate them.

These checks establish structural and scheduled coverage consistency. They do
not prove that a vendor's otherwise valid prices or volumes match actual trades.

See [Writing research analyses](docs/analysis_scripts.md) for the toolkit,
result builders, history/alignment rules, and running the same scripts from
research without the dashboard.

### Technical indicators

Market data includes these independently configurable chart logics:

| Logic | Calculation settings | Outputs |
| --- | --- | --- |
| Moving average | SMA/EMA/WMA, period, price source | Average |
| RSI | Period, price source | RSI |
| MACD | Fast, slow and signal periods, price source | MACD, signal, histogram |
| ATR | Period, normalized percentage option | ATR or normalized ATR |
| Bollinger bands | Period, upper/lower deviations, price source | Middle, upper and lower bands |
| ADX | Period | ADX, +DI, −DI |
| Stochastic | Lookback, %K smoothing, %D period | Slow %K and %D |
| OBV | Price source | Cumulative signed volume |

Use **Add logic** and **Apply** as above. Multiple instances can compare, for
example, RSI(7) with RSI(14), or SMA(20) with EMA(50). Indicators appear in
panels below price and volume. Moving-average instances share one **Moving averages**
panel and vertical scale, so different periods or types can be compared for
crossovers. Each retains its own settings, color, visibility and table; hover
labels identify the average type, period and price source. For a 20-day/60-day
comparison, use daily bars with periods 20 and 60. Other indicators, including
Bollinger bands, retain separate panels.
Horizontal pan and zoom stay synchronized; each panel has its own vertical
scale. Colors, line widths, individual series visibility, and supported reference
levels update through **Chart display and filters** without recalculation.
MACD also has separate positive/negative histogram colors.

Calculations use completed original bars and available earlier bars from the
same selected data source/revision for initialization. Earlier bars do not
appear in the selected chart or result tables. Missing earlier history is not
downloaded automatically: values remain null until enough bars are available.
The result metadata records the actual history start, initialization count,
parameters, units, warmup, and algorithm/backend versions. Recursive indicators
depend on their starting history; adding earlier history can change their
values. They do not reset at trend analysis's moving-window boundaries.

Full-resolution tables are retained in saved results and shown in pages of up
to 500 rows, initially on the latest page. Chart transport uses bounded samples;
these samples never replace the calculation or table values. Large datasets
with many indicators still require time and memory to prepare and save tables.

Research uses the same standalone `research.analysis.indicators` package, with no dashboard
or network dependency. Install the normal project requirements, which pin
`TA-Lib==0.8.2`, then pass one ordered Polars series:

```python
from research.analysis.indicators import moving_average, rsi, macd, atr

# bars: Polars DataFrame with unique, increasing Date/Datetime timestamps.
# Supply earlier history before calculating, then slice the desired research range.
rsi_result = rsi(bars, period=14, price_col="close")
ema_result = moving_average(bars, kind="ema", period=50)
macd_result = macd(bars, fast=12, slow=26, signal=9)
atr_result = atr(bars, period=14, normalized=True)

values = rsi_result.frame  # source_index, timestamp, value; warmup stays null
settings_and_history = rsi_result.metadata
features = bars.join(
    values.select("timestamp", "value").rename({"value": "rsi_14"}),
    on="timestamp", how="left",
)
```

The package also exports `bollinger_bands`, `adx`, `stochastic`, and `obv`.
Results preserve input row alignment. Research callers provide completed bars
and a consistent price basis; optional instrument/timeframe identity columns
must each contain one non-null value. Required numeric inputs must be finite
and non-null. No forward filling, resampling, or future data is used.

Conventions are explicit: RSI/ATR/ADX use Wilder smoothing; EMA uses an SMA
seed; Bollinger bands use an SMA center and population standard deviation;
stochastic uses simple smoothing; OBV starts with the first bar's volume.
MACD follows TA-Lib's aligned EMA seeds and common signal warmup, so its initial
values need not equal subtraction of two independently seeded EMA calls.
Flat-price RSI is zero. Normalized ATR is `100 * ATR / close`, with zero for a
zero close after warmup. Full per-output warmup and initialization details are
available in `IndicatorResult.metadata` and the public function docstrings.

### Adding a chart logic module

Create one Python file under `src/research/analysis/builtins/`. A concrete
`BaseChartLogic` subclass is automatically discovered, including subpackages.
No registry entry, package export, dashboard branch, or renderer edit is needed.
New modules appear on the next dashboard rerun; restart after editing an already
imported module. Discovery imports trusted local Python code. Broken imports and
duplicate name/version pairs are reported without hiding unrelated logics.

For example, save this as `src/research/analysis/builtins/close_offset.py`:

```python
from research.analysis import BaseChartLogic, LogicResult


class CloseOffset(BaseChartLogic):
    name = "close_offset"
    version = "1"
    label = "Close offset"
    description = "A percentage offset from each original closing price."
    required_columns = ("timestamp", "close")
    config_schema = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "percent": {"type": "number", "default": 5.0,
                        "title": "Offset (%)", "minimum": -100},
        },
    }

    def calculate(self, context, config, progress=None):
        prices = context.frame["close"].to_list()
        return LogicResult(overlays=[{
            "type": "line", "id": "offset", "name": "Close offset",
            "x": list(range(len(prices))),
            "y": [price * (1 + config["percent"] / 100) for price in prices],
            "line": {"color": "#2563eb", "width": 2},
        }])
```

The JSON Schema generates the controls and validates settings. Common numbers,
booleans, choices, strings, optional fields and nested objects use normal inputs;
arrays and maps use JSON editors. Optional schema `x-ui-groups` entries
(`title`, `fields`, `expanded`) organize settings into collapsible sections;
unlisted fields remain available. Override `validate(config)` for constraints
between fields. `supported_timeframes` can restrict inputs. `calculate` receives
`LogicContext` with original `frame`, `timeframe`, source `identity`, `cutoff`,
session timezone and optional supporting data. Use `context.completed_frame`
and `input_policy = "completed"` for closed-bar analyses. Set `uses_cutoff = True`
only if the calculation depends on exact cutoff time beyond bar completion.

Calculation and display settings have separate contracts. `config_schema`
defines settings passed to `calculate`; `display_schema` defines the live
chart controls. Their top-level field names must be distinct. Override `display_schema_for(result)` to populate choices from
the complete result. For suggested array selections, provide `items.enum` for
nonempty choices or `x-ui-options` for a list that may be empty; the dashboard
renders a searchable multiselect. `validate_display(config, result)` handles
cross-field constraints, and `present(result, config)` returns the filtered or
styled view. The framework supplies a defensive copy of the calculated result;
`present` must not call `calculate`, read new source data, or rerun analysis.
No central registry or dashboard branch is needed for these controls.

To put an explanatory message behind a **?** in Market data, set
`result.help_labels[message] = "Calculation method"` in `present`. Use the
exact string from `result.messages` as the key. Unlabelled messages stay
visible, so findings and warnings can appear alongside the tables. The
dashboard rebuilds the hover labels from the saved messages on each display.

For example, add a display-only color selector and presentation method inside
your logic class:

```python
display_schema = {
    "type": "object", "additionalProperties": False,
    "properties": {"color": {"type": "string", "default": "blue",
                             "enum": ["blue", "green", "orange"]}},
}

def present(self, result, config):
    for overlay in result.overlays:
        overlay.setdefault("line", {})["color"] = config["color"]
    return result
```

Return the **complete, unfiltered** calculation as a `LogicResult` with
JSON-compatible `overlays`, optional `tables`
(`{"name": "Results", "rows": [{...}]}`), `messages` (strings), and optional
`data` (a JSON object containing any additional archive needed by `present`).
Supported overlay primitives are:

| Type | Coordinates | Purpose |
| --- | --- | --- |
| `line` | ordered `x`, matching `y` | Curves or horizontal segments |
| `markers` | ordered `x`, matching `y` | Events or isolated levels |
| `bar` | ordered `x`, matching `y` | Histograms |
| `band` | ordered `x`, `lower`, `upper` | Shaded envelopes |
| `log_line` | `start_index`, `end_index`, `slope`, `intercept` | Exact exponential fitted curves |

Coordinates refer to original selected bar indices, starting at zero. Each
primitive requires a locally unique `id`; the framework namespaces IDs by logic
instance. Optional `name`, `line`, `marker`, `fillcolor`, and `hovertemplate`
control appearance. Styles use scalar values per primitive, not per-point arrays.
Use null `y` values to disconnect line segments (both band
boundaries must share nulls). The renderer clips and bounds array samples for
transport without changing cached calculations. Keep descriptor counts bounded
by combining related series with gaps rather than creating one trace per bar.
`log_line` evaluates `exp(intercept + slope * (x - start_index))`.

To place primitives in a synchronized panel below volume, add the same
`"panel": {"id": "momentum", "title": "Momentum", "range": [0, 100]}`
declaration to each of them. The optional `range` fixes that panel's vertical
scale; omit it to autoscale from visible values. Panel IDs are local to each
logic instance by default. Set `"scope": "logic"` inside the panel declaration
to share that panel across instances of the same logic name and version.
All primitives sharing one ID must declare identical panel
settings. Panels appear in first-use order. Primitives without `panel` remain
on the price chart. Hiding every primitive in a panel removes that panel while
preserving horizontal navigation.

Bump `version` whenever calculation or parameter semantics change, and
`result_version` when the saved archive representation changes. All saved
results are declarative JSON, not pickled Python objects. New kinds of plots or
new input-source capabilities require a framework extension; new calculations
using this contract require only their module.

### Causal historical trend analysis

On **Market data**, choose **Trend analysis** under **Chart logic**, click
**Add logic**, adjust its settings, then click **Apply**. This describes the original close
prices in the selected ticker/provider/revision/date range; it does not forecast
returns. The chart's zoom and pan only change the view. They never refit a trend
or analyze display-grouped candles. Every eligible endpoint in the selected
history is analyzed using only observations at or before that endpoint. Discovery,
volatility normalization, scoring, and tail diagnosis all use that same prefix.
Results therefore have different end dates, rather than all ending on the last
selected bar. Broad and local trends may disagree at any given endpoint.

The chart shows every accepted interval except those matched by the redundancy
rule, including overlapping long and short trends when they remain distinct.
**Redundancy tolerance (%)** defaults to **5%**. For each pair of same-direction
intervals, the comparison resolution is
`max(minimum bars, percentage / 100 * shorter length)`. **Minimum redundancy
resolution (bars)** defaults to **5** and is saved with the other settings;
set it to **0** to use only the percentage. The minimum applies to both rules.
Length counts source bars including both endpoints. Boundary distances
are compared inclusively against that resolution without rounding. **Boundary
matching rule** offers **and** (the default), which requires
both start and end differences to be within the resolution, or **or**, which requires only one. OR can suppress different trend scales that
share a start or end, even at 0%. With both the percentage and minimum set to
zero, AND only matches identical boundaries and OR matches either exact boundary.

Selection is greedy in chronological order of the ending bar. Within the same
ending bar, ties favor higher clarity, then longer intervals, then the interval
ID. A candidate matching any already retained interval becomes redundant and
references the earliest-ending match, using the same tie-breakers. With unchanged
settings and earlier records, appending later endpoints cannot replace earlier
selections, even when a later trend has higher clarity. Trends become available
after their ending bar closes; chart timestamps label bar starts.
Only retained representatives participate, so matches never chain through a
redundant interval. This display choice does not refit, merge, or rewrite any
analysis. The table retains every accepted
interval with **On chart** or **Redundant** status and a reference to its
representative. Rejected candidates are **Uncertain** in the diagnostics table,
with the reason they failed acceptance.
Enable **Show redundant trends** in **Chart display and filters** to include
redundant intervals immediately, without rerunning analysis. It is off by default. The
table keeps their **Redundant** classification and representative reference,
while **On chart** reflects their current visibility. Uncertain candidates are
not plotted by this option.
**Show all λ values** is enabled by default. Turn it off and choose one or more
**Selected λ values** from the searchable suggestions to show only intervals
discovered at any selected penalty immediately. An empty selection hides λ-derived lines; enable
**Include trends without λ** to include tail-derived intervals. Filtering applies
after redundancy selection and keeps line colors. All results remain
in the table, with **On chart** reflecting visibility and **Filtered out** marking
hidden non-redundant intervals.
**Slope filter** defaults to **all**. Choose **positive** (`slope > 0`),
**negative** (`slope < 0`), or **range** with inclusive minimum and
maximum bounds. Bounds use signed fitted **log-price change per source bar**, shown
in the table and hover; this differs from the unsigned **Normalized slope** score.
For example, `0.001` corresponds to approximately `+0.10005%` per bar. Custom bounds
are retained when switching modes; zero matches only All slopes or a range containing
zero. A trend must pass both the λ and slope filters and the redundancy visibility
setting. Display changes take effect immediately and preserve chart navigation.
Invalid ranges show an error and retain the last valid display; they do not
change calculation settings or discard the complete results.

Intervals carry all numerical **lambda (λ)** penalties that discovered their
boundaries, together with their penalty-grid levels. A single boundary can be
discovered at several penalties; it is still one interval. Each line's color is
determined by its smallest λ, and hover shows all its λ values alongside the
interval, direction, clarity, rate, robustness, and tail diagnosis. Colors stay
consistent when zooming or panning. A candidate discovered only by tail diagnosis
is labeled as such and uses a separate neutral style, because it has no
segmentation λ. Every endpoint uses the same fixed numerical λ grid, built once
from configuration before historical analysis. **Starting λ** (stored as
`penalty_multiplier` for compatibility) is the first value, **Penalty grid step**
sets the multiplier between values to `2 ** step`, and **Number of λ levels**
sets the grid size (1–256). Defaults are starting λ **1**, step **1**, and **20**
levels: 1, 2, 4, ..., 524288. For example, starting λ 2.1, step 3, and 4 levels
produce 2.1, 16.8, 134.4, 1075.2 at every endpoint. No price data, endpoint bar count, or future observations
determine the grid, and it is not shortened when multiple levels choose the
same interval. The configured largest λ does not guarantee a no-split solution;
increase the level count if you want to test larger penalties. Volatility
normalization still uses each endpoint's own available data.
Adding observations can change which archived intervals represent nearby
results on the chart, but cannot change an earlier interval's metrics or λ
provenance when its inputs and configuration are unchanged.

Trend settings now belong to each selected logic instance and are saved in the
Market data workspace, including unapplied drafts. The old
`.local/trend_config.json` remains a compatibility input during the first
workspace migration; applying chart logic does not overwrite it. Existing trend
selections, draft settings, λ/slope filters, and compatible analysis snapshots
migrate automatically. An incompatible snapshot requires Apply. Adding multiple
trend instances allows different configurations on the same chart.

**Window advance and overlap (bars)** (stored as `max_history`) sets H, with a
default of 2,000 and a maximum of 100,000. Analysis windows hold up to **2H**
observations and advance by **H** after reaching their end. For H = 2,000, the
windows cover bars 1–4,000, 2,001–6,000, 4,001–8,000, and so on. At each shift,
segmentation is rebuilt for the overlapping H bars, then extended incrementally
for each new endpoint. Previously published endpoints are not recalculated or
replaced in the archive. The initial window grows from the minimum segment
length; after a shift, context grows from H+1 to 2H bars, including the current
bar. H is no longer a strict per-endpoint lookback limit. Segmentation,
volatility, scoring, and tail diagnosis use the same active window prefix,
never observations after the endpoint. Dropping context at a window shift can
change the discovered trends. Windows are anchored to the first selected input
bar, so changing the selected history's start can also change later results.

At least eight observations are required for a segment. Every eligible endpoint
in the selected history is analyzed; progress counts new endpoints, excluding
overlap rebuilding. Larger settings increase computation and memory use, and
window shifts can pause progress while their context is rebuilt. Version 5
results use these window semantics; saved version 4 trend settings are staged
for the new version and require Apply to recalculate their results.
Bars with potentially unfinished periods are
excluded: intraday bars wait their nominal duration; calendar bars wait until
their labelled period ends in America/New_York. This conservative policy can
delay inclusion of shortened session bars or an already closed daily session.
The current stored values are not guaranteed to be point-in-time vendor data;
later vendor revisions or adjustments can change a fresh historical analysis.

The independent package accepts an ordered single-series Polars dataframe with
timezone-aware timestamps and positive finite prices:

```python
from research.analysis.trend import TrendConfig, analyze, analyze_current

result = analyze(
    frame,
    timestamp_col="timestamp",
    price_col="close",
    config=TrendConfig(clarity_threshold=0.70, penalty_multiplier=1.2),
)
print(result.to_frame())

# Optional: only structures ending at the latest selected observation.
current = analyze_current(frame)
```

The package has no dashboard, fetching, storage, or market-calendar dependency.
Callers supply completed observations. An optional `as_of` truncates input at a
timestamp before any estimation. Input rows must have unique increasing
timestamps; the package does not fill gaps or alter the dataframe. Source-row
indices remain relative to the supplied frame, including analysis-window
offsets. `analyze` / `analyze_history` return the historical archive;
`analyze_current` returns one endpoint's snapshot using the same window boundaries
as historical analysis of that input prefix. `replay` yields independent
current snapshots for requested review dates. Historical interval IDs include
their start and end indices; they are stable within the same source frame.

The estimator proposes variable-length intervals using penalized piecewise
log-price regression at multiple resolutions. It combines ordinary regression,
Theil–Sen slope, chronological ordering, and directional efficiency with default
weights 0.25/0.20/0.35/0.20. Separate magnitude, direction-agreement, and boundary
robustness gates control acceptance. Tail diagnostics distinguish recent slope
changes, flattening, level changes, countertrends, and young abrupt counter-moves.
All candidates that pass acceptance remain in the analysis archive; redundancy
is classified only for display. The older `dedup_ratio` setting is accepted for
saved-settings compatibility but no longer removes intervals. Fitted curves use a robust
log-price slope and median residual intercept, and end at their own observed
endpoint. Future prices are never used to find an earlier interval's boundaries.

Clarity is an engineering score, not a probability or a significance test.
Unclear does not mean sideways. No detected tail change does not confirm future
continuation. Estimated starts describe the structure visible at the analysis
endpoint; they are not historical detection dates. Thresholds are starting
settings for visual development, not validated market constants. Use historical
prefixes, inspect charts before revealing overlays, tune one parameter family
at a time, and reserve later untouched periods for frozen-configuration review.
No labeled training dataset is required.

Open the local URL printed by Streamlit. The sidebar selects **Market data**,
**Analysis**, **Screening**, **Fetch**, **Process data**, **Backtest**, **Historic simulation**, **Saved runs**, or
**Delete data**, and the data/results roots. Dataset
charts have candlesticks, volume, drag/scroll zoom, an overview navigator and reset
controls. Charts open on the latest 50 bars (or all bars for smaller datasets);
use **All history**, **Latest 50**, or the overview's period sliders to navigate.
Candle hover includes OHLC and volume. The horizontal axis advances by actual
stored bars, compressing nights, weekends and other empty periods. Zooming and
panning fit the price and volume scales to visible bars; candle widths follow
the zoom level.
Real timestamps remain on the labels and in hover text. Recorded omissions
appear at compressed boundaries with their timestamps in hover text.
The chart uses the installed Plotly bundle without a CDN. Close views show original
bars. Wide views use explicitly labelled **display-only summaries**: first open,
maximum high, minimum low, last close, and summed volume. Hover identifies the
source period and bar count. Intraday groups respect America/New_York trading
dates and missing intervals; wider daily/calendar-week summaries retain stored
extended-hours data. No bars are filled, and stored data, exports and backtests
are unchanged. Intraday display timezones are selectable; daily timestamps remain
session-date labels. Recorded omissions appear below the chart. Use **Show
omission details** for individual records and **Dataset metadata** to check
whether omission history is available.

When you return to **Market data** in the same session, the dashboard reuses
the ticker list and requests the last visible window for the same chart.
Catalog changes, switching layers or changing **Include historical revisions**
refresh the list. Historic simulations always check which bars have closed
at the current simulation time.

The browser receives at most 2,000 candles including nearby buffers, plus a small
full-history overview. Moving to earlier data replaces the old window and evicts
its distant tail. Navigation is debounced, stale replies are ignored, and the
previous chart stays visible while a new window loads. The server still reads
and verifies the selected stored data; it retains prepared snapshots in a per-session
LRU cache capped at four entries and 64 MiB. Deletion, replacement and file-integrity
checks are never bypassed by this cache. **Show original bars** loads a paginated
table (500 rows per page). CSV creation is deferred until download and reads the
verified original data again.

The same workflow is available from an interactive Python session:

```python
from datetime import UTC, datetime
from research import Research, UnifiedStrategy
from research.backtesting import ExecutionSettings

research = Research("data", "runs")
start = datetime(2024, 3, 1, tzinfo=UTC)
end = datetime(2025, 1, 1, tzinfo=UTC)
strategies = [UnifiedStrategy(execution_timeframe="1d")]
report = research.preflight(["AAPL", "MSFT"], strategies=strategies,
                            start=start, end=end, timeframe="1d")
print(report.to_frame())  # Empty when no blocking issues were found.
run = research.backtest(["AAPL", "MSFT"], strategies=strategies,
                        start=start, end=end, timeframe="1d",
                        settings=ExecutionSettings(commission_bps=5, slippage_bps=5))
print(run.comparison)
restored = research.load_run(run.run_id)
```

### Fetch, store and backtest the same interval

The Yahoo workflow supports `1m`, `2m`, `5m`, `15m`, `1h`, `90m` and `1d`.
Use the same interval when fetching and backtesting: AAPL `1m`, `15m`, `1h`
and `1d` are separate local series. `60m` is normalized to `1h` everywhere,
including CLI arguments; it cannot bypass overlap protection.

The dashboard uses provider dropdowns, with no free-text provider names.
**Fetch** lists registered providers and offers their declared intervals supported
by the dashboard. **Market data** and **Backtest** list providers present in the
local catalog, so stored data remains usable even if its adapter is no longer
registered. Each view or backtest uses one provider; histories are never combined
across providers. Yahoo’s missing-OHLC option appears only for Yahoo. New adapters
should declare `supported_timeframes` and be registered before launching the dashboard.

In the dashboard, select **Fetch**, choose a provider, bar size and UTC bounds,
and choose **Existing data**. **Fail on overlap** preserves the default behavior.
**Skip covered requests; refresh overlapping ranges** skips fully covered requests
without a vendor call and refreshes the combined range for partial overlaps.
**Fetch missing ranges; merge locally** requests only uncovered portions and
combines them with existing bars without changing the existing values. Planned
vendor ranges appear before each download. The report shows exact ranges and
statuses, newly downloaded rows, total saved rows, returned coverage, and which
datasets were replaced. Old revisions remain available by ID; any processed
derivatives of replaced inputs need rebuilding. Then select **Backtest**, choose
a strategy for the desired execution interval, select tickers and set the test bounds. Intraday forms include UTC time inputs;
the end is exclusive. The backtest page shows which tickers have local data
at that interval, and preflight checks their actual coverage before execution.
The CLI follows the same flow:

```bash
# Set these to recent UTC timestamps covering complete sessions for your test.
quant-research fetch --tickers AAPL MSFT --timeframe 15m \
  --start "$FETCH_START" --end "$END"
quant-research backtest --tickers AAPL MSFT --timeframe 15m \
  --start "$TEST_START" --end "$END" --strategies examples/intraday.json
```

Choose `FETCH_START` earlier than `TEST_START` to include strategy warm-up.
Lookbacks count bars, not days: 20 preceding observations span different
amounts of time at `1m` and `1d`. Calendar generation walks backward through
trading sessions until enough warm-up bars are available. Local data must
contain those bars as well. Yahoo's retention and availability restrictions
still apply; provider failures are reported per ticker.

Intraday bars start at the session open and advance by the selected duration.
The final bar is clipped to the actual session close, including early closes.
For a 09:30–13:00 session, hourly labels are 09:30, 10:30, 11:30 and 12:30;
the last bar closes at 13:00. Off-grid provider timestamps cause preflight to
fail. No interval is silently substituted, resampled, filled, or relabeled.
An interval end or `as_of` cutoff inside an expected bar blocks the test.

`30m` raw data can be backtested through the same API, but our Yahoo adapter
intentionally rejects fetching it because yfinance resamples that interval.
Supply genuine raw `30m` bars from a compatible provider instead. Use intraday or daily bars for execution.
Weekly and monthly frequencies are available as portfolio rebalance schedules.
Signals can carry positions across sessions or close them at the session end.

### Data checks and simulation rules

By default, every ticker must have every required bar,
including warm-up, on the selected exchange schedule. Preflight checks actual
timestamps, holidays, DST, early closes, session alignment, completed bars,
file checksums and canonical values. Missing, unexpected, corrupt or unfinished
bars block a test by default. Backtests never fetch missing data.
The dashboard can exclude problematic tickers or wait for the first complete
warm-up after a missing prefix. Inspect the exclusions before interpreting
results. Removing tickers using data coverage over the full test can bias a run.
Use USD instruments on a common `XNYS` calendar with `1m`, `2m`, `5m`, `15m`,
`30m`, `1h`, `90m`, `4h` or `1d` feeds. Multiple feeds use regular exchange sessions.

For intraday strategies with built-in execution, **Fill isolated missing
intraday bars** is off by default. Enable it in **Backtest → Trading universe**
or pass `fill_isolated_intraday_bars=True` to `Research.preflight` or
`Research.backtest`. A single absent slot must have an observed bar on each
side within the same session and requested history, including warm-up. Its
open, high, low and close all equal the previous close in the selected price
basis. Its volume is zero. It contributes to indicators and valuation, and
orders cannot execute on it. With this option alone, signals can still request
orders for later bars.

The stored source bars stay unchanged. Prepared market snapshots can include
the filled rows. The run records synthetic timestamps in
`synthetic_bars` by ticker on each affected feed and displays counts in the
dashboard. Daily gaps, consecutive missing slots, session boundaries and bars
explicitly discarded during ingestion remain subject to normal validation.
For processed data, the same native bar must be missing from the output and
its pinned raw inputs. Isolated fills never reconstruct a resampled bar.
An isolated gap can reflect lost data as well as inactivity.

**Trade only during valid stretches** is a separate option in **Backtest →
Trading universe**. It works with daily and intraday strategies that use
built-in execution. It defaults to off. In Python, pass
`trade_valid_stretches=True` to `Research.preflight` or `Research.backtest`.

- A ticker can start late. Each missing native bar interrupts the affected
  feed. New entries wait for all required windows to be complete again.
  Other tickers continue trading. An SMA60 with three requested values
  needs 62 consecutive completed slots on its own timeframe.
- For regular-hours 1h and 4h signals built from 15m data, an empty
  interval restarts that feed's history. With `aggregate_available`, a
  partial bar contributes to history. The latest bar must include its
  final 15m observation before a strategy can act on its close. A feed
  used for execution still requires complete bars.
- You can also enable isolated intraday fills. A single qualifying gap then
  counts toward history once the following real bar closes. A synthetic
  close cannot trigger a decision in this mode. All other gaps stay out of
  indicator history. No order can fill on a missing or synthetic bar.
- Held positions keep their capital and holding slots. The account uses the
  last observed close during an interruption. Stops and mandatory exits
  remain active. Sell and cover signals need only their own inputs. Unknown
  screen results do not trigger a screen-failure exit.
- The dashboard reports how many validated tickers had a potential entry
  before strategy filters. It flags open positions still valued at stale
  prices at the end, including exposure and age in execution bars. No
  final sale or delisting payout is assumed.

These options never change stored market data. Checksum errors, malformed
bars, explicitly discarded observations and raw/processed coverage
disagreements still fail validation.
See [timing and order handling](docs/factor_backtesting.md#timing-and-availability)
for details on sizing, ranking and saved gap records.

An explicitly discarded bar blocks a test when its absence affects the test or warm-up window.
Omissions outside that window do not block it. Legacy datasets have `unknown`
fetch provenance, which remains visible; they can pass only after their actual
bars pass coverage checks. A quality report records what ingestion observed,
and cannot prove the provider supplied every real trade or correct prices.
Replacements receive fresh reports; processing/compaction preserve lineage and
combined reports. Old recorded omissions do not override a bar now present.

Processed preflight checks the exact immutable raw parents as well as the
derived output grid. By default an aggregate with missing source bars fails
even when processing used `aggregate_available`. The valid-stretches option
above allows partial 15m-to-1h and 15m-to-4h signal history. Time-window
filters must also retain every input needed by the selected execution/warm-up
intervals. These checks apply in both strict and adjusted-price research modes;
refetching a source does not repair a processed revision built from older data.
Custom processors remain responsible for validating their own dependency
windows and calendar mappings through their declared validation hooks.

Each strategy has its own cash account shared across tickers. The dashboard
and CLI enable fractional shares by default. Python defaults to whole shares
for signal strategies and enables fractional shares for all accounts if a
comparison includes portfolio targets. Costs, share precision
and available cash constrain fills. Full audit and Standard keep individual
rejections in the order log. Every report keeps the counts and reasons.
The exact cash ledger uses Decimal arithmetic. Display columns use floating
point, with `*_exact` columns for ledger values.

A completed bar can generate a decision for the next eligible open. Warm-up
can inform the first decision. Intraday signal entries require a completed
bar in the current session. Stop and target orders have separate intrabar
rules. Custom Python factors and execution hooks must implement causal
calculations themselves. The built-in split and dividend adjustment requires
explicit **Adjusted-price research** mode.

In strict mode, the engine reports **price returns**, with open positions valued
at the last included close. It does not credit dividends, reconstruct corporate
actions, model settlement, exchange order queues, market impact, or constrain
fills to a fraction of positive reported volume. It assumes positive-volume
bars can execute the requested affordable quantity at the slipped open.
Yahoo's vendor-provided historical split treatment remains in its raw prices;
these results are not a reconstruction of a broker account across corporate
actions. There is no live order execution. These assumptions are also saved
in result metadata.

### Adjusted-price research

Select **Adjusted-price research** when backtesting processed data from
`adjust_corporate_actions`, optionally followed by a resampling processor. The
default **Strict** mode still rejects this retrospective adjustment because it
uses split and cash-dividend events that may occur after a historical bar.
Adjusted-price research explicitly permits those adjustments; it does not
declare the processor causal or permit unrelated processors to use future data.
Calendar, coverage, checksum, raw-parent and pipeline checks still apply.

In Python, pass `research_mode="adjusted_price"` with `layer="processed"` and
the saved pipeline fingerprint to `preflight` or `backtest`. The processed data must include the built-in corporate
action adjustment. For example:

```python
run = research.backtest(
    ["AAPL", "MSFT"], strategies=strategies,
    start=start, end=end, timeframe="1d", provider="databento",
    layer="processed", pipeline_id=adjusted_pipeline_id,
    research_mode="adjusted_price",
    settings=ExecutionSettings(fractional_shares=True),
)
```

The CLI exposes the same choice:

```bash
quant-research backtest --tickers AAPL MSFT --timeframe 1d --provider databento \
  --start "$TEST_START" --end "$END" --strategies strategies.example.json \
  --layer processed --pipeline-id "$ADJUSTED_PIPELINE_ID" \
  --research-mode adjusted_price
```

Strategies and executions use the stored adjusted prices and share units.
Cash-dividend effects are reflected in the adjusted series; the engine does
not credit another dividend payment. It does not reconstruct historical share
counts, cash distributions, taxes or dividend reinvestment in a brokerage
account. Absolute price thresholds, whole-share rounding and any assumptions
tied to historical share units can therefore produce different results from
a simulation using original prices and explicit corporate-action accounting.

Saved manifests and result metadata identify the research mode and return
basis. The processed lineage retains the exact action snapshot, reference date
and checksum. Runs with different research modes have different comparison
identities. Selecting the mode uses existing processed data; it does not fetch
new actions or change the snapshot.

### File-based backtesting

Open **Backtest** and select the provider and data layer. For split- and
dividend-adjusted Massive bars, choose **Processed** and **Adjusted-price
research**. Use one shared pipeline or enable **Choose pipelines by timeframe**
to assign each interval its own pipeline with the same adjustment snapshot.

1. Choose **Python files** if the strategy source selector is shown.
2. Select [examples/alphas.py](examples/alphas.py) and
   [examples/strategies.py](examples/strategies.py).
3. Choose a strategy. Try `custom` for a combined momentum and volatility
   screen with a daily trend check, 15-minute crossover entry and a
   position-aware exit. Choose `portfolio` for daily target rebalancing.
4. For three intervals, choose `multi_15m_1h_4h` and select the 15m, 1h and
   4h outputs under **Processing pipelines**. See the [dashboard, Python
   and CLI example](docs/factor_backtesting.md#different-pipelines-by-timeframe).
5. Review the required feeds and search the alpha and rule previews.
   **Validate strategy** checks the definition and references. Select dates,
   tickers and cost settings, then click **Validate all data and run**.

Use `my_strategy.position_management(trailing_stop=0.05)` for a 5% trailing
stop. For long positions, a completed execution bar can raise the stop for
the next bar. Try `trailing_15m` or `trailing_15m_1h_4h` for examples with
an automatic exit. See [trailing stops](docs/factor_backtesting.md#trailing-stops)
for fill timing and interaction with fixed stops.

Save your own copies in `private_strategies/alphas/` and
`private_strategies/strategies/`. Edit them in your code editor, then click
**Reload files**. A file can generate many alphas or strategies. Only IDs
needed by the selected strategies contribute data and warm-up requirements.
Selecting a Python file executes local code. Use only sources you trust.

For a [custom calculation](docs/factor_backtesting.md#strict-custom-windows),
declare `@alphas.custom("mean", "1d", lookback=20)` and return
`bars["close"].mean()`. The engine limits the calculation to the latest
20 completed bars and batches supported expressions automatically. Move old
`vectorized=True` alphas to [`@alphas.series(..., warmup=N)`](docs/factor_backtesting.md#full-series-and-migration)
to retain full-series access.

To [reuse other alphas](docs/factor_backtesting.md#reuse-other-alphas), add
`depends_on=["fast", "slow"]` to `@alphas.custom`. The callback receives
`(bars, inputs)` with a series for each declared input on the same timeframe.
See `sma_spread_15m` in [examples/alphas.py](examples/alphas.py).

To [share filters across strategies](docs/factor_backtesting.md#share-filters-across-strategies),
define a setup function with `@strategies.creator`. A filter marked
`required_for="buy"` in that setup applies to every buy created through the
wrapper. The **Strategy rules** preview shows how it combines with local filters.

```bash
quant-research backtest --tickers AAPL MSFT NVDA --provider massive \
  --start 2024-06-06 --end 2024-06-14 --alpha-file examples/alphas.py \
  --strategy-file examples/strategies.py --strategy-id custom \
  --layer processed --pipeline-id "$ADJUSTED_PIPELINE_ID" --research-mode adjusted_price
```

Read the [file-based backtesting guide](docs/factor_backtesting.md) for
Python callbacks, native history, portfolio targets, timing and saved
decision evidence. Existing JSON strategies remain usable through the CLI.

### Compare strategies

1. In **Backtest → Strategy**, enable **Compare strategies**. Under **Strategy
   files**, select one or more files. Choose a shared **Alpha file** or enable
   **Choose alpha files separately** to pair each file with its own library.
2. Leave **Run all matching strategies** on or turn it off to pick specific
   strategies. You can filter by execution interval. To try the examples on
   daily and 15-minute data, choose `signals`, `custom` and `intraday`.
3. Click **Validate all data and run**. Each required feed is checked once.
   The strategies share a validated universe, dates and cost settings. Each
   starts with the full initial capital and keeps its own positions and orders.
4. **Strategy ranking** lists the highest total P&L first, including open
   positions and trading costs. Select **Inspect result** to review another
   account. The same ranking and account details are available in **Saved runs**.

For a parameter sweep, pair [structured_strategies.py](examples/structured_strategies.py)
with [alphas.py](examples/alphas.py). This example runs 12 moving-average
strategies. Matching indicators and market signals can be reused across
accounts. Keep Python callbacks for decisions that depend on cash or holdings.
**Reuse market snapshots** is on by default for local backtests. Matching
feeds can be reused across runs after checking each source and raw parent
file again. To bypass this cache, turn off the checkbox, pass
`reuse_snapshot=False` in Python or use `--no-snapshot-cache` on the CLI.
See [how comparisons work](docs/factor_backtesting.md#compare-strategies) and
[backtest performance](docs/backtest_performance.md) for profiling, report
settings and measured timings.

### Saved results and reproducibility

Open **Saved runs** to revisit an earlier result or change **Inspect result**
to see another strategy in the same comparison. On either results page,
**Download strategy summary CSV** exports all strategies in ranking order,
including account metrics, return and drawdown percentages, and strategy
configurations.

The ranking and CSV also report order counts and rejection rates. Open
[**Order rejections**](docs/factor_backtesting.md#inspect-rejected-orders)
in **Inspect result** to see reasons. **Report detail** defaults to **Full audit**,
which keeps individual rejected orders and their signal evidence. **Standard**
keeps those orders without their evidence. **Research** saves rejection totals
and reasons, omits rejected rows and drops signal evidence for all orders.
For a holding-slot sweep, **Standard** automatically batches entries rejected
because the portfolio is full. Every rejected order is still searchable.

**Execution engine** defaults to **Auto**. Structured signals with holding
slots can run the account simulation in C++ on Linux with a system C++17
`g++`. Other accounts use Python. Keep writing alphas and strategies in
Python. Choose **Python** to run the reference loop or **Native (C++)**
to require native execution for every account. See the
[engine guide](docs/backtest_performance.md#choosing-an-execution-engine).

V2.4 overlaps large Parquet writes with simulation and reuses exact
accounting values when building reports. These changes apply automatically.
See the [V2.4 comparison with V2.3](docs/backtest_benchmark_results.md#v24-ledger-performance)
and [how the saved ledgers are verified](docs/backtest_performance.md#writing-and-verifying-ledgers).

To keep a portable copy, choose **Download full run ZIP**. For runs of
128 MiB or more, **Save full run ZIP** writes directly to a local path on
the dashboard computer (by default in `~/Downloads`). This keeps multi-GB
files out of browser memory. The ZIP contains the summary CSV, original
manifest and every account's result tables at the chosen detail level.
It omits market data and strategy source code.

In **Saved runs → Import backtest ZIP**, upload a trusted ZIP or enter its
local path for a large file, then choose **Import and open**. The dashboard
checks the files and restores the run to the selected research runs directory.
The same run ID and contents reopen the existing copy. A conflicting ID is
rejected. You can inspect the ranking, charts and trades without fetching
data, loading Python strategies or rerunning the backtest.

```bash
quant-research export-run RUN_ID ~/Downloads/backtest.zip
quant-research --runs-dir review-runs import-run ~/Downloads/backtest.zip
```

In Python, use `research.export_run(run_id, destination)` and
`research.import_run(archive)` on a `Research` instance. Exports never
overwrite existing files. Leave room on disk for a copy of the run. The
archive uses ZIP64 and stores the compressed Parquet tables directly.
The JSON manifest has a 1 GiB limit because it is decoded in memory.

Each successful request creates an immutable directory under `runs/` with a
manifest and Parquet equity, trade and order tables. The manifest records
strategy configurations, costs, source revision IDs/checksums, quality,
calendar/version, research code fingerprint and return assumptions. The
entire run is published after all simulations succeed; failed simulations
produce no partial visible run. Loading verifies artifact checksums.
`compare_runs([id1, id2])` rejects different data revisions, periods, warm-up
lengths, calendars, package versions, account settings or engine fingerprints. Preserve original dataset revisions
and the code/environment to reproduce a run; checksums detect accidental
changes, not adversarial rewriting of both a file and its checksum.

```text
src/
├── data_pipeline/         # Providers, batch acquisition, quality and storage
│   └── batch_fetch.py    # Per-ticker fetch logic and reports
├── research/
│   ├── api.py            # Research application interface
│   ├── datasets.py       # All-ticker checks and pinned revision snapshots
│   ├── snapshot_cache.py # Verified market feeds for repeat backtests
│   ├── instruments.py    # Explicit exchange calendars and bar intervals
│   ├── timeframes.py     # Shared interval durations and workflow choices
│   ├── files/           # Local alpha libraries, strategy callbacks and discovery
│   ├── strategies/      # Unified factors, rules and strategy templates
│   ├── backtesting/     # Causal execution, cash accounting and metrics
│   ├── analysis/        # Script toolkit, registry, execution and plain results
│   │   ├── core/       # Contracts, registry and per-context execution
│   │   ├── scripting/  # Decorator, discovery, context and result builders
│   │   ├── batch/      # Multi-ticker execution, aggregation and saved runs
│   │   ├── indicators/ # Shared numerical indicators
│   │   ├── trend/      # Historical trend analysis and selection
│   │   └── builtins/   # Discoverable indicator/trend/open-price analyses
│   ├── runs.py           # Atomic saved runs and compatible comparisons
│   ├── run_archive.py    # Portable ZIP snapshots and strategy summaries
│   └── cli.py            # quant-research command
└── dashboard/
    ├── app.py            # Streamlit entry and routing
    ├── pages/            # Market data, analysis, fetch, processing and backtests
    ├── market_data/      # Analysis controls, display, results and navigation
    ├── batch_analysis/   # Batch job state and text result presentation
    ├── charts/           # Series, bounded cache, rendering and browser assets
    ├── components/       # Shared schema and strategy controls
    └── state/            # Workspace persistence and migrations
```

## Development setup

The committed `requirements.txt` file contains runtime dependencies. Install
test-only tooling separately:

```bash
./venv/bin/pip install -r requirements.txt -r requirements-dev.txt
./venv/bin/pip install -e .
```

The editable install makes `data_pipeline` importable from the virtual
environment while continuing to use the source files in this repository.

Run the normal, offline test suite with:

```bash
./venv/bin/python -m pytest
```

To also test chart gestures, scaling and resize in an installed Chrome/Chromium
browser (synthetic data only; no vendor requests):

```bash
./venv/bin/python -m pytest tests/test_dashboard_chart_browser.py \
  tests/test_dashboard_logic_overlay_browser.py tests/test_dashboard_indicator_panels.py \
  tests/test_dashboard_chart_streamlit.py --run-browser
```

Tests use per-test temporary directories and deterministic fixtures under
`tests/fixtures/`; they must not read from or write to the repository's
`data/` directory. Private-strategy discovery is redirected to temporary test
locations so tests never execute your personal implementations. Live vendor checks are marked `network` and skipped unless
explicitly enabled:

```bash
./venv/bin/python -m pytest --run-network -m network tests/test_yahoo_live.py
# Requires MASSIVE_API_KEY and access to the requested historical data:
./venv/bin/python -m pytest --run-network -m network tests/test_massive_live.py
```

## Current data contract

The first supported dataset is canonical OHLCV. A `DataRequest` has
timezone-aware UTC bounds, with an inclusive `start` and exclusive `end`.
Intraday timestamps identify the start of a bar and must be UTC. Daily
and longer bars use exchange session dates represented at UTC midnight; these
are date labels, **not actual exchange opening times**. Validated frames
use ordered `timestamp`, `symbol`, `open`, `high`, `low`, `close`, and
`volume` columns. Each frame represents one timeframe, and its rows are
ordered by symbol and timestamp.

## Fetch from Yahoo

From the repository root (date-only CLI bounds mean UTC midnight):

```bash
./venv/bin/python -m data_pipeline --data-dir data ingest \
  --symbol AAPL --provider yahoo --timeframe 1d \
  --start 2024-01-02 --end 2024-01-10

./venv/bin/python -m data_pipeline --data-dir data list
./venv/bin/python -m data_pipeline --data-dir data read \
  --provider yahoo --symbol AAPL --timeframe 1d
```

Ingestion prints the raw dataset ID and row count. Repeating the write raises
an overlap error. The exclusive end means January 10 is not included above.
After reinstalling editable mode, `./venv/bin/data-pipeline` is also available.

```python
from datetime import UTC, datetime
from data_pipeline import DataPipeline, DataQuery, DataRequest

pipeline = DataPipeline("data")
request = DataRequest(
    symbol="MSFT", start=datetime(2024, 1, 2, tzinfo=UTC),
    end=datetime(2024, 1, 10, tzinfo=UTC), timeframe="1d", provider="yahoo",
)
result = pipeline.ingest(request)
bars = pipeline.read_dataset(result.raw.dataset_id)
filtered = pipeline.read(DataQuery(provider="yahoo", symbol="MSFT", timeframe="1d"))
lazy = pipeline.scan(DataQuery(provider="yahoo", symbol="MSFT", timeframe="1d"),
                     columns=["timestamp", "close"])
```

Yahoo requires internet access and may return errors for unavailable symbols,
retention-limited intraday history, rate limits, or outages. Download response
timeout defaults to 10 seconds; metadata/cookie calls use yfinance's timeouts.
Supported intervals: `1m`, `2m`, `5m`, `15m`, `60m` (canonical `1h`), `90m`,
`1h`, `1d`, `5d`, `1wk`, `1mo`, `3mo`. The adapter rejects `30m` because
yfinance internally resamples that interval. It does not retry smaller windows
or switch vendors silently. Use recent dates when requesting intraday data.

Fetch reports preserve the underlying download exception type and message,
including up to three chained causes and HTTP status when supplied by the
exception, alongside the ticker, interval, requested dates, and configured
request timeout. `ProviderError` remains the report category; its message
distinguishes causes such as `YFRateLimitError` and timeouts.

OHLCV value errors report the total number of invalid rows, counts for each
violated rule, and the first ten affected bars with their ticker, UTC timestamp,
OHLCV values, and specific reasons (for example, `close exceeds high` or
`open must be greater than zero`). Missing/non-finite values, negative volume,
and invalid price relationships are checked together. Duplicate-bar errors
identify duplicate keys and occurrence counts. When details are limited, the
remaining count is shown. These diagnostics appear in the dashboard and batch
report's `error_message`; rerun previously failed fetches to obtain them.
Strict validation remains the default and never modifies prices.

On the **Fetch** page, enable Yahoo's **Exclude invalid bars** to save the valid
history while recording every excluded bar's timestamp, original OHLCV values,
and violated rules. The fetch results include an **Excluded invalid bars** table;
the same records persist in dataset quality metadata. The option covers missing
or non-finite numeric values, nonpositive prices, inconsistent OHLC bounds, and
negative or fractional source volume. It also covers wholly missing bars, so
the narrower missing-OHLC checkbox is not required. Duplicate timestamps,
malformed responses, and download errors still fail; an entirely invalid
response creates no dataset.
Structural and lossless-conversion checks run before exclusion, so removing an
invalid row cannot hide duplicate keys or invalid timestamp precision.

The equivalent API option is `pipeline.fetch_many(..., skip_invalid_bars=True)`
or `YFinanceProvider(skip_invalid_bars=True)`. Batch CLI users can pass
`quant-research fetch ... --skip-invalid-bars`. The option is off by default and
does not change the pipeline's acceptance rules for the remaining saved bars.
Built-in Flat analysis and Flat-period bar statistics receive recorded omission
timestamps from selected dataset metadata and detect separate periods on either
side of a known gap. Their returns never bridge that gap. If an omitted timestamp
has since been restored in the selected data, it no longer separates periods.
Processed output labels cannot establish that raw inputs were restored. Flat
screening rejects unresolved processed-input omissions when their effect cannot
be mapped safely; strict Analysis validation can establish completeness within
the checked range. Fetch outcomes retain omission reports even when reusing
already-covered local data, and screening results persist data-quality warnings.

Price policy is explicitly `unadjusted`: yfinance auto-adjust, back-adjust and
repair are disabled. This preserves Yahoo's supplied OHLC, but does not undo
historical split treatment already present in Yahoo data. `Adj Close` is not
stored. Raw means canonicalized vendor OHLCV, not the original HTTP response.
Source volume is checked on Yahoo's chart response before yfinance processes
it: missing volume is rejected with UTC timestamps instead of being silently
filled with zero. Genuine zero volume remains valid. With
`YFinanceProvider(skip_missing_ohlc=True)`, wholly missing OHLC bars can still
be skipped with a warning; that narrower option does not skip missing volume
alone. The broader `skip_invalid_bars` option can exclude such a bar, with its
missing volume recorded, but neither option fills volume.
This guard uses per-request history hooks in the pinned yfinance version;
raw-response regression tests must pass when upgrading that dependency.
Yahoo symbols are canonicalized to uppercase, so `aapl` and `AAPL` share one
storage identity and cannot bypass overlap protection. Other providers retain
case-sensitive instrument identifiers. Local symbol queries apply Yahoo's
case normalization even when the provider filter is omitted.

## Fetch from Databento

Install the updated `requirements.txt` and set `DATABENTO_API_KEY` locally before
launching the dashboard. The SDK and credentials are needed only when contacting
Databento; constructing the pipeline and browsing saved data work without them.

Select **Databento** on the Fetch page and explicitly choose a dataset. Review
the estimate before submitting a download. Hundreds of tickers can share one
server-side batch job; saved jobs can be resumed after restarting the dashboard.
See [the Databento workflow](docs/databento.md) for estimates, resumable jobs,
per-ticker reports, and conversion of minute bars into 09:30-aligned 30m bars.

Native downloads support `1m` and `1h` unadjusted OHLCV. Feeds have separate
storage namespaces, such as `databento-xnas.itch` and `databento-equs.mini`;
selecting a dataset never substitutes another feed. The official SDK maps
instrument identifiers by date and scales fixed-point prices. Missing bars are
not filled and historical ticker changes are not stitched automatically.
Different datasets cover different venues: compare their coverage before
comparing opens, highs, or analysis results.

## Fetch from Massive

The default registry includes `massive`; select it in the dashboard's **Fetch**
provider menu or pass `provider="massive"` to the pipeline. Credentials are
checked only when fetching, so local browsing and provider discovery work
without an API key. Set the key in the environment before launching Python or
Streamlit; keep real credentials out of source files and version control:

```bash
export MASSIVE_API_KEY="your-api-key"
```

```python
from datetime import UTC, datetime
from data_pipeline import DataPipeline, DataQuery

pipeline = DataPipeline("data")
report = pipeline.fetch_many(
    ["AAPL", "MSFT"], provider="massive", timeframe="15m",
    start=datetime(2024, 1, 2, tzinfo=UTC),
    end=datetime(2024, 1, 6, tzinfo=UTC),
    massive_workers=8,
    massive_request_interval_seconds=0,  # Use 13 for a Basic account.
)
print(report.to_frame())
bars = pipeline.read(DataQuery(provider="massive", symbol="AAPL", timeframe="15m"))
```

Choose dates covered by your subscription. Use exact, case-sensitive vendor
symbols, including the historical ticker when requesting covered delisted
stocks. This adapter does not build historical stock universes or add delisting
accounting to the simulator. Do not pass Yahoo's `skip_missing_ohlc` option.

Set **Parallel download workers** in **Fetch** or pass `massive_workers` to
`fetch_many`. Massive defaults to 8 simultaneous tickers and accepts 1 through
32. Use 1 for sequential downloads. Each ticker downloads its date ranges
and pages in order. The calling thread verifies and publishes one ticker at a
time. Report rows follow input order even when downloads finish out of order.
Repeated symbols wait for the earlier result before checking stored coverage.
Yahoo and Databento keep their existing download behavior.

The Massive progress panel shows recent transfer speed over about 10 seconds,
elapsed time, tickers per minute, remaining time and estimated finish in the
dashboard server's time zone. The estimate starts after the first completed
ticker and uses the batch average, including skipped, empty and failed tickers.
It can fluctuate while the first workers finish or when coverage varies. Speed
counts HTTP response bodies including retries, using compressed size when
available. The final panel shows average speed across the whole batch.

Python progress callbacks run on the calling thread. Massive events include
`completed`, `elapsed_seconds`, `tickers_per_minute`, `eta_seconds` (initially
`None`), `requests_completed`, `downloaded_bytes` and average `bytes_per_second`.
Long downloads send additional `fetching` updates while waiting for results.
Use `completed` to track progress and `index` to identify a ticker in the input.

All workers in a batch share **Minimum seconds between API requests** and
the cooldown after HTTP 429 responses. Requests already in flight may finish.
The free plan permits 5 requests per minute; about 13 seconds helps stay below
that limit when no other downloads share the key. The interval applies to every
HTTP request, including chunks, pagination, retries and later tickers in the
same batch. The first request starts immediately. An explicit
`massive_request_interval_seconds` applies only to that batch and preserves the
registered provider's other settings. Omit it to retain the registered interval;
the default is `0`, which disables deliberate pacing but still honors retry
waits. Separate batches and processes are paced independently.

`MassiveProvider(api_key=None, timeout=10, max_retries=2, request_interval_seconds=0)` also accepts an
explicit key for a custom registry. Its native intervals are `1m`, `2m`, `5m`,
`15m`, `30m`, `1h`, `90m` and `1d`; `60m` requests normalize to `1h`.
Requests explicitly use unadjusted prices, download every page, and split long
intraday ranges into 30-calendar-day chunks below the 50,000 base-bar limit.
Connection failures, HTTP 429 and selected temporary server errors receive
bounded retries. A 429 without a usable `Retry-After` waits 60 seconds before
retrying; a server-requested delay above 60 seconds fails the current fetch.
HTTP 401 indicates invalid
credentials; HTTP 403 can indicate subscription/history restrictions. A failed
download saves nothing for that ticker, while later tickers are still attempted.

Vendor OHLCV values, including fractional volume, are retained without filling
gaps or resampling. Missing or invalid numeric values fail validation. Intraday
bars keep their original timestamps and extended hours. Missing-bar provenance
remains `unknown` because the provider does not explain every absent bar.

Daily requests use trade dates with an exclusive end. The adapter stores each
trade date at midnight UTC. It accepts the historical midnight Eastern label.
Starting with the December 7, 2026 trade date, it also handles
[Massive's overnight session labels](https://massive.com/knowledge-base/article/what-timezone-are-massives-timestamps-in)
at 9 PM Eastern the previous evening and OTC labels at 8 AM Eastern on the
trade date. For example, the Sunday evening label on December 6 belongs to
Monday, December 7. Only the daily timestamp is normalized. Existing files
need no migration.

**Storage and charting support all these intervals; backtesting requires a
compatible schedule.** Preflight rejects extended-hours or misaligned bars in
its required window. Native hourly bars therefore do not match our 09:30-anchored
session grid, and a calendar-day download is not automatically ready for a
regular-session backtest. Massive daily backtests use completed prior-day bars
for next-session-open execution, with the same coverage and warm-up checks as
other providers. This assumes the prior-day historical values are available
before the next open; historical bars may include later vendor corrections.
The recorded decision timestamp retains the engine's regular-session-close
convention. No session filtering, alternative bar grid, or simulation changes
are implied by adding the provider. See [Massive's aggregate API](https://massive.com/docs/rest/stocks/aggregates/custom-bars)
for vendor coverage and aggregate semantics.

## Structure

```text
src/data_pipeline/
├── api.py                 # DataPipeline orchestrates the complete workflow
├── batch_fetch.py         # Independent ticker fetches and structured outcomes
├── cli.py, __main__.py     # Command-line entry points
├── models.py              # DataRequest and DataQuery
├── exceptions.py          # Specific validation/provider/storage errors
├── schemas/ohlcv.py        # Canonical frame contract and validation
├── providers/             # Common interface, registry, Yahoo and Massive adapters
├── processing/            # Shared execution, contracts, validation and registry
│   └── processors/        # Shared base.py, plus scaling.py, resampling.py and time_window.py
└── storage/               # Immutable files, DuckDB catalog, locking, metadata

data/                      # Git-ignored local storage
├── raw/                   # Canonical vendor bars
├── processed/             # Versioned processor outputs
├── metadata/              # catalog.duckdb and store.lock
├── staging/               # In-progress writes
└── quarantine/            # Recoverable abandoned writes

tests/                     # Offline unit/integration/CLI tests and opt-in live test
```

Files are grouped by dataset/provider/symbol/timeframe and the first bar's year;
catalog bounds handle batches that cross years. Each batch is one immutable
Zstandard-compressed Parquet file with row-group statistics. Other packages
should use the API rather than construct paths. The original `base_fetcher.py`
and `yahoo_fetcher.py` remain compatibility imports.

## Processing fetched or stored raw data

```python
from data_pipeline.processing import Pipeline, ScalePrices

processors = Pipeline([ScalePrices(factor=2)])
# For a new request: pipeline.ingest(request, processors=processors)
processed = pipeline.process(result.raw.dataset_id, processors=processors)
print(processed.parent_ids, processed.pipeline_id)
```

`ScalePrices` demonstrates the interface; it multiplies OHLC prices and does
not implement corporate-action adjustment. Processors own their transformation
validation; the pipeline no longer imposes a subset-key rule on every step.
All outputs must still satisfy their declared contract, including schema,
duplicate-key and timestamp-label checks. Empty output remains an error.
Version changes are the processor author's responsibility. Name, version,
config and order determine a SHA-256 pipeline fingerprint; code is not hashed.

Ingestion without processors stores only raw data. For Massive bars,
`process`, `process_many`, and ingestion with additional processors automatically
prepend split and cash-dividend adjustment unless the recipe already contains
that step. Use `adjust_corporate_actions=False` in Python or `--no-auto-adjust`
on the CLI to skip the automatic step. An explicit adjustment step still runs.
Other providers keep their existing explicit workflows. With no effective
steps, Python's `process` returns the single raw input's metadata and rejects
multiple inputs.
Raw data commits before processing; a processor failure reports the retained
raw ID so processing can be retried. Repeating the same set of raw revisions
and processor fingerprint raises an error, regardless of input-ID order.
Changed versions/config create
separate outputs. Queries must select one processor fingerprint when multiple
processed variants exist.

The CLI loads an ordered JSON list from a file:

```json
[{"name":"scale_prices","version":"1","config":{"factor":2}}]
```

```bash
./venv/bin/python -m data_pipeline process RAW_ID --processors processors.json
```

Python callers can pass processor instances directly or register custom
factories with `ProcessorRegistry`. The default loader, CLI, dashboard, and
processed-data backtests automatically discover processors; the bundled
processors are `scale_prices`, `resample_ohlcv`, `filter_time_window`,
`resample_intraday`, `resample_regular_hours_30m`, `resample_regular_hours_1h`,
`resample_regular_hours_4h`, `resample_regular_hours_1d` and `adjust_corporate_actions`,
all version `1`.

### Implementing a processor

Processors live in `processing/processors/`: `base.py` contains `BaseProcessor`,
`scaling.py` contains `ScalePrices`, and `resampling.py` contains `ResampleOHLCV`
and its session helpers. Those classes are also exposed by
`data_pipeline.processing` and `data_pipeline.processing.processors`.
`time_window.py` contains `TimeWindowFilter`, imported directly from its module
and discovered automatically without package exports or dashboard changes.
Shared execution and metadata modules such as `pipeline.py`, `contracts.py`
and `registry.py` remain directly under `processing/`.

A concrete `BaseProcessor` subclass defined in any Python module under
`src/data_pipeline/processing/processors/` is automatically registered. Give it
unique `name` and `version` identifiers. No registry list, package export, or
dashboard branch needs updating. New modules appear on a dashboard rerun;
restart after editing modules already imported into the Python process. Broken
imports or duplicate identities are reported without hiding unrelated processors.
Only install trusted local Python processors: discovery imports their modules.

Configuration is inferred from typed dataclass fields or constructor parameters.
Defaults, `Literal`/enum choices, optional values, dates/times, nested dataclasses,
and lists/tuples are supported. Put display titles, descriptions, and constraints
in `field(metadata={"schema": {...}})` or a class-level `config_schema` override.
The dashboard renders numbers, text, choices, booleans, and nested objects;
arrays, maps, and complex unions have editable JSON controls. The same schema
validates dashboard and programmatic configuration before construction. A
processor with no settings displays “This processor doesn’t have any configurable
variables.” A custom `from_config(values)` classmethod can construct application
specific types. For example, a configurable processor can declare:

```python
from dataclasses import dataclass, field
from typing import ClassVar
from data_pipeline.processing import BaseProcessor

@dataclass(frozen=True)
class MyProcessor(BaseProcessor):
    name: ClassVar[str] = "my_processor"
    version: ClassVar[str] = "1"
    label: ClassVar[str] = "My processor"
    factor: float = field(default=1.0, metadata={
        "schema": {"title": "Factor", "exclusiveMinimum": 0}
    })
    # Implement the three hooks below to make this concrete and discoverable.
```

Increase the version when transformation semantics change. For backtesting,
explicitly declare `causal = True` only if each output bar uses information
available by that bar's completion. Declare `price_basis = "transformed"` when
changing price units; otherwise the default preserves the input price basis.
Timeframe-changing processors must also implement
`validate_backtest_calendar(bars, *, input_contract, output_contract)` to verify
output availability against the supplied expected bars (timestamp, open, close).
The base implementation accepts unchanged contracts. This validation lives in
the processor, so adding one does not require editing research logic. Processors
without a causality declaration remain usable for processing and charts.
The research mode `adjusted_price` makes one explicit exception for the built-in
`adjust_corporate_actions` processor; it does not relax this requirement for
custom processors.

Inherit `BaseProcessor` and implement the three internal hooks. Do not override
the public `transform(frame, input_contract)` wrapper: it resolves the output
contract first, then checks the shared contracts and calls input validation,
computation, and output validation in order. It returns `ProcessingResult`, not
a bare DataFrame. `@final` documents this
convention for type checkers; it is not runtime enforcement or a security sandbox.
Hooks get isolated frames, and validators raise an exception on failure.

```python
from data_pipeline.processing import BaseProcessor
from data_pipeline.processing.validators import SubsetKeys

class KeepPositiveVolume(BaseProcessor):
    name, version, config = "keep_positive_volume", "1", {}

    def _validate_input(self, frame, input_contract):
        pass  # Shared OHLCV validation is already performed by the wrapper.

    def _transform(self, frame, input_contract, output_contract):
        return frame.filter(frame["volume"] > 0)

    def _validate_output(self, original, output, input_contract, output_contract):
        SubsetKeys()(original, output)
        if not output.equals(original.filter(original["volume"] > 0)):
            raise ValueError("Unexpected filtering result")
```

`PreserveKeys` and `PreserveVolume` are also reusable checks. `ScalePrices`
uses those validators and verifies the configured price multiplication.

The default `output_contract(input_contract)` preserves the input contract.
Override it when changing timeframe or timestamp semantics. The **processor's
shared wrapper** resolves it once before computation and passes the contracts
to its hooks as invocation-local arguments, not mutable processor state.
The pipeline only calls `transform(frame, input_contract)`: it neither resolves
output contracts nor calls the internal hooks. It independently checks that the
returned object is a `ProcessingResult` with a valid `DataContract` and that the
output frame satisfies that contract, even for structural processors that bypass
the base class. Such custom implementations remain responsible for declaring
their output honestly and validating the input-to-output relationship.

`DataContract` is frozen and describes timeframe, OHLCV schema version and
timestamp convention. There is no separate context container. Both processors
and `Pipeline.run()` return a `ProcessingResult` with `.frame` and `.contract`:

```python
from data_pipeline.processing import DataContract, Pipeline, ScalePrices

contract = DataContract("1h")
result = ScalePrices(2).transform(frame, contract)
scaled_frame, output_contract = result.frame, result.contract

recipe = Pipeline([ScalePrices(2)])
result = recipe.run(frame, contract)
frame_only = recipe.transform(frame, contract=contract)
```

Every processing call now requires an explicit input contract, including the
frame-returning `Pipeline.transform()` convenience method and an empty pipeline.
An empty pipeline returns validated, canonically typed data with the same
contract; it no longer accepts arbitrary non-OHLCV frames. Bar spacing is never
used to infer timeframe. `DataPipeline.process()` supplies the input contract
from saved raw metadata automatically, so its Python/CLI usage is unchanged.

Migration: direct processor callers must supply the input contract and use
`.frame` on the returned result when they only need a DataFrame. Custom processors
should adopt the hooks above; structural implementations need `name`, `version`,
`config`, and `transform(frame, input_contract) -> ProcessingResult`, but do not
need a public `output_contract()` method. Identity/configuration must remain
unchanged during execution. Settings affecting output belong in config, not
hidden mutable state. Processor-provided checks do not replace independent tests.

### Regular-hours 15-minute resampling

In **Process data**, select **massive** and **15m**. Each output uses its
own recipe and reads the original 15-minute bars. Automatic split and
dividend adjustments, when enabled, run before aggregation.

| Processor | Normal session in New York | 13:00 early close |
| --- | --- | --- |
| `ResampleRegularHours1h` | Six hourly bars from 09:30, then 15:30–16:00 | Three hourly bars, then 12:30–13:00 |
| `ResampleRegularHours4h` | 09:30–13:30 and 13:30–16:00 | 09:30–13:00 |

Both use the XNYS calendar, exclude extended hours, and label bars with
their opening time in UTC. Each bar takes the first open, maximum high,
minimum low, last close and summed volume. The shorter final interval is
complete when all its scheduled 15-minute bars are present.

```python
from datetime import date
from data_pipeline.processing import ResampleRegularHours1h, ResampleRegularHours4h

# Inclusive session dates for the selected raw 15m batch.
first, last = date(2025, 11, 3), date(2025, 11, 28)
for processor in (ResampleRegularHours1h, ResampleRegularHours4h):
    step = processor.for_dates(first, last)
    saved = pipeline.process(raw_id, processors=[step])
    print(saved.request.timeframe, saved.row_count, saved.pipeline_id)
```

By default, `incomplete="raise"` rejects missing 15-minute bars. Use
`"drop"` to omit affected intervals or `"aggregate_available"` to keep
partial intervals with a warning. Neither option fills gaps. Backtests
still check the underlying 15-minute bars for the requested period and
warm-up. To use the 15m, 1h and 4h outputs together, select
**Choose pipelines by timeframe** in Backtest. For adjusted prices, build
both resampled outputs from the same saved adjustment recipe as the 15m feed.

### Regular-hours minute-to-daily resampling

`ResampleRegularHoursDaily` combines `1m` bars directly into `1d` OHLCV using
XNYS regular sessions: normally 09:30–16:00 New York time. Calendar schedules
account for DST, holidays, and early closes. Only minutes whose starts fall in
`[session open, session close)` are included. Pre-market, after-hours, and
nontrading-day bars are excluded with a count in preview/save warnings. Edited
session JSON must still match the exchange's actual regular boundaries.

```python
from datetime import date
from data_pipeline.processing.processors.daily import ResampleRegularHoursDaily

processor = ResampleRegularHoursDaily.for_dates(date(2024, 1, 2), date(2024, 1, 31))
daily = pipeline.process([first_raw_id, second_raw_id], processors=[processor])
assert daily.request.timeframe == "1d"
```

Date bounds for `for_dates` are inclusive. Select compatible raw batches for the
same provider and symbol; a session may span multiple batches. Each daily bar
uses the first regular minute's open, maximum high, minimum low, last close, and
summed volume. Output timestamps are session-date labels at midnight UTC;
backtesting validates that the bar completes at the actual session close.

Include every intended session in the schedule so missing days can be detected.
`incomplete="raise"` rejects any missing regular-session minutes by default.
`"drop"` omits entire incomplete symbol/days with a warning.
`"aggregate_available"` aggregates observed minutes with a warning; open/close
then come from the first/last available minute. Neither policy fills prices or
volume, verifies gap causes, or creates wholly empty days. An all-empty result
fails instead of saving an empty dataset. `processor.quality_report(frame)`
reports expected, observed, and missing minutes per incomplete symbol/session.

The exact sessions and missing-minute policy are saved in the recipe and its
fingerprint. Raw inputs remain unchanged. Discovery supplies the CLI, dashboard
controls, and processed-data backtesting without separate registration.

### Split and cash-dividend adjustment

**Fetch** always requests unadjusted bars from Massive. **Process data** uses
`MASSIVE_API_KEY` to fetch [splits](https://massive.com/docs/rest/stocks/corporate-actions/splits)
and [cash dividends](https://massive.com/docs/rest/stocks/corporate-actions/dividends)
for the selected tickers. All native Massive sizes work directly, including
`1m`, `2m`, `5m`, `15m`, `30m`, `1h` (also `60m`), `90m` and `1d`. You can
process existing raw files at their original resolution. The result is a new
processed revision. Existing raw files and prior processed outputs stay unchanged.

The automatic step uses each ticker's first selected session and a common
reference date, the last session in the selection. It uses the individual
split ratios and divides consecutive cumulative dividend factors to isolate
each payment. It can read a later dividend factor to remove the effect of
dividends after the reference date. Only events through that date apply.
A failed or ambiguous response blocks adjustment for the affected ticker.
Massive coverage is ticker-based and begins on 2000-01-15 for dividends.
Use uppercase Massive tickers. Check symbol reuse or reorganizations separately.
The split and dividend endpoints leave coverage of other events unknown.

Previewing, saving a recipe or processing in the dashboard fetches actions
on demand. A successful preview and save share the same snapshot for the same
inputs. Use **Refresh Massive actions** for an updated snapshot. To customize
the reference date, use a different event provider or import a verified
snapshot, add **Adjust prices: splits and cash dividends** manually. This
replaces the automatic step. Place it before any resampling. Processing always
starts from raw revisions.

#### Split price continuity

When the adjustment processor runs, it compares the previous regular-session
close with the ex-date open, with and without the reported split. It combines
same-day share changes (including stock dividends) and keeps verified cash
dividend factors in both comparisons. A warning appears if the absolute gap
without the split is at most 20% and the split widens it by at least 20
percentage points. For example, a 1-for-10 reverse split would turn a move
from $3.20 to $3.10 into a 90.31% decline, compared with 3.13% before adjustment.

Daily bars must cover both adjacent XNYS sessions. Intraday checks use bars
fully within regular hours, allowing up to one bar interval between a bar
and its session edge. The check skips missing or distant prices, extended
hours and events beyond the available bars. It never fills gaps.

Use **Preview processing** to check existing inputs. A save that resumes an
already processed ticker skips the processor. Large result tables have a
**Show only tickers with warnings** filter. Warnings also appear in saved
processing reports. Check the security and terms before relying on flagged
prices. The warning leaves the adjustment and recipe unchanged. Small share
changes or distributions of a different security can escape this check.

#### Multiple dividends on one ex-date

For distinct USD payouts on one day, the Massive provider checks the cash
amounts against the prior XNYS session's unadjusted **Massive 1d** close.
Keep the daily file available even when processing intraday bars. The provider
checks each link of a cumulative factor chain or one shared factor for the
total payment. It allows six-decimal factor rounding and checks for a common
cent-rounded close when the raw close has sub-cent precision.

Verified payments become one cash adjustment, `(close - total cash) / close`,
using the original close. The snapshot retains component IDs, amounts, factors,
dates and the close used for verification. Splits still adjust share volume.
Missing closes, inconsistent amounts, conflicting dates, simultaneous splits
with multiple payouts and suspected duplicates leave the ticker unprocessed.
Equal payments, repeated types and unknown types need issuer confirmation.
[Reviewed cash totals](src/data_pipeline/corporate_actions/providers/issuer_cash_totals.json)
include source links and are used only to check Massive data. A conflict
blocks the adjustment. No issuer value is substituted into the price series.

#### Retry failed adjustments

For a saved Massive adjustment-only run, choose **Retry failed tickers** on
**Process data**. This uses the last report's timeframe and reference date,
independently of the current selection. To target a specific report, run

```bash
data-pipeline --data-dir data retry-failed data/processing_reports/REPORT_ID.json --timeframe 15m --progress
```

Only attempted failures are eligible. The retry verifies the original active
raw IDs and skips recovered outputs with matching inputs and reference date.
Older reports require a unique active raw revision with matching dates.
An ambiguous input stops selection before the fetch. The new snapshot, report
and processed outputs have a separate pipeline ID. The original report and
successful datasets remain available. Backtest selects one pipeline per timeframe.
The CLI returns status 1 if any ticker in the new report remains unresolved.

#### Resume downloads and reuse actions

Each successful Massive ticker is saved as soon as both lookups finish, even
when there are no events. Checkpoints live in
`<data-dir>/corporate_actions/massive_fetch.sqlite`. To resume an interrupted
fetch, repeat the same preview or save, or click **Fetch corporate actions
from Massive** in the manual step. Only missing, incomplete or damaged ticker
records need new requests. A fully covered fetch can run without an API key.

Checkpoints work across all bar sizes in the same data directory when the
ticker, price basis and covered dates match. For example, a 15-minute fetch
can also serve daily bars covering the same or fewer sessions. The processor
filters individual events to the requested dates. It fetches the ticker
again if the requested history starts earlier or ends later. To reuse a
trusted manual Massive snapshot from before this feature, click **Reuse this
snapshot for other bar sizes** once while that snapshot is selected.

Checkpoints keep the original observations until you explicitly refresh.
Use **Refresh Massive actions** for provider corrections or to update a
same-day fetch. It discards overlapping checkpoints for the selection and
downloads those tickers again. If interrupted, use the normal fetch to resume.
Previously saved recipes and processed datasets stay pinned to their own
snapshots. A resumed snapshot records the most recent fetch time among its
tickers. Individual tickers may have been downloaded earlier.

```python
# Process one Massive revision directly, or pin a shared recipe for a batch.
adjusted = pipeline.process(raw_id)
inputs = {"AAPL": [aapl_raw_id], "MSFT": [msft_raw_id]}
recipe = pipeline.prepare_processing(inputs, action_workers=8, action_progress=print)
preview = pipeline.process_many(inputs, processors=recipe, preview=True)
report = pipeline.process_many(inputs, processors=recipe, progress=print)
```

```bash
data-pipeline process MASSIVE_RAW_ID
data-pipeline process-many AAPL_RAW_ID MSFT_RAW_ID --action-workers 8 --action-progress --progress
data-pipeline process MASSIVE_RAW_ID --processors filters.json --no-auto-adjust
```

Both `prepare_processing` and `process_many` accept `action_workers` and
`action_progress`. The callback receives progress dictionaries on the caller's
thread. For processing, pass `progress=callback` to `process_many` and
optionally `should_stop=event.is_set` for a `threading.Event`. The report's
`stopped` flag indicates a partial run. The `requested_tickers` field includes
the whole selection and `results` includes only attempted tickers.
CLI progress goes to stderr, leaving stdout available for JSON.
Use `refresh_actions=True` or `--refresh-actions` to refresh automatic lookups.
Recipes that already include an explicit adjustment step use their pinned
snapshot. A fully cached repeat preserves the original recipe fingerprint.
For offline replay use a pinned recipe, including the `processors` list
from a previous processing report.

| Event | Earlier OHLC prices | Earlier volume |
| --- | --- | --- |
| Forward/reverse split or verified same-class stock dividend | Divide by new-shares / old-shares ratio | Multiply by that ratio |
| Regular or special USD cash dividend | Multiply by a verified per-event factor, or `(previous regular close - cash) / previous regular close` | Unchanged |
| Spin-off, rights issue, merger/acquisition, share exchange, return of capital, ADR ratio change, currency redenomination, symbol change, delisting, or other unsupported event | Reported without adjustment | Unchanged |

Only bars from earlier sessions change. Intraday events take effect at
midnight New York time, so premarket bars on the ex-date already use the new
basis. Daily midnight UTC labels keep their stated session date. A bar that
straddles an event boundary cannot be adjusted reliably and is rejected.
Multiple events compound back through history.
Dividend amounts and reference closes must use the same currency and share
basis. A simultaneous split/dividend or multiple cash distributions on one date
requires verified per-event factors; the processor does not guess their order
or reuse a cumulative vendor factor. Cancelled events are ignored. Pending,
ambiguous, missing, or invalid supported-event factors fail the affected ticker.

For unadjusted one-minute inputs you can also select **Yahoo Finance (free)**
in the manual adjustment step. Click **Fetch corporate actions from Yahoo**
to retrieve reported splits and cash dividends without an API key. The Yahoo
adapter uses `yfinance`, already installed with this project. It checks for a
supported US equity, USD currency, New York timezone and daily history covering
the requested sessions. A failed or incomplete response is never interpreted
as an event-free history.

Yahoo dividend amounts may already reflect later splits. The adapter retrieves
full daily history, including splits after the selected adjustment reference
date, to restore event-date share units. Dividend factors then use the final
regular-session minute from the preceding exchange session in your selected
raw batches, accounting for holidays and early closes. Include that minute for
each relevant dividend. Missing closes, unsupported currencies and ambiguous
same-day split/dividend terms leave the event pending and prevent adjustment
of that ticker. Yahoo does not reliably distinguish regular from special cash
dividends; reported supported cash distributions use the same calculation.
Yahoo also sometimes reports spin-off price factors in its split field. Only
integer forward ratios (such as 4-for-1) and their reverse equivalents are
automatically accepted. Unusual ratios, including legitimate 3-for-2 splits,
are marked pending and shown as unclassified actions for manual verification.
An ambiguous later ratio also blocks restoring earlier dividend share units.
This conservative filter reduces known misclassification risks; it cannot
independently verify every event reported by Yahoo.

Yahoo identifies instruments by ticker, not a verified historical security
master. Historical ticker reuse or corporate reorganizations need independent
review. Its supported-event coverage describes the response checks above, not
a guarantee that Yahoo has every distribution. **Other-event coverage remains
unknown**, even when split/dividend retrieval succeeds: the report must not say
there were no spin-offs, mergers or other events. Previously saved snapshots
and recipes stay frozen; choosing another provider affects the next fetch only.
Yahoo's API is intended for personal use; see the
[yfinance documentation](https://ranaroussi.github.io/yfinance/).

You can instead choose **Databento Reference (subscription)**, or import verified
snapshot JSON. Databento requires `DATABENTO_API_KEY` and Reference subscriptions
for Security Master, Corporate Actions and Adjustment Factors; requests may
incur charges. It checks security identity, revisions and dividend factors. Its
automatic history starts on 2018-05-01; older ranges need verified imports.
Yahoo **price-bar inputs** are still rejected because their price and volume
basis cannot be verified as unadjusted here; this is separate from using Yahoo
as the event provider. Existing raw datasets with an unknown basis require an
explicit `source_basis="unadjusted"` assertion in their verified coverage record.

The snapshot includes `source`, `reference_date`, `fetched_at`,
`methodology_version`, `coverage`, and `events`; the dataclasses in
`data_pipeline.corporate_actions` define the normalized format. Imports accept
either that object or a checksum-verified snapshot envelope. Each coverage
record identifies the ticker, source `security_id`, inclusive checked dates,
supported-event `status`, optional `other_events_status`, and original source
basis. Legacy snapshots without `other_events_status` retain their original
all-events coverage semantics and checksums. Each event identifies its ticker,
security, unique event ID, type, ex-date boundary, status, and verified terms.
Imported values must come from verified event evidence; importing JSON does
not independently establish the truth of its coverage or factors.

```python
from datetime import date
from pathlib import Path
from data_pipeline.corporate_actions.providers import import_snapshot
from data_pipeline.processing import Pipeline
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.processing.processors.daily import ResampleRegularHoursDaily

snapshot = import_snapshot(Path("verified_actions.json").read_bytes())
recipe = Pipeline([
    AdjustCorporateActions(snapshot),
    ResampleRegularHoursDaily.for_dates(date(2024, 1, 2), date(2024, 1, 31)),
])
# Include each requested ticker, even if it has no selected raw batches.
report = pipeline.process_many(
    {"AAPL": [aapl_raw_id], "MSFT": [msft_raw_id], "TSLA": []},
    processors=recipe,
)
print(report["other_events"])
Path("adjusted_daily_recipe.json").write_text(recipe.canonical_json)
```

To acquire the snapshot from Yahoo in Python instead of importing it:

```python
from data_pipeline.corporate_actions.providers import YahooActionProvider

snapshot = YahooActionProvider().fetch(
    ["AAPL", "MSFT"], date(2024, 1, 2), date(2024, 1, 31),
    source_basis="unadjusted",
    reference_bars={"AAPL": pipeline.read_dataset(aapl_raw_id),
                    "MSFT": pipeline.read_dataset(msft_raw_id)},
)
```

`reference_bars` can also be a callable accepting a ticker and returning its
unadjusted minute frame. The dashboard loads one ticker at a time. Replaying a
recipe that already contains a snapshot needs no event fetch. Snapshots are
stored with the recipe and pinned to disk during preview/save.

`process_many(..., preview=True)` processes the full inputs and returns the
first 100 before/after rows per successful ticker without publishing processed
prices. Preview and save both pin snapshots under `data/corporate_actions/`.
Saves also write a JSON report under `data/processing_reports/`. The report
contains all requested tickers, including failures and those without raw input;
the other-events table distinguishes checked ranges with no other events from
unknown/incomplete coverage. The dashboard displays this table and offers CSV
and JSON downloads. The same workflow is available from the CLI:

```bash
data-pipeline process-many AAPL_RAW_ID MSFT_RAW_ID --tickers TSLA \
  --processors adjusted_daily_recipe.json
```

The command emits the complete report and exits nonzero if any ticker fails.

The exact snapshot, reference date and methodology are part of the recipe and
pipeline fingerprint. Saved output contracts carry `adjustment_json` with the
price basis and snapshot checksum; resampling preserves it. Repeating a recipe
never refreshes actions silently, and reapplying adjustment to an already
adjusted contract is rejected. Updating actions creates a distinct recipe and
processed revision. Reports list unsupported actions without claiming that the
result is adjusted for those events.

This is a retrospective analytical series. The processor declares
`causal=False`, so strict research backtests reject it. Select
**Adjusted-price research** (`research_mode="adjusted_price"`) to backtest its
processed output, including output resampled into other timeframes. Prices
and holdings are interpreted in adjusted units, and cash-dividend effects
are already reflected in the series. The engine does not add dividend cash
payments, dividend reinvestment, taxes or corporate-action share-count changes
to the trading account. See **Adjusted-price research** above for API and CLI
examples and the saved-run assumptions.

Implementation is separated into
`processing/processors/price_adjustment/` (split/dividend handlers, factors and
validation) and `corporate_actions/` (shared event models, providers, snapshot
storage and reporting).

### Hourly-to-daily resampling

Supply an explicit schedule of date labels and aware opening/closing instants.
The implementation does **not** assume exchange hours, fetch a calendar, or infer
holidays. Schedules must include every intended session, including sessions
with no observed bars. Below is a synthetic three-hour session, not a claim
about an exchange's actual hours:

```python
from datetime import UTC, date, datetime
from data_pipeline.processing import ResampleOHLCV, TradingSession

resampler = ResampleOHLCV(sessions=[
    TradingSession(
        label=date(2024, 1, 2),
        open=datetime(2024, 1, 2, 14, 30, tzinfo=UTC),
        close=datetime(2024, 1, 2, 17, 30, tzinfo=UTC),
    ),
])

# Supply your real saved input IDs. They may split a session across files.
daily = pipeline.process([first_raw_id, second_raw_id], processors=[resampler])
bars = pipeline.read_dataset(daily.dataset_id)
assert daily.request.timeframe == "1d"
```

Input IDs must be distinct, active raw batches sharing provider, symbol,
dataset and timeframe. The pipeline loads them together in timestamp order;
storage rechecks every parent is still active when publishing the output.
The CLI accepts the same multi-batch operation:

```bash
./venv/bin/python -m data_pipeline process RAW_ID_1 RAW_ID_2 --processors processors.json
```

Example `processors.json` for the synthetic schedule above:

```json
[{"name":"resample_ohlcv","version":"1","config":{
  "target_timeframe":"1d",
  "incomplete":"raise",
  "sessions":[{"label":"2024-01-02","open":"2024-01-02T14:30:00Z","close":"2024-01-02T17:30:00Z"}]
}}]
```

`ResampleOHLCV` accepts `1h` bars anchored at session open, one continuous
`[open, close)` window per date label. The last hourly bar may be shorter than
an hour. Correct schedules can express DST offsets, overnight sessions and
early closes. Intraday breaks, differently anchored vendor bars, other target
intervals, and partial daily output are not implemented.

`incomplete="raise"` is the default. `incomplete="drop"` explicitly omits
incomplete symbol/session groups, including wholly missing sessions; if every
group is dropped, processing fails rather than saving an empty dataset.
Off-grid and out-of-session input always raise errors. Completeness means the
expected hourly timestamps are present, not independent verification of every
underlying trade or the vendor's last-bar duration.

Open/close are the first/last prices, high/low the extrema, and volume the sum
within each group. Output timestamps use the **supplied session date** at
midnight UTC, not the UTC date of session open. Schedule and completeness
policy are fingerprinted: different schedules are distinct processing recipes.
Select their pipeline IDs explicitly; automatic merging of such variants is
not performed.

Processed metadata now describes the output's timeframe and actual timestamp
bounds (exclusive end = last timestamp + 1 millisecond), not the original
fetch request. Original request metadata remains accessible through `parent_ids`.
All contributing raw IDs are retained, and replacing/compacting any input
invalidates the derived revision without deleting history. Existing catalog
entries and files are not rewritten; their original metadata remains readable.
The low-level `write_processed()` accepts `output_contract` for callers supplying
already-processed frames; those callers are responsible for transformation
validation. Omitting it declares that the parent's contract is unchanged.

## Storage correctness and explicit changes

Ordinary writes reject duplicate bars within a frame and overlapping actual
first/last timestamp coverage within the same provider/symbol/timeframe/layer/
processor identity. An overlap anywhere in that inclusive coverage is rejected,
even if exact row keys differ. Non-overlapping batches can be appended. No
implicit merge, upsert, deduplication or overwrite is performed. The explicit
`fetch_many(..., overlap_policy="refresh_overlap")` policy can refresh and extend
an overlapping group as one new revision after validating that every old
timestamp is retained. The new file is staged and verified before the catalog
atomically activates it and retires its inputs; the old files remain as history.
Fully covered requests are skipped first. The separate
`overlap_policy="fetch_missing"` policy fetches uncovered ranges, then locally
merges them with overlapping or adjacent raw datasets while preserving existing
values. It uses the same atomic publication and historical revision protections.
Neither policy changes ordinary write protection or the exact-range replacement
command below.

To refresh an existing entire raw batch, inspect it and then repeat its exact
ID as confirmation:

```bash
./venv/bin/python -m data_pipeline inspect RAW_ID
./venv/bin/python -m data_pipeline replace RAW_ID --confirm RAW_ID
```

Replacement fetches the original request and requires the same first/last
bar bounds. It creates a new revision, retains the old file, and marks old
processed derivatives inactive. Historical data remains readable by ID, and
`list --include-history` reveals it. Partial replacement is intentionally
rejected. Python callers can use `store.replace_raw(id, frame, confirm=id)`.

`compact ID1 ID2 --confirm ID1 ID2` combines active raw batches with the same
identity into one file. It retains old revisions and invalidates their derived
outputs; rerun processing on the compacted raw ID. Compaction reduces files
read by active queries, but retaining history uses additional disk space.

### Delete local data and reclaim storage

Backtests can keep a separate copy of prepared price and volume data in
`<runs_dir>/.market-snapshots/`. Normal screens can also cache verified feeds in
`<runs_dir>/screening/.market-snapshots/`. Screening checkpoints and saved
selections live in `screening/cache.sqlite` under the results root or the
individual simulation's run directory. Use **Clear cache** for calculations
and **Forget saved screens** for the saved selection and comparisons.
Deleting market data invalidates reuse
of affected snapshots. To erase these copies too, remove those cache
directories in each results root while backtests and screens are idle. Saved results
remain separate. See [market snapshot storage](docs/backtest_performance.md#reusing-market-snapshots).

To remove processed outputs across tickers, go to **Delete data → Processed
pipelines**. Choose a provider and select **Pipeline ID**, **Pipeline name** or
**All processed data for this provider**. Names can refer to multiple IDs,
especially after a corporate-action refresh. For pipelines without a saved
name, the dashboard displays the processor names. Review the matching IDs,
tickers, bar sizes and row counts. Use the ID option to narrow the selection.

Choose **Preview deletion**, review the verified file totals, check the
confirmation box and click **Delete permanently**. This removes every date and
revision in the selected pipelines in one catalog transaction. A change to the
selected revisions requires a new preview. Raw inputs, other providers,
saved recipes, corporate-action checkpoints and processing reports remain
available. Reprocessing is a separate step on **Process data**.

In Python pass exact IDs scoped to one provider. Pipeline names live in
the dashboard workspace and are resolved to IDs before preview.

```python
from data_pipeline import DataPipeline, DataQuery

pipeline = DataPipeline("data")
outputs = pipeline.list_datasets(DataQuery(layer="processed", provider="massive", include_history=True))
ids = sorted({item.pipeline_id for item in outputs})
plan = pipeline.plan_delete_processed(provider="massive", pipeline_ids=ids)
print(plan.query.pipeline_ids, plan.removed_rows, plan.source_bytes)
# After reviewing the preview, execute with pipeline.delete(plan, confirm=plan.operation_id).
```

For multiple tickers, use **Delete data → Deletion mode → Batch tickers**.
Select a layer, provider, and tickers, then preview and confirm. This removes all
stored dates, timeframes, pipelines, and historical revisions for that selection.
The batch report lists each operation's outcome. A failure stops the remaining
operations; completed deletions are not rolled back. Pending physical cleanup
uses the same recovery controls as single-series deletion.

Open **Delete data** in the dashboard. Select raw or processed, provider, ticker,
timeframe and a UTC start/end; processed data also requires a specific pipeline.
Preview the affected revisions, review the row counts, then check the confirmation
box and click **Delete permanently**. The interval is `[start, end)`: the start
is included and the end is excluded. For daily data, timestamps are UTC session
date labels as described above.

The Python API provides the same preview and confirmation flow:

```python
from datetime import UTC, datetime
from data_pipeline import DataPipeline, DataQuery

pipeline = DataPipeline("data")
plan = pipeline.plan_delete(DataQuery(
    layer="raw", provider="yahoo", symbol="AAPL", timeframe="1h",
    start=datetime(2025, 1, 1, tzinfo=UTC),
    end=datetime(2025, 2, 1, tzinfo=UTC),
))
print(plan.to_frame())
# Execute only after reviewing the selection above.
report = pipeline.delete(plan, confirm=plan.operation_id)
print(report.to_dict())
```

Deletion covers matching rows in **all cataloged revisions**, including inactive
history. It physically removes the affected original Parquet files and any known
copies of those revisions in staging/quarantine. Partial files are rewritten as
separate before/after batches, with the surviving values and precision unchanged.
No original-file backups are retained. Counts include stored rows across revisions,
so several revisions of a bar count several times. Reported bytes are file sizes,
not a measurement of filesystem free space; small partial deletions can increase
storage because each surviving file has its own overhead. Rewriting also requires
temporary free space. Deleting entire batches avoids rewriting their contents.

Raw and processed layers are independent: deleting either leaves the other's
files, active flags and contents unchanged. Other processed pipeline variants are
also untouched. Rewritten batches receive new IDs; their old IDs are recorded in
catalog tombstones but can no longer be read. Processed provenance and saved runs retain
their original source IDs, so deleting those sources prevents reproducing those
runs from this store. To regenerate a whole processed output from the same raw
parents, first delete that whole output: partial deletion retains the existing
same-parent/pipeline duplicate protection.

Previews are tied to a data root and its selected revisions. Changes to that
selection require a fresh preview. After the catalog transaction commits, physical
cleanup must finish before an operation reports `completed`. If cleanup fails,
the dashboard displays a pending operation with a retry action; Python callers
can inspect `pipeline.list_deletions(pending_only=True)` and call
`pipeline.recover()`. Recovery also removes unfinished deletion rewrites from
before a catalog commit; those preparations leave the original data unchanged.
New deletions are blocked until pending cleanup finishes.
The catalog automatically migrates from version 1 to
version 2 to store deletion journals and tombstones.

This deletes files owned by the store and identified by the catalog/journals; it
does not erase external backups, saved-run results, or unrelated orphan files
already in quarantine. It performs normal filesystem deletion, not secure wiping.

Writers stage, validate the Parquet round trip, flush the file, publish with an
exclusive hard link, and commit the DuckDB transaction. The catalog is the
visibility boundary. A POSIX file lock serializes readers of the catalog and
writers across processes. Reads finish loading under that lock, so a concurrent
deletion cannot remove their input midway. `scan()` still returns a `LazyFrame`,
but loads its filtered/projected rows into memory before returning; the snapshot
remains usable after deletion. Select narrow ranges and columns for large stores.
This implementation targets local Linux/macOS filesystems with
hard-link/flock/fsync support; network shares and Windows are
not supported. Do not modify the catalog or files outside the package while it
is running. Back up the entire data root, including catalog and history.

Ordinary failures roll back changes. An abrupt process termination can leave
uncataloged files from ordinary writes; `recover` moves them into quarantine.
It first cleans up deletion preparations and finishes committed deletions, so
deleted originals are removed rather than quarantined.
`audit` verifies all surviving active and historical data. Missing/corrupt cataloged files
raise errors; recovery does not fabricate their contents.
If data files remain but the catalog is missing, all store operations stop with
an integrity error: restore the catalog from a consistent backup. `recover`
requires a valid catalog to distinguish abandoned writes from committed data.
It does not rebuild a lost catalog or silently initialize missing catalog tables.

```bash
./venv/bin/python -m data_pipeline audit
./venv/bin/python -m data_pipeline recover
```

Reads verify SHA-256 and schema. Single-dataset reads/audits also validate row
counts, bounds and OHLCV values. Range queries prune catalog entries and
push filters/projections into Parquet before taking an in-memory snapshot;
checksum verification still reads each selected file once.
`coverage` reports actual bounds, not proof of complete
exchange-session coverage. Querying mixed providers/timeframes/pipelines is
rejected rather than returning ambiguous duplicate-looking bars.

## Adding another provider

Implement `BaseDataProvider.fetch(DataRequest) -> pl.DataFrame` and register
an instance or zero-argument factory:

```python
from data_pipeline.providers import ProviderRegistry, YFinanceProvider

providers = ProviderRegistry({"yahoo": YFinanceProvider})
# providers.register("bloomberg", YourBloombergProvider)
pipeline = DataPipeline("data", providers=providers)
```

The storage, processors and query API remain unchanged. Bloomberg itself is not
implemented and would require the vendor SDK/credentials and its own adapter.
The data package supports OHLCV ingestion, transformations and explicit-session
hourly-to-daily resampling. Research preflight adds selected exchange calendars;
it does not discover an instrument's exchange or currency automatically.

Implementation references: [Yahoo download options](https://ranaroussi.github.io/yfinance/reference/api/yfinance.download.html),
[DuckDB concurrency](https://duckdb.org/docs/current/connect/concurrency),
[DuckDB transactions](https://duckdb.org/docs/current/sql/statements/transactions),
[Polars Parquet scans](https://docs.pola.rs/api/python/stable/reference/api/polars.scan_parquet.html).
