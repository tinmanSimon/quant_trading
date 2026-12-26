# File-based backtesting

Define a library of alphas in one local Python file and trading logic in
another. A run can include several named strategies from one or more files.
Each strategy has an independent account and determines its execution interval,
additional feeds and position management settings.

## First run

1. Open **Backtest**. For adjusted Massive prices, select **Processed**,
   the appropriate pipeline and **Adjusted-price research**.
2. Choose **Python files** if you also have registered extensions.
   Select [examples/alphas.py](../examples/alphas.py) for **Alpha file** and
   [examples/strategies.py](../examples/strategies.py) for **Strategy file**.
3. Choose `signals` to screen on prior-session momentum and trade 15-minute
   prices. Choose `custom` to see several daily calculations combined into one
   ranking, a 15-minute crossover and an independent position-aware exit.
   `daily` and `intraday` each require a single interval.
4. Review the searchable previews. **Validate strategy** checks definitions,
   dependencies, history requirements and timeframes. Python callback logic
   runs only when data is available during simulation.
5. Choose dates, tickers, allocation and costs. **Select all matching tickers**
   uses the intersection of symbols across all required feeds. **Validate all
   data and run** verifies actual bars, warm-up, checksums and processed lineage.

For private research, create two files like the following under the Git-ignored
`private_strategies/` folder. Choose **Reload files** after editing. Only
trusted local Python files belong here. Selecting a file imports it with the
permissions of the dashboard process. Keep code at module scope limited to
definitions, registration and any imports of private helper modules. Use
relative imports for helpers, for example `from ..scores import rank`.

## Define the calculations

Save this as `private_strategies/alphas/my_library.py`.

```python
from research import AlphaLibrary

alphas = AlphaLibrary()
for n in (10, 20, 50):
    alphas.add(f"momentum_{n}", "momentum", "1d", n)

alphas.add("risk", "volatility", "1d", 20)
alphas.add("price", "close", "15m")
alphas.add("average", "sma", "15m", 20)


@alphas.custom("mean_range", timeframe="1d", lookback=10)
def mean_range(bars):
    return ((bars["high"] - bars["low"]) / bars["close"]).mean()
```

Use stable, unique IDs. Built-ins include `open`, `high`, `low`, `close`,
`volume`, `sma`, `sma_distance`, `momentum`, `volatility`, `rsi`,
`wilder_rsi`, `average_volume`, `breakout` and `breakdown`. Add a description
with `description="..."` and version calculations with `version="2"`.

### Strict custom windows

Declare the window **once** in `@alphas.custom`. For each result, `bars`
contains exactly that many completed rows for one ticker, oldest first.
Use ordinary Polars operations such as `.mean()` and `.max()`. Return a
number, a boolean (converted to 0 or 1), or `None` for an unavailable result.
For example, the following function sees three closes at a time.

```python
@alphas.custom("three_day_mean", "1d", lookback=3)
def three_day_mean(bars):
    return bars["close"].mean()
```

| Closes in the current window | Output |
|---|---:|
| 10, 20 | Warming up |
| 10, 20, 30 | 20 |
| 20, 30, 40 | 30 |
| 30, 40, 50 | 40 |

An unfilled gap breaks the window. Under [valid stretches](#trading-during-valid-stretches)
the first result after the gap needs three fresh closes. A rule requiring
two consecutive results needs four. Signal callbacks with incomplete or
nonfinite inputs are skipped.

The engine can evaluate many windows together for simple expressions on
numeric columns. These include index reads such as `[-1]` and `[0]`, basic
arithmetic, and `.mean()`, `.min()`, `.max()`, `.sum()`, `.median()`, `.var()`
and `.std()`. Other functions, including Python loops and conditionals, run
once per complete window. Both paths use the same historical boundary.
Backtesting and screening give strict windows contiguous inputs. This keeps
the order of floating-point sums independent of the physical chunks left
by reading a file or appending bars. Older fragmented inputs could differ
by a few steps in the last binary digits of a mean.
Keep the function deterministic and use only its arguments for market data.
Python can still read external files and mutable global variables.
See the [benchmark and equivalence checks](backtest_benchmark_results.md#strict-custom-alpha-windows)
for the example calculations.

### Reuse other alphas

Declare `depends_on` on a custom alpha to reuse built-in or custom calculations.
The second argument maps those IDs to Polars Series aligned with `bars`, oldest
first. The original OHLCV columns remain separate. For example, add this to
the library above to compare a new fast average with the existing slow one.

```python
alphas.add("fast", "sma", "15m", 10)


@alphas.custom("spread", "15m", lookback=1, depends_on=["fast", "average"])
def spread(bars, inputs):
    return (inputs["fast"] / inputs["average"] - 1)[-1]


@alphas.custom("spread_change", "15m", 2, depends_on=["spread"])
def spread_change(bars, inputs):
    return inputs["spread"][-1] - inputs["spread"][0]
```

In the strategy file, declare only the IDs a rule reads, for example
`@strategy.buy(alphas=["spread_change"])`. The engine follows those references
and reuses each series for that ticker. Other strategies in a comparison
can share the same inputs and derived values when indicator sharing is on.
The **Alphas** preview shows direct dependencies under **Depends on**.

The lookback counts consecutive rows **after all inputs are ready**. Here,
`spread` first becomes available on bar 20 and `spread_change` on bar 21.
A rule requesting two observations of `spread_change` needs 22 bars. Missing
or nonfinite inputs break the derived history. A two-row window receives
exactly two rows of `bars` and two values of every input, even if an upstream
moving average needed much more history to produce those values.

All inputs of a derived alpha must use its timeframe. Combine different
timeframes in a strategy rule so each series uses its own completed-bar clock.
You can declare alphas in any order. When selecting a strategy, the engine
checks the required references for missing IDs and circular dependencies.
Existing custom alphas without dependencies still take just `bars`.

### Full series and migration

Use `@alphas.series` for a calculation that needs history beyond any fixed
window. The keyword-only `warmup` sets the number of ready rows needed for
the first usable result. The function receives an entire uninterrupted
stretch and must return a numeric Polars Series of the same length.

```python
@alphas.series("running_volume", "1d", warmup=1)
def running_volume(bars):
    return bars["volume"].cum_sum()
```

For volumes 10, 20, 30, a series with `warmup=2` and `.cum_sum()` yields
`[None, 30, 60]`. A custom window with `lookback=2` and `.sum()` yields
`[None, 30, 50]`. Gaps and invalid dependencies restart both calculations.
Series functions can see future rows within the stretch. Check that appending
future bars leaves all earlier results unchanged. A whole-series mean or
negative shift can leak future prices.

| Existing declaration | Migration |
|---|---|
| `alphas.add(...)` built-in | Keep the existing declaration. |
| `@alphas.custom(..., lookback=N)` or explicit `vectorized=False` | Keep the function. The false flag can be removed. |
| `@alphas.custom(..., N, vectorized=True)` returning a Series | Use `@alphas.series(..., warmup=N)` with the same body to preserve full-series behavior. |
| A fixed-window calculation returning `.rolling_mean(N)` | Use `@alphas.custom(..., lookback=N)` and return `.mean()` for a strict window. |

The old `vectorized=True` alpha flag raises a migration error when loading
the file. Keep IDs, dependencies, descriptions and versions when porting an
unchanged formula. Check results when converting a rolling accumulator to
independent windows because floating-point rounding can differ. The
`@strategy.filter(..., vectorized=True)` option still works for ticker screens.

## Express market rules directly

When a decision depends only on completed observations, describe it with
`Alpha` references. The engine can evaluate these expressions over whole
arrays and reuse them across accounts. This strategy is one member of
[the 12-account example](../examples/structured_strategies.py). Pair it with
[the example alphas](../examples/alphas.py).

```python
from research import Alpha, Strategy

strategy = Strategy("sma_1d20_15m10_hold3", timeframe="15m", max_holding_days=3)
strategy.filter(Alpha("momentum") > 0, id="positive_momentum")
strategy.filter(Alpha("close_1d") > Alpha("sma_1d_20"), id="uptrend")

close, average = Alpha("close_15m"), Alpha("sma_15m_10")
strategy.buy_when(close.cross_above(average), id="enter")
strategy.sell_when(close < average, id="exit_position")
```

The two daily filters use the previous completed session throughout the
trading day. An upward cross means the close was at or below its average
and is now above it. A qualifying 15-minute close can trigger an order at
the next open in the same session. A sell can still fire if the daily
filters have stopped passing. Holding limits, stops, position checks,
available slots and cash are applied separately to each account.

- Use `<`, `<=`, `==`, `!=`, `>=`, `>`, `.cross_above()` or `.cross_below()`
  with another alpha or a finite number. `Alpha("momentum").lag(2)` reads
  two observations back on that alpha's own clock. Each side of a cross
  reads the current and preceding native observation, even across clocks.
- Combine conditions with parentheses and `&`, `|` and `~`, for example
  `(close > average) & (close > close.lag())`. All referenced histories
  must be available, including both sides of `|`. Use separate action
  rules for independent histories. Multiple arguments to one action
  must all pass. Multiple rules for one action are alternatives.
- `filter` uses its fastest input clock unless you supply `timeframe=`.
  By default it gates all `buy_when` and `short_when` rules. Set
  `required_for=("sell",)` to gate only sells or `required_for=()` to
  wire the filter explicitly. Use `short_when` and `cover_when` with
  `enable_shorts=True`.
- Use a rank as a separate filter. For example, to rank only tickers
  with positive momentum, first assign
  `eligible = strategy.filter(Alpha("momentum") > 0, required_for=())`,
  then call `strategy.filter(Alpha("momentum").top_n(20), requires=[eligible])`.
  Other options include `.percentile(0.10)` for the top tenth and
  `.top_n(20, prefer="lower")` for the lowest values. Independent filters
  intersect after evaluation. Only a prerequisite restricts the ranking pool.

Use the callback API below for decisions that inspect cash, holdings or
custom Python state. Each strategy uses one API. A comparison can contain
strategies written with either API. Both can read the same derived alphas.

## Combine several alphas in one screen

Save this as `private_strategies/strategies/my_rules.py`.

```python
from research import StrategyLibrary

strategies = StrategyLibrary()
strategy = strategies.create("leaders", "Daily leaders", "15m", version="1")


@strategy.filter(timeframe="1d", alphas=["momentum_20", "risk", "mean_range"])
def daily_screen(ctx):
    scores = {}
    for ticker, alpha in ctx.universe.items():
        if alpha["mean_range"] > 0.08:
            continue
        scores[ticker] = alpha["momentum_20"] - 0.3 * alpha["risk"]
    return sorted(scores, key=scores.get, reverse=True)[:30]


@strategy.buy(requires=[daily_screen], alphas=["price", "average"], history=2)
def buy(ctx):
    return ctx.cross_above("price", "average")


@strategy.sell(alphas=["price", "average"])
def sell(ctx):
    stagnant = ctx.position.holding_sessions >= 5 and ctx.position.unrealized_return <= 0
    return ctx.alpha("price") < ctx.alpha("average") or stagnant
```

The input IDs determine the active subset of the library. Unused IDs add
no feeds, lookback or computation to a run. Equivalent calculations reuse
one numeric series per ticker. All definitions must be valid Python.

### Rules and prerequisites

- A filter receives `ctx.timestamp` and `ctx.universe`, a read-only mapping
  of eligible ticker to declared alpha values. Return a collection of unique
  eligible ticker strings. `ctx.top_n("risk", 20, prefer="lower")` is an
  optional ranking helper. Filters determine membership. Simultaneous entries
  use ticker order unless you [prioritize entries](#prioritize-entries).
- For a Polars screen, use `@strategy.filter(..., vectorized=True)` and
  `ctx.frame`. Its columns are `ticker` and the declared IDs with one row per
  eligible ticker at this completed close. This differs from a vectorized
  *alpha*, which calculates across time for one ticker.
- Combine filters with `requires=[first, second]`. The default `match="all"`
  takes their intersection. `match="any"` takes their union. Combine arbitrary
  calculations inside a callback using Python functions, conditions or scores.
  Rule IDs default to function names. Give generated rules unique `id=` values
  and capture loop parameters in a factory or function defaults.
- Use `@strategy.buy`, `@strategy.sell`, `@strategy.short` and `@strategy.cover`
  for per-ticker decisions. Each returns a boolean. Any passing rule for the
  same action can request it. Opposing simultaneous entry signals are rejected.
  Enable shorts with `enable_shorts=True` on the strategy. Attach filters to
  entries and leave exits independent to manage positions after a screen fails.
- Use `strategy.position_management(allow_overnight=True, max_holding_days=5,
  stop_loss=0.05, take_profit=0.15)` for engine-managed exits. These settings
  use fractions. A close-based sell callback requests the next open.

### Reuse a screen from Screening

Choose **Use in Backtest** on a current or saved decision, or select **Use a
universe screen** in the Backtest file controls. This transfers the reviewed
Python definition. Choose the universe and dates for the backtest independently.
The engine evaluates the screen at historical decision times, including tickers
that fail today. Selecting only today's matches can bias historical results.

For an existing file strategy, pass a resolved plan when selecting it.

```python
from research import load_files, load_screens

alpha_file = "examples/alphas.py"
plan = load_screens(alpha_file, "examples/screens.py").resolve("daily_uptrend")
catalog = load_files(alpha_file, "examples/strategies.py")
strategy = catalog.resolve("signals", screen=plan, exit_on_screen_failure=True)
```

To make the screen part of the strategy definition, add this line after
creating the strategy in its Python file.

```python
strategy.use_screen("daily_uptrend", screen_file="examples/screens.py", exit_on_failure=True)
```

You can also supply `screen_file` to `load_files`. Each strategy can bind one
screen, which can combine multiple rules. The two definitions must share the
same alpha file. The screen interval must be as long as the strategy interval
or longer. The run records screen identity and source fingerprints. Review and
reload changed files before starting another run.

- Structured rules and Python callbacks share the existing strategy engine
  and alpha calculations. A passing screen is required for both long and
  short entries, including when a local rule accepts any of several filters.
  Local exit rules remain active. A portfolio uses the intersection of its
  original selection and the screen at rebalance.
- Intraday strategies consume the previous session's daily decision
  throughout the session, including its closing bar. **Exit on daily screen
  failure** is optional for signal strategies. A known failure can trigger an
  exit at the next eligible open. An unknown result cannot trigger this exit.
- Screen exits require a daily screen and a signal strategy. Specialized
  execution hooks do not support imported screens. For price outcomes with
  no simulated positions or orders, use [Performance](screening.md#screen-history-and-returns).

### Share filters across strategies

Add a creator to the strategy file above. Use `@strategies.creator` on a
function that configures one strategy. The decorated function takes the same
arguments as `strategies.create`. Each call runs the setup on a fresh strategy,
registers it in the same library and returns it for further customization.

```python
@strategies.creator
def create_screened(strategy):
    strategy.position_management(max_holding_days=5)

    @strategy.filter(timeframe="1d", alphas=["momentum_20"], required_for="buy")
    def leaders(ctx):
        return ctx.top_n("momentum_20", 30)


cross = create_screened("cross", "Leaders crossing above the SMA", "15m")
rise = create_screened("rise", "Lower-risk leaders with rising prices", "15m")


@cross.buy(alphas=["price", "average"], history=2)
def crossover(ctx):
    return ctx.cross_above("price", "average")


@rise.filter(timeframe="1d", alphas=["risk"])
def low_risk(ctx):
    return ctx.top_n("risk", 50, prefer="lower")


@rise.buy(requires=[low_risk], alphas=["price"], history=2)
def rising(ctx):
    return ctx.alpha("price") > ctx.alpha("price", offset=1)
```

Every buy on `cross` requires `leaders`. The buy on `rise` requires both
`leaders` and `low_risk`. Both strategies use the five-session holding limit.
The setup runs after constructor options are applied. To change the limit
for one strategy, call `rise.position_management(max_holding_days=3)` after
creation. Ordinary calls to `strategies.create` stay independent.

- Use `required_for="buy"` to leave sells independent. You can also target
  `"sell"`, `"short"`, `"cover"` or a list such as `["buy", "short"]`.
- All filters marked for an action must pass. With `match="any"` on a buy,
  at least one of its additional filters must also pass. Repeating a shared
  filter in `requires` counts it once.
- A creator can also define callbacks such as a common buy or sell rule.
  See `create_trend_strategy` in [examples/strategies.py](../examples/strategies.py)
  for two strategies that share both trend filters and a crossover entry.
- To reuse a setup across files, put the undecorated function in a shared
  helper module. Import it in each strategy file and use
  `create_screened = strategies.creator(setup)` with that file's library.

### Trailing stops

To sell automatically when price falls through a rising stop, add
`my_strategy.position_management(trailing_stop=0.05)` to a signal strategy.
The fraction is the distance from the highest price since entry. You can
also pass it directly to `strategies.create`. A sell rule is optional.

```python
trailing = strategies.create("trailing_15m", "15m crossover with a 5% trailing stop", "15m",
                             trailing_stop=0.05)

@trailing.buy(alphas=["close_15m", "sma_15m_20"], history=2)
def enter(ctx):
    return ctx.cross_above("close_15m", "sma_15m_20")
```

For a long entry at $100 the initial stop is $95. Each completed execution
bar, including the entry bar, first has to survive the existing stop.
The next bar then uses `max(previous_stop, high * 0.95)`.

| 15m bar | Open | High | Low | Active stop | Result before slippage |
| --- | ---: | ---: | ---: | ---: | --- |
| Entry | 100 | 100 | 98 | 95.00 | Keep 95.00 |
| Rise | 100 | 110 | 99 | 95.00 | Raise to 104.50 for the next bar |
| Pullback | 107 | 108 | 105 | 104.50 | Keep 104.50 |
| Exit | 106 | 107 | 103 | 104.50 | Sell at 104.50 |

The rise bar's low of 99 cannot trigger the newly calculated stop. OHLC
data leaves the order of the high and low unknown. A gap through the active
stop fills at the opening price. As with fixed stops, an exact touch alone
does not trigger an exit. Only observed bars with positive volume can tighten
the stop. A red bar with a new high can still raise it.

- Use a fraction strictly between 0 and 1. The initial reference is the
  execution bar's open before slippage. If `stop_loss` is also set, the
  tighter level applies. A take-profit order or a sell rule can still exit first.
- Short positions use `min(previous_stop, low * (1 + trailing_stop))`.
  The stop resets on every new position and is separate for each ticker.
- Inspect `initial_stop_price`, `stop_price` and `stop_updated_at` on completed
  trades and open positions. A trailing exit has `exit_reason="trailing_stop"`.
  The order records the active stop separately from the actual fill price.

Try `trailing_15m` with the [example files](../examples/strategies.py), or
compare `trailing_15m_1h_4h` and `multi_15m_1h_4h` with [three separate
pipelines](#different-pipelines-by-timeframe). Both use the same entry rules.
The trailing version updates on each completed 15m bar even when the 1h or
4h filter later fails.

### Reading history and positions

| Callback expression | Value |
| --- | --- |
| `ctx.alpha("price")` | Latest completed value on the alpha's native interval |
| `ctx.alpha("price", offset=1)` | One native observation earlier |
| `ctx.history("price", 3)` | Tuple of three observations, oldest to newest |
| `ctx.history(ticker, "risk", 3)` | Equivalent access inside a filter |
| `ctx.cross_above(a, b)` or `ctx.cross_below(a, b)` | Compare two consecutive values of each ID, or use a numeric threshold for `b` |
| `ctx.ticker`, `ctx.timestamp` | Ticker and completed decision time in UTC |
| `ctx.position`, `ctx.positions` | This ticker's position or `None`, and all open positions |
| `ctx.position.stop_price` | Active stop for a held position at the next open, or `None` if no stop is set |
| `ctx.cash`, `ctx.equity` | Available cash and marked account value before the next open |

Declare `history=3` or `history={"price": 3, "average": 2}` on a rule.
Unspecified inputs default to one observation. Crossings need two for each
compared ID. A mixed-clock crossover compares each series with its own prior
observation. Use a single clock for conventional moving-average crossovers.

Trade callbacks share an immutable account snapshot for each decision time.
Position fields include `ticker`, `direction`, `entry_price`, `entry_timestamp`,
`quantity`, `holding_sessions` (including entry day) and `unrealized_return`
(signed price return from the fill, before fees). Keep callbacks deterministic.
The runner supplies bounded historical values to them, and filters see only
eligible data, independent of the order ledger.

### Prioritize entries

When simultaneous signals compete for cash, a signal strategy can choose
which entries to fund first. Without a policy, ticker order still applies.
Choose one policy per strategy, either a built-in ranking or a Python callback.

#### Rank by one alpha

For example, to consider only the ten strongest signals and fund at most
three new positions per decision, add this line to the daily leaders strategy.

```python
strategy.prioritize_entries("momentum_20", prefer="higher", top_n=10, max_fills=3)
```

With 50 eligible signals and 50 finite scores, 40 expire immediately.
If the first order is rejected, the engine can still try the next nine
in order until three fill or funding runs out. Exits can free slots and
cash at the open. The strategy's sizing and exit rules stay in force.

- Use `prefer="lower"` to put smaller values first, for example when
  prioritizing low volatility. The default is `"higher"`. Ties use
  ascending ticker order, and missing or nonfinite scores are skipped.
- Omit `top_n` to allow every ranked candidate as a backup. Omit
  `max_fills` to allow as many fills as the shortlist and account permit.
  Both limits are positive integers when supplied.
- The engine reads the latest eligible alpha at the decision close.
  Intraday strategies use the previous completed session for daily scores.
  Standard and Full audit save the raw score even for names below the cutoff.
- Structured rules with `holding_slots` can run this ranking in C++.
  Auto selects the engine separately for each strategy. Other allocations
  and live trading callbacks use the Python implementation.

#### Write a custom policy

Use a callback to combine multiple scores, inspect current holdings, or
explain exclusions. This example allows unlimited backups and up to three
successful entries per decision.

```python
@strategy.portfolio_management(alphas=["momentum_20"], parameters={"max_fills": 3})
def leaders_first(ctx):
    scores = {c.ticker: c.alpha("momentum_20") for c in ctx.candidates}
    ranked = sorted(ctx.candidates, key=lambda c: (-scores[c.ticker], c.ticker))
    return ctx.prioritize(ranked, max_fills=ctx.parameters["max_fills"], scores=scores)
```

In the dashboard, pair [alphas.py](../examples/alphas.py) with
[prioritized_strategies.py](../examples/prioritized_strategies.py).
Select `ranked_momentum` for the built-in version with a positive momentum
filter or `momentum_priority` for a callback that explains those exclusions
in the candidate table.

The policy runs once when there are eligible entry signals with finite values
for every declared alpha. Each candidate has a `ticker`, a `direction` (`long`
or `short`) and completed alpha values. The read-only snapshot includes
`ctx.timestamp`, `ctx.positions`, `ctx.cash`, `ctx.equity` and
`ctx.available_slots` (`None` outside `holding_slots`). These describe the
decision close. At the next open the engine settles exits, then attempts the
chosen entries in order using the existing [sizing rules](#capital-and-order-handling).

- `ctx.prioritize(ranked, max_fills=3)` allows backups if a higher-ranked
  order fails. `ctx.prioritize(ranked[:3])` tries only those three candidates.
- Return each candidate at most once. `ctx.prioritize([])` skips all entries.
  Omitted candidates and unattempted backups expire without rejected orders.
  Existing holdings and exits are unaffected by the selection.
- Under `per_entry`, the budget still uses all eligible unheld tickers.
  The selected list does not change the divisor.
- Use `auto` or `python` for execution. Custom policies run on the Python
  account engine. Structured rules remain vectorized and can share signals.

Use `parameters` to declare settings as named JSON scalars. The callback
reads a frozen copy through `ctx.parameters`. The dashboard previews the
policy ID, required alphas and parameters. These settings and the source
fingerprints travel with the saved strategy and identify its checkpoints.

When you pass the result of `Strategy.compile()` directly to
`Research.backtest`, each account gets a fresh copy of the entry callback
and its live trading rules. They can share state within that account.
Use serializable state for these callbacks. A captured lock, for example,
will fail during planning. If you need to create such objects at startup,
define the strategy in a file and pass the resolved file strategy instead.
Compilation also checks that all policy alphas exist and that the final
strategy mode is `signals`.

### Inspect entry decisions

The order passed to `ctx.prioritize` sets the funding priority. Optional
`scores` and `reasons` annotate the decision without sorting or selecting
anything. Key both by ticker from `ctx.candidates`, including candidates
you exclude. Scores must be finite numbers. Reasons must be nonempty text
of up to 1,024 characters. For example, pass
`reasons={c.ticker: "Below cutoff" for c in ranked[3:]}` when returning
`ranked[:3]`. Leave either annotation out if it doesn't describe your rule.

In a saved account, open **Entry decisions → Inspect entry candidates**.
Filter by ticker, outcome, skip reason or decision date (UTC). Each row
links a decision close to the next open. Rank starts at 1 for the first
choice. A blank rank marks an exclusion or a missing input. The policy's
explanation is separate from the execution outcome. Use `record_id` to
find the corresponding trade for a filled or reduced order.

| Report | Saved policy information |
|---|---|
| Research | Counts of candidates, selections, attempts, fills, rejections and skips, with totals by skip reason |
| Standard | The same totals plus one row per candidate with rank, optional score and explanation, fill limit and outcome |
| Full audit | Standard plus cash, equity and available slots at the decision close and the alpha values read for each candidate. Input lookup stops at the first missing value. |

```python
import polars as pl

result = run.results[0]  # An account with a policy, Standard or Full audit
print(result.metadata["entry_summary"])
skipped = (result.scan_table("entry_decisions")
           .filter(pl.col("status") == "skipped")
           .select("decision_timestamp", "symbol", "rank", "score", "policy_reason", "reason")
           .head(20).collect())
```

Each candidate counts as either an order attempt or a skip.
A reduced fill counts as a fill. Skips include `missing_alpha`,
`policy_excluded`, `max_fills`, `no_available_holdings`,
`insufficient_cash_for_fixed_allocation` and `insufficient_cash`.
When multiple limits apply, the fill limit takes precedence, then the
slot limit, then funding. A submitted order can still be rejected, for
example if the opening bar has no volume. Only attempts count toward
order rejection rates. The summary CSV includes the policy totals, and
the ZIP contains the available decision rows. A custom metric such as
`entry_filled` keeps its column name. In that case the policy count uses
`entry_summary_filled`, with a numeric suffix if needed. Older runs
remain readable with their original detail.

## Portfolio strategies

Add another strategy to the same strategy file. A portfolio uses explicit
weights and an optional final screening rule.

```python
portfolio = strategies.create("balanced", "Daily targets", "15m", mode="portfolio")


@portfolio.filter(timeframe="1d", alphas=["risk"])
def liquid_universe(ctx):
    return ctx.top_n("risk", 100, prefer="lower")


portfolio.allocation(
    selection=liquid_universe,
    weights=[dict(factor="momentum_20", weight=2),
             dict(factor="risk", weight=1, direction=-1)],
    schedule=dict(name="daily"),
    portfolio=dict(name="equal_weight", config=dict(top_n=10)),
)
```

Scoring uses weighted averages of cross-sectional percentile ranks. Higher
values are preferred unless `direction=-1`. Ties share average ranks.
Use `strategies.bind(id=..., name=..., execution_timeframe=..., worker=...,
alphas=[...])` to expose a specialized existing account or bracket policy.
A worker factory receives the selected alpha definitions keyed by ID.

## Compare strategies

In **Backtest**, enable **Compare strategies**. Pick one or more trusted
**Strategy files**. The dashboard lists the strategies defined in those files.
Choose a shared alpha library or enable **Choose alpha files separately**.
You can restrict the list to one execution interval. To compare a subset,
turn off **Run all matching strategies** and select at least two strategies.
The source path distinguishes identical IDs from different files.

To try a parameter grid, select only [generated_strategies.py](../examples/generated_strategies.py)
with [alphas.py](../examples/alphas.py) and leave **Run all matching strategies**
checked. The example combines two daily momentum rankings (top 5 or 20),
two 15-minute SMA pairs (10/20 or 20/50) and two exit rules. Compare
`top5_sma10_20_crossover` with `top5_sma10_20_bracket` to hold the entry
rules fixed while switching from a reverse crossover to a 2% stop and 3%
profit target. Each call to `add_strategy` binds its own parameters so its
callbacks keep the right values after the loop finishes.

The backtest checks each required feed once, covering the combined warm-up
and trading periods. Every account uses the same validated tickers. If a
ticker fails a required check for any strategy, the normal skip or abort
settings apply to the entire comparison. Adding a strategy with a longer
warm-up or an extra feed can therefore change the common universe.

**Reuse market snapshots** lets a later backtest reuse matching price
feeds. Changing a stop or target can leave all feeds reusable. A new
maximum lookback changes the affected feed's window. Every run checks
current revisions, file checksums and pinned raw inputs before accepting a
match, then determines the common universe and each strategy's readiness.
See [snapshot reuse](backtest_performance.md#reusing-market-snapshots)
for storage, controls and diagnostic fields.

Each account gets the full initial capital and common execution costs. Each
strategy sees its own history window and uses its own signals, positions,
cash and orders. With valid stretches enabled, a shorter lookback can resume
earlier after a gap. Signal sizing controls apply to signal strategies.
Portfolio strategies use their own allocation policies. If a custom portfolio
hook controls its own fills, gap options are unavailable for the comparison.

**Strategy workers** defaults to **Auto**. For substantial comparisons it
runs independent Python processes, up to the number of strategies and physical
CPU cores, with a further limit based on available RAM and the size of the
feeds and cache. Small comparisons use up to two local threads to avoid
process startup costs. Each process maps the same validated market data
from temporary files and limits its internal numeric thread pools. An
explicit worker count is an upper limit. A single strategy runs locally.
After the shared files are ready, **Auto** checks actual memory headroom
again before starting workers. Tickers with different listing dates can
share the common part of their calendar while retaining their own start
times and gap checks.

The scheduler checks available RAM while accounts run. It holds back new
work when RAM is low. Under critical pressure it can stop the process pool
and retry unfinished accounts with fewer workers. If memory is still too
low for one worker, the comparison stops with an error. Allow headroom for
validation, other programs and temporary allocations inside custom code.
Worker limits cannot prevent every possible allocation spike.

**Share indicator calculations** is on by default for signal and portfolio
rule graphs. This includes built-ins, custom windows and full-series
alphas. Each shared series is computed on first use for a ticker, timeframe,
implementation, version, parameters and exact history window. Different
aliases can share the same series. Gap resets and warm-up rules still apply.
**Share market signals** also reuses matching market-only filters, ranks
and entry or exit rules when their clocks, warm-up, inputs and prerequisites
match. Python callbacks still run separately. Each account owns its cash,
positions, risk controls, decisions and orders. Both caches expire when
the comparison finishes. Allow temporary disk space for the shared data
and caches.

For Python rules, several decisions can read the same completed observation.
For example, a 15m rule can use the same hourly history until the next hour
closes. The engine can reuse that immutable history within an account. It
still checks eligibility and calls the rule with the current account state
at every eligible decision. Full audit orders retain their original evidence.

Use deterministic alphas that depend only on their declared inputs. Disable
sharing for calculations with side effects or mutable state. For a sequential
reference run, also set **Strategy workers** to **1**. The Python equivalents
are `workers=1, share_alphas=False` and the CLI flags are
`--workers 1 --no-share-alphas`. Both turn off market signal sharing too.
To keep shared indicators only, use `share_signals=False` or
`--no-share-signals`. Auto can use local threads when a custom
callback cannot be serialized. File strategies get fresh module state per
account. A failed strategy stops the comparison without publishing a partial run.

### Saving and resuming a comparison

Leave **Resume interrupted comparisons** enabled. After an interruption,
choose the same strategies in the same order and run the comparison again.
You can change the worker limit. The engine revalidates the market data and
checks the strategy definitions, engine version, account settings and input
revisions. It verifies each completed account on disk and reruns incomplete
or damaged accounts. Progress shows how many strategies were recovered.
Each unfinished strategy restarts from the beginning of its date range.
Completed runs stay separate and do not supply checkpoints for new runs.

The Python default is `resume=True`. Choose `resume=False` or the CLI flag
`--no-resume` to run a fresh comparison without reading or retaining its
checkpoints. Prepared market data is controlled independently by
`reuse_snapshot`. Disable checkpoint recovery for nondeterministic code or callbacks with external
side effects. Callbacks that cannot be fingerprinted disable recovery.
Checkpoints require this version of the engine. Previous interrupted runs
that only wrote indicator caches have no recoverable strategy results.

During a comparison, the runs directory needs free space for the shared
market snapshot, indicators and output tables. The built-in engines write
orders, trades and large position and factor tables in compressed Parquet
chunks at the selected report detail level. Each completed
account is saved in a private `.backtest-*` directory. Only a complete
comparison appears in **Saved runs**. Its files are linked into place on
the same filesystem, then temporary data is removed. An interrupted attempt
can retain private files until you resume it.

Rankings use the saved metrics. The dashboard reads pages of the selected
account's tables on demand. In Python, accessing `result.orders` explicitly
loads that entire table. For a bounded read, use a lazy scan instead.

```python
leader = batch.results[batch.comparison["result_index"][0]]
first_page = leader.scan_table("orders").slice(0, 100).collect()
```

The results page and `run.manifest["batch_execution"]` record the execution
method, worker count and cache statistics. Misses count the first computation
of each shared series. Hits count subsequent uses. These counts exclude
calculations unique to one account.

Enable **Profile performance**, pass `profile=True` or use `--profile` to
save stage timings and peak process memory. [Backtest performance](backtest_performance.md)
explains these fields and how to reproduce the benchmark.

**Strategy ranking** sorts total P&L from highest to lowest. It uses final
equity less initial capital, including open positions and execution costs.
Equal unrounded values share a rank. The leading account opens first.
Use **Inspect result** to check another account's equity curve, trades,
orders and stale valuations. **Saved runs** reopens the entire comparison.
To keep a copy outside the runs directory, [export a full ZIP or a summary
CSV](../README.md#saved-results-and-reproducibility). Only the ZIP can
restore the interactive result.

### Inspect rejected orders

**Strategy ranking** and **Download strategy summary CSV** include total and
rejected order counts and rejection percentages. The percentage across
strategies uses the sum of rejected attempts divided by the sum of all
attempts. An order counts as rejected only when its status is `rejected`.
Reduced fills still count as fills. Repeated signals and retries each count
as separate attempts.

Choose **Inspect result** to see **Order rejections** for one strategy. The
breakdown shows each reason's share of rejections and of all orders. Entry
and exit percentages use their respective attempt counts, including short
entries and covers. An empty denominator has no rate. Rebalancing orders
without an explicit position action have only an overall rate.

**Report detail** controls what you can inspect later. Choose it before the
run using `report_mode=` in Python or `--report-mode` on the CLI.

| Detail | Value | Individual rejected orders | Signal evidence |
|---|---|---|---|
| Full audit (default) | `full` | All | All available evidence |
| Standard | `standard` | All | Executed orders only |
| Research | `research` | None | None |

All three modes retain the financial results, order counts, rejection
rates and reason totals. In Research mode the saved orders table can be
shorter than `metrics["order_count"]`. Rerun with more detail to recover
individual rejections. This setting is independent of `research_mode`,
which controls the price basis.

In [Standard mode with holding slots](backtest_performance.md#standard-reports-with-holding-slots),
the writer can group capacity rejections that share one opening time.
Each attempt keeps its own row, symbol, direction, price, cash and
timestamps. A rejection caused by zero volume still uses the normal
execution path, including any later retry of an exit.

In Full audit and Standard, expand **Rejected orders** to filter by ticker, reason and inclusive UTC
dates. **Inspect rejected order** opens the original signal evidence when
available. Order numbers match **Trades and orders → Orders**, even after
filtering and pagination. Reopening an older run calculates missing metrics
from the saved orders without changing its files.

In Python, `result.metrics["order_rejection_rate"]` is a fraction and
`result.metadata["order_rejections"]` holds counts by reason and action.
For example, read the first 100 rejections without loading the full ledger.

```python
import polars as pl

rejected = (
    leader.scan_table("orders")
    .with_row_index("order_number", offset=1)
    .filter(pl.col("status") == "rejected")
    .select("order_number", "timestamp", "symbol", "side", "reason")
    .head(100)
    .collect()
)
```

## Different pipelines by timeframe

The `multi_15m_1h_4h` example in [strategies.py](../examples/strategies.py)
checks that the latest completed 4h and 1h closes are each above their
10-bar moving average. It buys on a 15m crossover above the 20-bar average
and sells when the 15m close falls below that average.

1. In **Process data**, choose the Massive **15m** raw inputs. If the
   pipeline for your processed 15m bars is missing from **Saved pipeline**,
   enable **Include pipelines from processed data**. Choose the 15m pipeline
   by ID and click **Load saved pipeline**. Add the 15m to 1h resampler,
   generate its session schedule and click **Process and save**. Reload the
   original 15m pipeline and repeat with the 15m to 4h resampler. This keeps
   the same adjustment snapshot across all three feeds.
2. In **Backtest**, select **Processed**, **Massive**, **Choose pipelines by
   timeframe** and **Adjusted-price research**. Choose the example alpha and
   strategy files and select `multi_15m_1h_4h`.
3. Under **Processing pipelines**, choose one saved output for each of
   **15m**, **1h** and **4h**. The ticker list shows symbols common to all
   three selections. Allow enough earlier data for warm-up on each interval.
   Run the backtest and expand **Processing pipelines used** to see the IDs.

For Python and the CLI, set the three environment variables below to the
full pipeline IDs for your outputs. The example dates assume those outputs
include April through December 2025.

```python
import os
from datetime import UTC, datetime
from research import Research, load_files

app = Research("data", "runs")
library = load_files("examples/alphas.py", "examples/strategies.py")
query = dict(
    tickers=["AAPL"], provider="massive", layer="processed", research_mode="adjusted_price",
    start=datetime(2025, 4, 21, tzinfo=UTC), end=datetime(2025, 12, 20, tzinfo=UTC),
    strategies=[library.resolve("multi_15m_1h_4h")],
    pipeline_ids={
        "15m": os.environ["PIPELINE_15M"],
        "1h": os.environ["PIPELINE_1H"],
        "4h": os.environ["PIPELINE_4H"],
    },
)
report = app.preflight(**query)
if report.ok:
    run = app.backtest(**query)
    print(run.manifest["pipeline_ids"])
else:
    print(report.issues)
```

```bash
quant-research backtest --tickers AAPL --provider massive \
  --start 2025-04-21 --end 2025-12-20 --layer processed --research-mode adjusted_price \
  --alpha-file examples/alphas.py --strategy-file examples/strategies.py \
  --strategy-id multi_15m_1h_4h --pipeline-id "15m=$PIPELINE_15M" \
  --pipeline-id "1h=$PIPELINE_1H" --pipeline-id "4h=$PIPELINE_4H"
```

Supply exactly the timeframes required by the selected strategies, including
the execution interval. All feeds use the same provider, price basis and
price transformations. Adjusted feeds must share the same snapshot checksum.
Preflight checks the actual bars and raw parents for each chosen pipeline.
It never substitutes another pipeline or raw data for missing processed bars.
For a shared pipeline, keep using `pipeline_id=...` or a single
`--pipeline-id ID`. The two selection forms are mutually exclusive.

The run records all IDs in `run.manifest["pipeline_ids"]`. For an individual
strategy, `result.metadata["pipeline_ids"]` contains only its required feeds.
The saved file stores a common leading adjustment once. `app.load_run(run_id)`
restores the full recipes for the distinct pipelines in `additional_feeds`.

## Python and CLI

```python
from research import Research, load_files

library = load_files("examples/alphas.py", "examples/strategies.py")
print(library.strategies)
strategy = library.resolve("custom")
print(strategy.lookbacks)
# Supply your normal tickers, dates, source and adjustment settings in query.
run = Research("data", "runs").backtest(strategies=[strategy], **query)

# Reuse the same verified data for several variants.
variants = [library.resolve(key) for key in ("signals", "custom", "intraday")]
batch = Research("data", "runs").backtest(strategies=variants, **query)
print(batch.comparison.select("rank", "strategy", "total_pnl", "total_return"))
leader = batch.results[batch.comparison["result_index"][0]]
```

```bash
quant-research backtest --tickers AAPL MSFT NVDA --provider massive \
  --start 2024-06-06 --end 2024-06-14 \
  --alpha-file examples/alphas.py --strategy-file examples/strategies.py \
  --strategy-id custom --layer processed --pipeline-id "$ADJUSTED_PIPELINE_ID" \
  --research-mode adjusted_price
```

Repeat `--strategy-id` to compare several IDs in one file. For multiple
files, repeat `--strategy-file` with one ID per file in the same order, or
use `--all-strategies` to run every ID in those files. Supply one shared
`--alpha-file` or one per strategy file. The optional `--timeframe` must
match all selected strategies. Omit it for mixed execution intervals.
The `--strategies` option accepts a JSON array of versioned strategies.

## Timing and availability

- The execution timeframe is the fastest interval. For a third calculation
  at 5 minutes, set execution to `5m`, keep the daily and 15-minute factors,
  use a 15-minute confirmation filter, and place the entry and exit rules on
  `5m`. Removing a feed means removing its calculations and references.
- Each factor uses completed bars of its own timeframe. Lookback 20 for an
  SMA means 20 closes. Momentum over 20 changes needs 21 closes. Crossings
  require a preceding observation as well. Warm-up never creates a fill.
- A session date on a daily row labels a bar available only at the exchange
  close. Intraday signal screens use the previous completed session throughout
  the current session. A Monday morning screen normally uses Friday's close.
  A completed 09:30–09:45 bar can trigger an order at the 09:45 open.
- Intraday entry requests expire across a session boundary. Positions can
  remain open for later exits. Daily execution uses the next session open.
  A portfolio decision at the exchange close can use that day's daily factors
  for next-session orders. Calendar schedules need evidence of a period change.
- Use one provider and the XNYS calendar. Multiple feeds use regular sessions,
  with the calendar handling holidays, early closes and DST. No missing feed
  is automatically synthesized. Bounds are inclusive at start and exclusive
  at end. A cutoff through an unfinished bar blocks preflight.
- Adjusted-price research uses stored retrospective adjustments. Absolute
  prices and share units may reflect subsequent actions even when all bars
  used by a decision were completed. The selected universe also lacks a
  historical membership model. Consider both effects when interpreting results.

### Trading during valid stretches

Choose **Trade only during valid stretches** in **Backtest → Trading universe**
or set `trade_valid_stretches=True` in the Python research API. This mode
allows late starts and interruptions on native daily and intraday feeds
and on the regular-hours 15m resamplers described below.
Custom portfolio hooks own their execution and cannot use this option.

Each ticker rebuilds its indicators from the first observed bar after a
break. An entry requires the declared history on every required interval.
For example, with three SMA60 observations on both daily and 15-minute
feeds, a 15-minute interruption requires 62 fresh 15-minute closes. Daily
history continues to advance independently. A daily gap instead requires
62 fresh daily closes. Daily ranks remain fixed for the next intraday
session. A ticker can participate in a daily screen even if no subsequent
open turns out to be tradable.

For the built-in regular-hours 15m to 1h and 15m to 4h pipelines, with
optional corporate-action adjustment, preflight checks the actual 15m
inputs in each scheduled interval, including short closing intervals.

- A wholly empty interval, or an incomplete interval omitted by `drop`,
  breaks history on that feed. A ticker can resume after the required
  number of consecutive usable bars. Trading on earlier valid history
  remains possible.
- With `aggregate_available`, a nonempty partial bar counts toward signal
  history. A decision requires the latest completed interval to contain
  its final 15m observation. Earlier prices can still be stale. Missing
  observations can reflect inactivity or lost data.
- If any strategy executes on the resampled feed, a partial execution bar
  still fails validation. Its first available trade could come after the
  scheduled open. Keep 15m execution to use partial 1h and 4h signal history.
- Explicitly discarded observations, missing outputs with sufficient raw
  inputs, unexpected outputs and invalid source revisions still fail.
  Leave valid stretches off to require complete coverage.

**Fill isolated missing intraday bars** works independently. With both
options enabled, an isolated slot between real bars in the same session
contributes its previous-close price and zero volume to history only once
the next real bar has closed. A gap cannot itself trigger a signal. A sell
rule requesting three SMA20 values needs 22 usable closes, even when the
entry window needs 62. A missing daily screen is unknown and cannot by
itself force an exit.

## Capital and order handling

**Signals** supports overnight positions, optional session-close liquidation,
a maximum number of holding sessions, fixed and trailing stops, take-profit fractions,
short signals and `exit_on_screen_failure` for a named daily screen. A gap
can change the fill price. When both stop and target are reached within a bar,
the stop takes priority. Open positions at the test boundary are marked at the
last included close.

The simulator rejects orders on bars reporting zero volume. This uses the
execution bar's final volume as a proxy for tradability. Signals themselves
only use bars completed before the order. The model assumes positive-volume
bars can fill the affordable quantity, without a participation limit.

| Signal allocation | Budget |
| --- | --- |
| `holding_slots` | Divide available cash by remaining slots. The dashboard starts with 25 slots. |
| `per_entry` | Divide available cash among eligible unheld tickers. This is the Python and CLI default. |
| `fixed_tenth` | Use `entry_percentage` of initial capital, default 10%. Skip unfunded entries. |

In valid-stretches mode, `per_entry` counts unheld tickers with complete
windows at the decision close. The next bar's volume never changes this
budget. Failed entries expire. Signal and screen-failure exits rejected
for zero volume wait for the next positive-volume open and retain their
original decision evidence. Protective orders and mandatory exits take
priority. Positions still consume cash, margin and slots during gaps.
The last observed close supplies the valuation until a new price arrives.
The simulator assumes no sale or payout when the data ends.

**Portfolio** supports long-only `equal_weight`, `score_weight` and
`inverse_volatility` allocations. For inverse volatility, specify the ID of
an explicit sizing factor as `volatility_factor`. It can be omitted from the
score weights. The default example prefers high momentum and low volatility,
selects up to ten symbols, reserves 5% cash and caps each position at 10%.
An explicit exclusion targets zero exposure, subject to trading constraints.
Unavailable inputs leave an existing position frozen.
Unfilled portfolio orders expire at their intended open. The next scheduled
decision uses the then-current data and holdings.

Choose `every_n_bars`, `daily`, `weekly` or `monthly`. In Python the default is
daily for an entirely daily set of factors and rules, otherwise each execution
bar. Explicit schedules override the default. Costs, turnover, minimum weight
change, cash reserve and weight caps constrain trades. Configure funding as
`pro_rata` or `score_priority` and sale proceeds as `same_open` or `next_open`.
A frequent schedule on a large universe increases the number of saved factor
observations as well as trading opportunities.

## Audit and extensions

For valid stretches the equity table records `stale_position_count` at each
close. The saved manifest includes `stale_positions` for unresolved end marks
and `entry_windows` for the number of tradable opens after ready decisions,
before filters, signals and rebalance scheduling. These retrospective counts
are reporting only. Each feed records `unavailable_bars` and, when enabled,
`synthetic_bars` by ticker. Resampled signals also report `partial_bars`
and the subset missing their last 15m observation in `stale_closes`.
Up to 64 timestamps are stored directly per list.
Longer lists use a base64-encoded bit mask on the exchange calendar, starting
at `first_label` and covering `slots` bars, including warm-up. Bits run from
most to least significant within each byte. A set bit marks a gap of that kind.

`research.load_run(run_id)` verifies stored artifacts. The manifest includes
the strategy version and configuration, required lookbacks, source revisions,
effective start times, exclusions and assumptions. Full audit signal orders carry
`signal_evidence` with rule outcomes and factor close times. Portfolio runs
include `factor_values`, `targets`, `positions` and `rebalances`. Inspect
`__closed_at` and `__selected` alongside the score to diagnose a rebalance.

File-backed runs also store the strategy ID and version, active definitions
and SHA-256 fingerprints of both selected files and imported local helpers.
Saved results can reopen without importing the source. Keep a versioned copy
of private files and dependencies for exact reproduction. A checksum alone
cannot recreate the source.
