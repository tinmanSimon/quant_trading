"""Calendar-aligned inputs shared by signals, target portfolios and strategy hooks."""

from bisect import bisect_left, bisect_right
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from operator import attrgetter
from threading import Lock

from data_pipeline import DataQuery, InvalidDataRequestError
from data_pipeline.storage.recipes import recipe_session

from .availability import entry_windows, execution_readiness, gap_record
from .datasets import DatasetSnapshot, PreflightReport, normalize_tickers, prepare_snapshot, resolve_histories
from .errors import PreflightError, ResearchError
from .instruments import Instrument, expected_bars
from .processed import AdjustmentValidation
from .timeframes import INTRADAY_DURATIONS


def _midnight(stamp):
    return stamp.replace(hour=0, minute=0, second=0, microsecond=0)


def _feed_intervals(instrument, strategy, selected, start, end, calendars=None):
    """Request only higher bars already closed at a possible decision instant.

    An auxiliary stream's first requested observation is itself part of
    the warm-up. Its calendar label can be far earlier than the start of
    execution, or on Friday for a Monday open.
    """
    execution, lookbacks = strategy.execution_timeframe, strategy.lookbacks
    yield execution, start, end, lookbacks[execution]
    calendars = {} if calendars is None else calendars
    # Work outwards from the execution clock. For non-nested grids (e.g.
    # 90m -> 1h -> 5m) a filter's most recent input can be older than the
    # most recent close at the requested start.
    required_at = {tf: selected[0].open for tf in lookbacks}
    for tf in sorted(lookbacks.keys() - {execution},
                     key=lambda key: INTRADAY_DURATIONS.get(key, timedelta(days=1))):
        key = tf, _midnight(selected[0].open), _midnight(selected[-1].open) + timedelta(days=1)
        if key not in calendars:
            calendars[key] = expected_bars(instrument, timeframe=tf, lookback=1, start=key[1], end=key[2])
        bars = calendars[key]
        if tf == "1d":
            # A scheduled portfolio decision at the exchange close can use
            # that close for next-session orders. Intraday entry screens stay
            # frozen on the prior session, including at the final close.
            include_close = strategy.mode == "portfolio" and bars[-1].close <= selected[-1].close
            first, last = bars[0], bars[-1] if include_close else bars[-2]
        else:
            first = bars[bisect_right(bars, required_at[tf], key=attrgetter("close")) - 1]
            last = bars[bisect_right(bars, selected[-1].close, key=attrgetter("close")) - 1]
            if first.close.date() == selected[0].open.date():
                for child, parent in strategy.clock_dependencies:
                    if child == tf:
                        required_at[parent] = min(required_at[parent], first.close)
        yield tf, first.timestamp, last.close, lookbacks[tf] - 1


@dataclass(frozen=True)
class _CombinedInputs:
    execution_timeframe: str
    lookbacks: dict
    mode: str
    members: tuple


def combined_inputs(inputs):
    """Validate all requested feeds once, even when execution clocks differ."""
    members = tuple(inputs)
    if not members:
        raise ResearchError("Choose at least one strategy.")
    if len(members) == 1:
        return members[0]
    lookbacks = {}
    for member in members:
        for tf, n in member.lookbacks.items():
            lookbacks[tf] = max(lookbacks.get(tf, 0), n)
    execution = min(lookbacks, key=lambda tf: INTRADAY_DURATIONS.get(tf, timedelta(days=1)))
    mode = "custom" if any(member.mode == "custom" for member in members) else "batch"
    return _CombinedInputs(execution, lookbacks, mode, members)


def _plan_key(member):
    return (member.execution_timeframe, member.mode, frozenset(member.lookbacks.items()),
            frozenset(getattr(member, "clock_dependencies", ())))


@dataclass(frozen=True)
class _Plan:
    execution: str
    first_open: datetime
    windows: dict


@dataclass(frozen=True, kw_only=True)
class _BatchSnapshot(DatasetSnapshot):
    plans: dict
    view_cache: dict = field(default_factory=dict, repr=False, compare=False)
    view_lock: Lock = field(default_factory=Lock, repr=False, compare=False)


def _batch_intervals(instrument, batch, selected, start, end, trading_period):
    """Plan each graph separately so unrelated clock dependencies cannot combine.

    A daily feed may be an execution clock in one graph and a frozen screen
    in another. Merge their actual covered bars, including the final session
    only when requested, and keep each graph's own bounds for the simulation.
    """
    selections = {batch.execution_timeframe: selected}
    plans, calendars = {}, {}
    for member in batch.members:
        key = _plan_key(member)
        if key in plans:
            continue
        tf = member.execution_timeframe
        if tf not in selections:
            selections[tf] = expected_bars(instrument, timeframe=tf, start=start, end=end,
                                            trading_period=trading_period)
        grid = selections[tf]
        intervals = _feed_intervals(instrument, member, grid, start, end, calendars)
        plans[key] = _Plan(tf, grid[0].open, {k: (a, b, n) for k, a, b, n in intervals})

    intervals = []
    for tf in sorted(batch.lookbacks, key=lambda t: INTRADAY_DURATIONS.get(t, timedelta(days=1))):
        windows = [p.windows[tf] for p in plans.values() if tf in p.windows]
        first = min(a for a, _, _ in windows)
        last = max(b for _, b, _ in windows)
        warmup = max(n for _, _, n in windows)
        if any(a != first for a, _, _ in windows):
            # Earlier requests may already cover some of another strategy's
            # warm-up. Count calendar slots, including half-days and holidays.
            grid = expected_bars(instrument, timeframe=tf, start=first, end=last, trading_period=trading_period)
            warmup = max(n - bisect_left(grid, a, key=attrgetter("timestamp")) for a, _, n in windows)
        intervals.append((tf, first, last, warmup))
    return plans, intervals


def _bounds(feed, symbol, window):
    bars = feed.bars[symbol]
    first, last, warmup = window
    start = max(0, bisect_left(bars, first, key=attrgetter("timestamp")) - warmup)
    end = bisect_left(bars, last, key=attrgetter("timestamp"))
    # A missing prefix in this slice could be an interior, filled gap in a
    # longer history. Do not initialize indicators with a carried-in price.
    if start < end and start and feed.manifest.get("skip_initial_missing_bars"):
        if feed.observed:
            # Partial aggregates contain actual observations even when
            # their last quarter is absent. They can start a history window.
            real = (feed.availability[symbol] if symbol in feed.manifest.get("partial_bars", {})
                    else feed.observed[symbol])
            if not real[start]:
                start += int(real[start:end].argmax())
                if not real[start]:
                    start = end
        elif symbol in feed.manifest.get("synthetic_bars", {}):
            if bars[start].timestamp.isoformat() in feed.manifest["synthetic_bars"][symbol]:
                start += 1
    return start, end


def _effective_start(feeds, symbol, plan):
    """Wait for this ticker's required closes on this strategy's clocks."""
    ready = plan.first_open
    for tf, window in plan.windows.items():
        bars = feeds[tf].bars[symbol]
        first, end = _bounds(feeds[tf], symbol, window)
        i = first + window[2]
        if i >= end:
            return None
        if tf == plan.execution:
            execution, start, stop = bars, i, end
        else:
            ready = max(ready, bars[i].close)
    i = bisect_left(execution, ready, start, stop, key=attrgetter("open"))
    return execution[i].timestamp if i < stop else None


def _view(feed, window):
    """Slice Arrow buffers and masks without re-reading or copying market data."""
    frames, bars, availability, observed, slices = {}, {}, {}, {}, {}
    for symbol, grid in feed.bars.items():
        first, last = _bounds(feed, symbol, window)
        key = id(grid), first, last
        if key not in slices:
            slices[key] = grid[first:last]
        bars[symbol] = slices[key]
        frames[symbol] = feed.frames[symbol].slice(first, last - first)
        if feed.availability:
            availability[symbol] = feed.availability[symbol][first:last]
            observed[symbol] = feed.observed[symbol][first:last]
            availability[symbol].setflags(write=False)
            observed[symbol].setflags(write=False)
    manifest = dict(feed.manifest, start=window[0].isoformat(), end=window[1].isoformat(),
                    lookback=window[2])
    return DatasetSnapshot(frames, bars, manifest, feed.report, availability=availability, observed=observed)


def strategy_snapshot(shared, strategy):
    """Coalesce concurrent variants with the same clocks, keeping just one cached view.

    The engines read these snapshots. Custom hooks receive clones, and each
    simulation owns its factor store, signals and ledger.
    """
    if not isinstance(shared, _BatchSnapshot):
        return shared
    plan_key = _plan_key(strategy)
    key = plan_key, getattr(strategy, "same_session_entries", True)
    with shared.view_lock:
        if key not in shared.view_cache:
            shared.view_cache.clear()
            shared.view_cache[key] = _strategy_view(shared, strategy, shared.plans[plan_key])
        return shared.view_cache[key]


def _strategy_view(shared, strategy, plan):
    """Expose only the bars that a standalone graph would use for its indicators."""
    execution = plan.execution
    raw = {shared.manifest["timeframe"]: shared, **shared.additional_feeds}
    starts = {s: _effective_start(raw, s, plan) for s in shared.frames}
    feeds = {tf: replace(_view(raw[tf], window), effective_starts=starts)
             for tf, window in plan.windows.items()}
    readiness = execution_readiness(feeds, strategy.lookbacks, execution, portfolio=strategy.mode == "portfolio")
    for mask in readiness.values():
        mask.setflags(write=False)
    primary = replace(feeds.pop(execution), entry_readiness=readiness)
    manifest = dict(primary.manifest, flow="unified", lookbacks=dict(strategy.lookbacks),
                    **_feed_metadata(primary, feeds), first_execution_open=plan.first_open.isoformat(),
                    alignment=_alignment(strategy), effective_starts={s: t.isoformat() for s, t in starts.items()})
    if readiness:
        manifest["entry_windows"] = entry_windows(primary, strategy)
    return replace(primary, manifest=manifest, additional_feeds=feeds)


def _alignment(strategy):
    if isinstance(strategy, _CombinedInputs):
        return "per_strategy_v1"
    return "completed_at_rebalance_v1" if strategy.mode == "portfolio" else "completed_signals_frozen_daily_screen_v1"


def _feed_metadata(primary, feeds):
    """Keep each feed's lineage and save the full recipe once per distinct ID."""
    keys = ("start", "end", "sources", "parent_sources", "synthetic_bars", "unavailable_bars",
            "partial_bars", "stale_closes", "pipeline_id")
    additional = {tf: {k: feed.manifest[k] for k in keys if k in feed.manifest} for tf, feed in feeds.items()}
    if "pipeline_id" not in primary.manifest:
        return {"additional_feeds": additional}
    ids = {primary.manifest["timeframe"]: primary.manifest["pipeline_id"]}
    for tf, feed in feeds.items():
        identifier = feed.manifest["pipeline_id"]
        if identifier not in ids.values():
            additional[tf]["processors"] = feed.manifest["processors"]
        ids[tf] = identifier
    return {"additional_feeds": additional, "pipeline_ids": ids}


def _feed_pipelines(layer, required, pipeline_id, pipeline_ids):
    """Resolve the complete feed selection before reading any market data."""
    if pipeline_ids is None:
        return dict.fromkeys(required, pipeline_id)
    if layer != "processed":
        raise ResearchError("pipeline_ids requires layer='processed'.")
    if pipeline_id is not None:
        raise ResearchError("Specify either one pipeline_id or a pipeline_ids mapping.")
    if not isinstance(pipeline_ids, Mapping):
        raise ResearchError("pipeline_ids must map each required timeframe to a processing pipeline ID.")
    selected = {}
    for timeframe, identifier in pipeline_ids.items():
        if not isinstance(timeframe, str) or not isinstance(identifier, str) or not identifier.strip():
            raise ResearchError("pipeline_ids requires a timeframe and nonempty pipeline ID for each feed.")
        try:
            query = DataQuery(layer=layer, timeframe=timeframe, pipeline_id=identifier)
        except InvalidDataRequestError as exc:
            raise ResearchError(f"Invalid pipeline_ids entry for {timeframe!r}. {exc}") from exc
        if query.timeframe in selected:
            raise ResearchError(f"Duplicate pipeline selection for {query.timeframe}.")
        selected[query.timeframe] = query.pipeline_id
    missing = required.keys() - selected.keys()
    extra = selected.keys() - required.keys()
    if missing or extra:
        problems = []
        if missing:
            problems.append("missing " + ", ".join(sorted(missing)))
        if extra:
            problems.append("unused " + ", ".join(sorted(extra)))
        raise ResearchError(f"pipeline_ids must match the required timeframes ({', '.join(problems)}).")
    return selected


def validate_feed_basis(primary, feed, execution, tf):
    """Require compatible units before comparing prices across timeframes."""
    for key in ("price_basis", "corporate_action_adjustment", "price_transformations"):
        if feed.get(key) != primary.get(key):
            hint = ("Reuse the same corporate-action snapshot for every timeframe."
                    if key == "corporate_action_adjustment" else
                    "Use the same price transformations on every timeframe.")
            raise ResearchError(f"{tf} has incompatible {key} with the {execution} execution feed. {hint}")


def _feed_report(report, timeframe):
    return PreflightReport(
        tuple(replace(issue, message=f"{timeframe} · {issue.message}") for issue in report.issues),
        tuple(f"{timeframe} · {note}" for note in report.notes),
        tuple(dict(warning, timeframe=timeframe) for warning in report.warnings),
    )


def _subset(snapshot, starts):
    """Keep rankings, execution, and provenance on the same eligible universe."""
    manifest = dict(snapshot.manifest, tickers=list(starts))
    for key in ("sources", "parent_sources", "instruments"):
        if key in manifest:
            manifest[key] = {symbol: manifest[key][symbol] for symbol in starts}
    for key in ("partial_bars", "stale_closes"):
        if key in manifest:
            manifest[key] = {s: record for s, record in manifest[key].items() if s in starts}
    for key in ("synthetic_bars", "unavailable_bars"):
        if key in manifest:
            manifest[key] = {s: gap_record(snapshot, s, key, stamps)
                             for s, stamps in manifest[key].items() if s in starts}
    return replace(snapshot, frames={s: snapshot.frames[s] for s in starts},
                   bars={s: snapshot.bars[s] for s in starts},
                   availability={s: mask for s, mask in snapshot.availability.items() if s in starts},
                   observed={s: mask for s, mask in snapshot.observed.items() if s in starts},
                   effective_starts=starts, manifest=manifest)


def prepare_multi_snapshot(pipeline, *, tickers, strategy, timeframe, start, end, provider,
                           calendar, instruments, layer, pipeline_id=None, pipeline_ids=None, as_of, research_mode,
                           skip_initial_missing_bars, skip_problematic_tickers, trading_period, progress=None,
                           fill_isolated_intraday_bars=False, trade_valid_stretches=False, snapshot_cache=None):
    query = DataQuery(timeframe=timeframe, provider=provider, start=start, end=end)
    execution = strategy.execution_timeframe
    if type(fill_isolated_intraday_bars) is not bool:
        raise ResearchError("fill_isolated_intraday_bars must be a boolean.")
    if type(trade_valid_stretches) is not bool:
        raise ResearchError("trade_valid_stretches must be a boolean.")
    if trade_valid_stretches and strategy.mode == "custom":
        raise ResearchError("Custom portfolio execution cannot enforce trading only during valid stretches.")
    if fill_isolated_intraday_bars and strategy.mode == "custom":
        raise ResearchError("Custom portfolio execution cannot guarantee no fills on synthetic bars.")
    if query.timeframe != execution:
        raise ResearchError(f"Choose {execution} as the execution timeframe for this strategy.")
    symbols = normalize_tickers(tickers, provider=provider, timeframe=execution, start=start, end=end)
    lookbacks = strategy.lookbacks
    selections = _feed_pipelines(layer, lookbacks, pipeline_id, pipeline_ids)
    symbols, instruments = resolve_histories(
        pipeline, symbols, provider=query.provider, pipeline_id=selections[execution],
        start=query.start, end=query.end, instruments=instruments,
    )
    instrument = Instrument(symbols[0], calendar)
    instruments = instruments or {}
    if ((trading_period != "regular" and len(strategy.lookbacks) > 1) or calendar != "XNYS"
            or any(instruments[s].calendar != calendar for s in symbols if s in instruments)):
        raise ResearchError("All tickers need a common XNYS calendar. Multiple feeds require regular sessions.")
    as_of = datetime.now(UTC) if as_of is None else as_of
    feeds, skipped = {}, {}
    notes, warnings, issues = [], [], []
    failed = False
    receipts = AdjustmentValidation()
    selected = expected_bars(instrument, start=query.start, end=query.end, timeframe=execution,
                             trading_period=trading_period)
    if isinstance(strategy, _CombinedInputs):
        plans, intervals = _batch_intervals(instrument, strategy, selected, query.start, query.end, trading_period)
        execution_feeds = {plan.execution for plan in plans.values()}
    else:
        plans = None
        intervals = _feed_intervals(instrument, strategy, selected, query.start, query.end)
        execution_feeds = {execution}
    with recipe_session():
        for index, (tf, first, last, warmup) in enumerate(intervals):
            def notify(event):
                progress(replace(event, completed=index * len(symbols) + event.completed,
                                 total=len(lookbacks) * len(symbols), unit="ticker intervals"))

            try:
                snap = prepare_snapshot(
                    pipeline, tickers=symbols, timeframe=tf, start=first, end=last, lookback=warmup,
                    provider=provider, calendar=calendar, instruments=instruments, as_of=as_of, layer=layer,
                    pipeline_id=selections[tf], research_mode=research_mode, feed_validation=receipts,
                    snapshot_cache=snapshot_cache,
                    trading_period=trading_period,
                    skip_initial_missing_bars=skip_initial_missing_bars,
                    trade_valid_stretches=trade_valid_stretches,
                    signal_feed=tf not in execution_feeds,
                    fill_isolated_intraday_bars=fill_isolated_intraday_bars and tf != "1d",
                    skip_problematic_tickers=skip_problematic_tickers, progress=notify if progress else None)
            except PreflightError as error:
                # Surface gaps on *all* required intervals in one preflight.
                failed = True
                report = _feed_report(error.report, tf)
            except ResearchError as error:
                raise ResearchError(f"{tf} · {error}") from error
            else:
                feeds[tf] = snap
                report = _feed_report(snap.report, tf)
                for symbol, reason in snap.manifest.get("skipped_tickers", {}).items():
                    skipped.setdefault(symbol, []).append(f"{tf} · {reason}")
            notes.extend(report.notes)
            warnings.extend(report.warnings)
            issues.extend(report.issues)

    if failed:
        raise PreflightError(PreflightReport(tuple(issues), tuple(notes), tuple(warnings)))
    primary = feeds[execution]
    for tf, feed in feeds.items():
        validate_feed_basis(primary.manifest, feed.manifest, execution, tf)
    starts = {}
    for symbol in symbols:
        if symbol in skipped:
            continue
        if plans:
            eligible = [_effective_start(feeds, symbol, plan) for plan in plans.values()]
            first = None if None in eligible else max(eligible)
        else:
            ready = primary.effective_starts[symbol]
            for tf, feed in feeds.items():
                if tf != execution:
                    # With a missing prefix, wait until the last required warm-up
                    # bar actually closed. A UTC session label is not availability.
                    ready = max(ready, feed.bars[symbol][lookbacks[tf] - 1].close)
            first = next((b.open for b in primary.bars[symbol]
                          if b.timestamp >= query.start and b.open >= ready), None)
        if first is None:
            skipped[symbol] = ["No execution bars after all required histories become available."]
            notes.append(f"{symbol} · {skipped[symbol][0]}")
            continue
        starts[symbol] = _midnight(first) if execution == "1d" else first
    if not starts:
        raise ResearchError("No tickers have enough common history across the required timeframes.")
    if skip_problematic_tickers and issues:
        warnings.append({"ticker": "PORTFOLIO", "code": "retrospective_ticker_exclusion",
                         "message": "Excluding tickers using full-period data quality can bias historical rankings."})
    feeds = {tf: _subset(feed, starts) for tf, feed in feeds.items()}
    warnings = [w for w in warnings if w["code"] != "synthetic_bars" or w["ticker"] in starts]
    if trade_valid_stretches and not plans:
        readiness = execution_readiness(feeds, lookbacks, execution, portfolio=strategy.mode == "portfolio")
        feeds[execution] = replace(feeds[execution], entry_readiness=readiness)
    primary = feeds.pop(execution)
    manifest = dict(primary.manifest, flow="unified", lookbacks=lookbacks,
                    first_execution_open=selected[0].open.isoformat(),
                    alignment=_alignment(strategy), **_feed_metadata(primary, feeds),
                    requested_tickers=list(symbols), skipped_tickers={s: " | ".join(v) for s, v in skipped.items()},
                    effective_starts={s: t.isoformat() for s, t in starts.items()}, notes=notes, warnings=warnings,
                    ticker_errors=[{"ticker": i.ticker, "code": i.code, "message": i.message,
                                    "timestamps": [t.isoformat() for t in i.timestamps]} for i in issues])
    if trade_valid_stretches and not plans:
        manifest["entry_windows"] = entry_windows(primary, strategy)
    snapshot = replace(primary, manifest=manifest, additional_feeds=feeds,
                       report=PreflightReport(tuple(issues), tuple(notes), tuple(warnings)))
    return _BatchSnapshot(**vars(snapshot), plans=plans) if plans else snapshot
