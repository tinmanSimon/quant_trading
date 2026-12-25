"""Subsequent native-bar returns for archived, point-in-time screen decisions."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import batched
from math import ceil

import numpy as np
import polars as pl

from data_pipeline import DataQuery
from data_pipeline.storage.verification import SourceVerification

from ..datasets import NoUsableHistory, prepare_snapshot
from ..errors import PreflightError, ResearchError
from ..instruments import Instrument, expected_bars
from ..processed import AdjustmentValidation
from ..timeframes import bar_duration
from .feeds import market_request
from .market import selection


_TIME = pl.Datetime("us", "UTC")
_KEY = dict(screen_id=pl.String, closed_at=_TIME, horizon=pl.Int64)
_ROWS = dict(_KEY, ticker=pl.String, period=pl.String, change=pl.String, status=pl.String,
             entry_at=_TIME, exit_at=_TIME, entry_price=pl.Float64, exit_price=pl.Float64,
             favorable=pl.Float64, adverse=pl.Float64, eligible=pl.Int64, **{"return": pl.Float64})


@dataclass(frozen=True)
class ScreenPerformance:
    rows: pl.DataFrame
    summary: pl.DataFrame


@dataclass
class _Decision:
    screen: str
    close: datetime
    eligible: set
    samples: dict
    feeds: dict
    receipt: int


def _grid(tf, decisions, horizons, unit, limit):
    """Include just enough sessions for the last requested endpoint, including shortened bars."""
    start = decisions[0].close.replace(hour=0, minute=0, second=0, microsecond=0)
    last = decisions[-1].close
    duration = bar_duration(tf) if unit == "bars" else None
    per_session = ceil(timedelta(hours=6, minutes=30) / duration) if duration else 1
    days = 14 + 2 * ceil(max(horizons) / per_session)
    while True:
        end = limit if days > (limit - last).days else last + timedelta(days=days)
        bars = [b for b in expected_bars(Instrument("XNYS"), timeframe=tf, start=start, end=end) if b.close <= end]
        indices = {b.close: i for i, b in enumerate(bars)}
        if any(point.close not in indices for point in decisions):
            raise ResearchError("A screen decision is outside the current exchange calendar.")
        if unit == "sessions":
            # Use actual exchange bells rather than the last available price
            # of the day. The current session never counts as a future one.
            sessions = expected_bars(Instrument("XNYS"), timeframe="1d", start=start, end=end)
            session_index = {bar.close.date(): i for i, bar in enumerate(sessions)}

            def target(close, horizon):
                position = session_index[close.date()] + horizon
                return indices.get(sessions[position].close) if position < len(sessions) else None
        else:
            def target(close, horizon):
                position = indices[close] + horizon
                return position if position < len(bars) else None

        stop = target(last, max(horizons))
        if stop is not None or end == limit:
            targets = {(p.close, h): target(p.close, h) for p in decisions for h in horizons}
            return bars if stop is None else bars[:stop + 1], indices, targets
        days *= 2


def _quotes(research, source, pipeline_id, tf, bars, batch, limit):
    # A missing or stale observation invalidates a window even if the market
    # loader supplies a synthetic valuation price at that time.
    data = np.full((len(bars), len(batch), 4), np.nan)
    try:
        feed = prepare_snapshot(research.pipeline, tickers=batch, start=bars[0].timestamp, end=bars[-1].close,
                                timeframe=tf, lookback=0, instruments=research.instruments, as_of=limit,
                                pipeline_id=pipeline_id, signal_feed=True, skip_problematic_tickers=True,
                                trade_valid_stretches=True, feed_validation=AdjustmentValidation(), **source)
    except (NoUsableHistory, PreflightError):
        return data
    for j, symbol in enumerate(batch):
        if symbol in feed.frames:
            frame = feed.frames[symbol]
            target = data[-frame.height:, j]
            target[:] = frame.select("open", "high", "low", "close").to_numpy()
            target[~feed.observed[symbol]] = np.nan
    return data


def _proof(research, symbols, feeds, pipelines, source, verification):
    result = {}
    for tf, end in feeds.items():
        query = DataQuery(timeframe=tf, end=end, provider=source["provider"], layer=source["layer"],
                          pipeline_id=pipelines[tf])
        result[tf], _ = selection(research.pipeline, query, symbols, verification)
        if result[tf] is None:
            raise ResearchError("Cannot verify market files for archived screen outcomes.")
    return result


def _revised(point, ticker, archived, current):
    # A later, disjoint file cannot alter an earlier decision. A replacement
    # overlapping the cutoff must be revalidated by rebuilding the study.
    for tf, close in point.feeds.items():
        if close and tf in archived:
            prior = archived[tf].get(ticker, ())
            live = current[tf].get(ticker, ())
            if {r for r in prior if r[0] < close} != {r for r in live if r[0] < close}:
                return True
    return False


def _measure(prices, index, target, entry):
    """Return a vector per field. Missing observations propagate through every measure."""
    if target is None:
        return None
    future = prices[index + 1:target + 1]
    opening = future[0, :, 0] if entry == "next_open" else prices[index, :, 3]
    exit_price = future[-1, :, 3]
    good = np.isfinite(prices[index, :, 3]) & np.isfinite(future).all(axis=(0, 2)) & (opening > 0)
    base = np.where(good, opening, np.nan)
    return (base, exit_price, exit_price / base - 1,
            np.maximum(0., future[:, :, 1].max(axis=0) / base - 1),
            np.minimum(0., future[:, :, 2].min(axis=0) / base - 1))


def _returns(history, tf, decisions, horizons, unit, entry, limit, metadata, archived, benchmarks):
    research = history.research
    bars, indices, targets = _grid(tf, decisions, horizons, unit, limit)
    symbols = sorted(set().union(*(point.eligible for point in decisions)))
    ends = {}
    for point in decisions:
        for feed, stamp in point.feeds.items():
            if stamp:
                ends[feed] = max(stamp, ends.get(feed, stamp))
    ends[tf] = bars[-1].close
    selected = metadata.get("pipeline_ids")
    _, pipelines, source, _ = market_request(
        research, dict.fromkeys(ends, 1), tickers=symbols, as_of=limit,
        provider=metadata.get("provider"), layer=metadata.get("layer"),
        pipeline_ids={k: selected[k] for k in ends} if selected else None,
        research_mode=metadata.get("research_mode", "strict"))
    sums = defaultdict(float)
    counts = defaultdict(int)
    size = min(128, max(1, 2_000_000 // len(bars)))
    for batch in batched(symbols, size):
        with research.pipeline.read_session():
            current = _proof(research, batch, ends, pipelines, source, SourceVerification({}))
            prices = _quotes(research, source, pipelines[tf], tf, bars, batch, limit)
        for point in decisions:
            prior = archived[point.receipt]
            eligible = [(j, ticker, _revised(point, ticker, prior, current))
                        for j, ticker in enumerate(batch) if ticker in point.eligible]
            i = indices[point.close]
            for horizon in horizons:
                target = targets[point.close, horizon]
                values = _measure(prices, i, target, entry)
                key = point.screen, point.close, horizon
                for j, ticker, revised in eligible:
                    status = "revised" if revised else "pending" if values is None else "missing"
                    fields = {}
                    if not revised and values is not None and np.isfinite(values[2][j]):
                        status = "complete"
                        sums[key] += float(values[2][j])
                        counts[key] += 1
                        if ticker in point.samples:
                            fields = {name: float(col[j]) for name, col in zip(
                                ("entry_price", "exit_price", "return", "favorable", "adverse"), values, strict=True)}
                            fields.update(entry_at=point.close if entry == "close" else bars[i + 1].open,
                                          exit_at=bars[target].close)
                    if ticker in point.samples:
                        yield dict(screen_id=point.screen, closed_at=point.close, ticker=ticker,
                                   period=point.close.strftime("%Y-%m"), change=point.samples[ticker],
                                   horizon=horizon, eligible=len(point.eligible), status=status, **fields)

    benchmarks.extend((*key, n, sums[key] / n) for key, n in counts.items())


def performance(history, horizons, *, horizon_unit, entry, sample, group_by, as_of):
    """Measure returns from decision close or next native open to future session or bar closes.

    Returns are fractions. The comparison universe includes every ticker with
    a known decision and complete outcome at the same close and horizon.
    """
    if entry not in ("close", "next_open") or sample not in ("entered", "all"):
        raise ValueError("Choose entry='close' or 'next_open' and sample='entered' or 'all'.")
    if horizon_unit not in ("sessions", "bars"):
        raise ValueError("Choose horizon_unit='sessions' or 'bars'.")
    horizons = tuple(dict.fromkeys(horizons))
    if not horizons or any(type(n) is not int or n < 1 for n in horizons):
        raise ValueError("Supply positive integer horizons.")
    groups = [group_by] if isinstance(group_by, str) else list(group_by)
    if set(groups) - {"screen_id", "ticker", "period"} or len(groups) != len(set(groups)):
        raise ValueError("Group by distinct screen_id, ticker or period columns.")
    limit = history.limit if as_of is None else as_of
    if not isinstance(limit, datetime) or limit.utcoffset() is None or limit > history.limit:
        raise ResearchError("Use a timezone-aware cutoff no later than the current clock.")
    limit = limit.astimezone(UTC)
    metadata = history.metadata
    points = defaultdict(list)
    for header, rows, feeds, receipt in history._timeline(as_of=limit):
        matches = {s: change for s, m, change, _ in rows if m and (sample == "all" or change == "entered")}
        if matches:
            key = header["screen_id"]
            eligible = {s for s, m, _, _ in rows if m is not None}
            tf = metadata["timeframes"][key]
            points[tf].append(_Decision(key, header["closed_at"], eligible, matches, feeds, receipt))

    archived = dict(history._proofs({point.receipt for records in points.values() for point in records}))
    # Stream individual records directly into Polars. The small denominator
    # table is complete only after every ticker batch has contributed.
    benchmarks = []
    records = (row for tf, decisions in points.items()
               for row in _returns(history, tf, decisions, horizons, horizon_unit, entry, limit,
                                   metadata, archived, benchmarks))
    samples = pl.DataFrame(records, schema=_ROWS)
    baseline = pl.DataFrame(benchmarks, schema=dict(_KEY, universe_count=pl.Int64, universe_return=pl.Float64),
                            orient="row")
    rows = samples.join(baseline, on=list(_KEY), how="left").with_columns(
        pl.col("universe_count").fill_null(0),
        (pl.col("return") - pl.col("universe_return")).alias("excess_return")
    ).sort("closed_at", "screen_id", "ticker", "horizon")
    groups.append("horizon")
    summary = rows.group_by(groups).agg(
        pl.len().alias("samples"),
        *((pl.col("status") == name).sum().alias(name) for name in ("complete", "pending", "missing", "revised")),
        (pl.col("return") > 0).mean().alias("positive_rate"), pl.col("return").mean().alias("mean_return"),
        pl.col("return").median().alias("median_return"), pl.col("favorable").mean().alias("mean_favorable"),
        pl.col("adverse").mean().alias("mean_adverse"),
        pl.col("universe_return").filter(pl.col("status") == "complete").mean().alias("mean_universe_return"),
        pl.col("excess_return").mean().alias("mean_excess_return")).sort(groups)
    return ScreenPerformance(rows, summary)
