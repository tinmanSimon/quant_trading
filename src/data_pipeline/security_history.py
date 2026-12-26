"""Build canonical, unadjusted OHLCV for a reviewed security history.

No network I/O or identity matching occurs here. The caller supplies verified
case-sensitive source windows, which can include exact overlaps. No prices are
interpolated. The vendor files always remain separate and unmodified.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, UTC
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

from .exceptions import DataIntegrityError
from .processing.processors.price_adjustment.validation import (
    OVERNIGHT_HOUR, OVERNIGHT_START, action_date,
)
from .quality import OmittedBar
from .security_master import SecurityMaster


@dataclass(frozen=True)
class HistorySource:
    path: Path
    checksum: str
    symbol: str
    ticker: str
    start: date
    end: date
    dataset_id: str = ""
    omissions: tuple[OmittedBar, ...] = ()


@dataclass(frozen=True)
class Assembly:
    frame: pl.DataFrame
    duplicates: int
    invalid: int
    omissions: tuple[OmittedBar, ...]


def session_start(day: date, timeframe: str) -> datetime:
    if timeframe == "1d":
        return datetime.combine(day, time.min, UTC)
    if timeframe != "15m":
        raise ValueError(f"Unknown history frequency {timeframe}.")
    zone = ZoneInfo("America/New_York")
    if day >= OVERNIGHT_START:
        return datetime.combine(day - timedelta(days=1), time(OVERNIGHT_HOUR), zone).astimezone(UTC)
    return datetime.combine(day, time.min, zone).astimezone(UTC)


def _read(source: HistorySource, timeframe: str) -> pl.DataFrame:
    raw = source.path.read_bytes()
    if sha256(raw).hexdigest() != source.checksum:
        raise DataIntegrityError(f"Source checksum mismatch at {source.path}.")
    frame = pl.read_parquet(raw)
    if not frame.is_empty() and (frame["symbol"].null_count() or
                                 not (frame["symbol"] == source.symbol).all()):
        raise DataIntegrityError(f"Unexpected source symbol at {source.path}.")
    if frame["timestamp"].null_count() or frame["timestamp"].n_unique() != frame.height:
        raise DataIntegrityError(f"Missing or duplicate source timestamps at {source.path}.")
    start = session_start(source.start, timeframe)
    until = session_start(source.end + timedelta(days=1), timeframe)
    return frame.filter(pl.col("timestamp").is_between(start, until, closed="left"))


def assemble(master: SecurityMaster, sid: str, timeframe: str, sources: list[HistorySource]) -> Assembly:
    """Return one row per timestamp. Reject unequal overlaps, unexpected omissions and gaps in identity."""
    frames, omitted = [], set()
    invalid = 0
    convention = "session_date" if timeframe == "1d" else "bar_start"
    for source in sources:
        if source.start > source.end:
            raise ValueError("Empty history window.")
        periods = [p for p in master.by_id[sid] if source.start <= p.end and p.start <= source.end]
        if (not periods or periods[0].start > source.start or periods[-1].end < source.end
                or any(p.ticker != source.ticker for p in periods)):
            raise DataIntegrityError(f"{source.ticker} does not match the reviewed periods of {sid}.")
        selected = _read(source, timeframe)
        for missing in source.omissions:
            day = action_date(missing.timestamp, convention, overnight=True)
            if source.start <= day <= source.end:
                omitted.add(missing)
        if selected.is_empty():
            continue
        if len(periods) > 1:
            for a, b in zip(periods, periods[1:]):
                before = session_start(a.end + timedelta(days=1), timeframe)
                after = session_start(b.start, timeframe)
                if before < after and selected["timestamp"].is_between(before, after, closed="left").any():
                    raise DataIntegrityError(f"Unmapped gap in {source.ticker} at {a.end}.")
        # Only the vendor's explicit zero-low quotes are quarantined. Fail
        # on any other bad bar during canonical validation or prior review.
        bad = pl.col("low") == 0
        if timeframe == "15m" and not source.dataset_id:
            missing = selected.filter(bad)["timestamp"]
            if len(missing):
                invalid += len(missing)
                omitted.update(OmittedBar(t, "Vendor reported zero low") for t in missing)
                selected = selected.filter(~bad)
        frames.append(selected.with_columns(pl.lit(sid).alias("symbol")))
    if not frames:
        raise DataIntegrityError(f"No data for {sid} {timeframe}.")
    frame = pl.concat(frames).sort("timestamp")
    count = frame.height
    if len(frames) > 1:
        duplicates = frame.filter(pl.col("timestamp").is_duplicated())
        if not duplicates.is_empty():
            if duplicates.unique().height != duplicates["timestamp"].n_unique():
                raise DataIntegrityError(f"Conflicting OHLCV for {sid} {timeframe}.")
            frame = frame.unique("timestamp", maintain_order=True)
    return Assembly(frame, count - frame.height, invalid,
                    tuple(sorted(omitted, key=lambda x: (x.timestamp, x.reason))))
