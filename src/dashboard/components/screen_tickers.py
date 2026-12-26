"""Resolve report labels without changing the security keys used by screening."""

from collections import Counter
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from zoneinfo import ZoneInfo

import polars as pl
import streamlit as st

from data_pipeline.exceptions import DataPipelineError
from data_pipeline.security_master import is_security_id, load_master
from dashboard.components.security_histories import master_periods, period_labels, ticker_label
from research.errors import ResearchError
from research.screening.history import screen_master_id


_EXCHANGE = ZoneInfo("America/New_York")


def screen_tickers(research, source, *, master_id=None):
    """Resolve the report's own source, even if the editor now points elsewhere."""
    if source["provider"] != "massive" or not any(map(is_security_id, source["tickers"])):
        return ScreenTickers({})
    try:
        if getattr(research, "simulation", None) is not None:
            periods = research.pipeline.ticker_periods(source["tickers"])
            return ScreenTickers({s: periods.get(s, ()) for s in source["tickers"]})
        # Older saved reports predate the explicit security master reference.
        key = master_id or source.get("security_master") or screen_master_id(research, source)
        if key:
            master = load_master(research.pipeline.store.data_dir, key)
            return ScreenTickers(master_periods(master, source["tickers"]))
    except (DataPipelineError, ResearchError, OSError):
        pass
    st.warning("Ticker history could not be verified for this screen. Some names are unavailable.")
    return ScreenTickers(dict.fromkeys(source["tickers"], ()))


@dataclass(frozen=True)
class ScreenTickers:
    periods: dict[str, tuple[tuple[date, date, str], ...]]

    @cached_property
    def unavailable(self):
        return period_labels(self.periods, {})

    def _name(self, sid, day, first=None):
        periods = self.periods.get(sid, ())
        if first is not None:
            names = []
            for start, end, ticker in periods:
                if start <= day and first <= end and (not names or names[-1] != ticker):
                    names.append(ticker)
            if names:
                return " → ".join(names)
        for start, end, ticker in reversed(periods):
            if start <= day:
                return ticker if day <= end else f"{ticker} (last {end})"
        # Never borrow a future name or another issuer's ticker.
        return ticker_label(sid, self.unavailable)

    def labels(self, symbols, through, *, since=None):
        if not self.periods:
            return {}
        if through is None:
            return {s: ticker_label(s, self.unavailable) for s in symbols}
        day = through.astimezone(_EXCHANGE).date()
        first = since.astimezone(_EXCHANGE).date() if since else None
        labels = {sid: self._name(sid, day, first) for sid in symbols}
        # Streamlit maps selectbox labels back to keys. Distinguish two
        # issuers that used the same ticker over different parts of a study.
        counts = Counter(labels.values())
        for sid, label in labels.items():
            if counts[label] > 1 and self.periods.get(sid):
                labels[sid] = f"{label} (from {self.periods[sid][0][0]})"
        return labels

    def dated(self, frame, *, through=None):
        """Label events and outcomes at their close, and episodes across their span."""
        if not self.periods or frame.is_empty():
            return frame

        def day(column):
            return pl.col(column).dt.convert_time_zone("America/New_York").dt.date()

        if through is None:
            rows = frame.select("ticker", day("closed_at")).iter_rows()
            names = [self._name(sid, close) for sid, close in rows]
        else:
            last = through.astimezone(_EXCHANGE).date()
            rows = frame.select("ticker", day("start"), day("end")).iter_rows()
            names = [self._name(sid, end or last, start) for sid, start, end in rows]
        return _display_frame(frame, pl.Series("ticker", names, dtype=pl.String))


def _display_frame(frame, ticker):
    # Missing-data diagnostics can include the provider's source key.
    if "reason" in frame.columns:
        return frame.with_columns(ticker, pl.col("reason").str.replace_all(r"SID_[0-9A-F]{32}", "this security"))
    return frame.with_columns(ticker)


def named_frame(frame, labels):
    if not labels or "ticker" not in frame.columns:
        return frame
    return _display_frame(frame, pl.col("ticker").replace(labels))
