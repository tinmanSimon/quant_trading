"""Shared result schemas, time bounds and exact quantity helpers."""

from datetime import UTC, datetime
from decimal import Decimal
import math

import polars as pl

from data_pipeline.schemas import validate_ohlcv

from .models import ExecutionSettings

TIMESTAMP = pl.Datetime("us", "UTC")
EQUITY_SCHEMA = {"timestamp": TIMESTAMP, "valuation_time": TIMESTAMP, "phase": pl.String, "cash": pl.Float64, "holdings": pl.Int64, "price": pl.Float64, "equity": pl.Float64, "cash_exact": pl.String, "equity_exact": pl.String}
TRADE_SCHEMA = {"timestamp": TIMESTAMP, "decision_timestamp": TIMESTAMP, "bar_timestamp": TIMESTAMP, "decision_bar_timestamp": TIMESTAMP, "symbol": pl.String, "side": pl.String, "quantity": pl.Int64, "price": pl.Float64, "fees": pl.Float64, "cash": pl.Float64, "holdings": pl.Int64, "target_weight": pl.Float64, "price_exact": pl.String, "fees_exact": pl.String, "cash_exact": pl.String}
ORDER_SCHEMA = {**TRADE_SCHEMA, "requested_quantity": pl.Int64, "status": pl.String, "reason": pl.String}


class _PreflightFrames(dict):
    """Canonical slices of a verified Research snapshot, internal to the built-in engines."""


def _execution_frame(frames, symbol):
    # Low-level backtest calls can also supply arbitrary, unverified frames.
    # A verified slice still needs its strategy's calendar and coverage checks.
    frame = frames[symbol]
    return frame if isinstance(frames, _PreflightFrames) else validate_ohlcv(frame)


def result_schemas(settings: ExecutionSettings) -> tuple[dict, dict, dict]:
    """Use exact ledgers alongside fractional display columns."""
    if not settings.fractional_shares:
        return EQUITY_SCHEMA, TRADE_SCHEMA, ORDER_SCHEMA
    equity = {**EQUITY_SCHEMA, "holdings": pl.Float64, "holdings_exact": pl.String}
    trades = {**TRADE_SCHEMA, "quantity": pl.Float64, "holdings": pl.Float64,
              "quantity_exact": pl.String, "holdings_exact": pl.String}
    orders = {**trades, "requested_quantity": pl.Float64, "requested_quantity_exact": pl.String,
              "status": pl.String, "reason": pl.String}
    return equity, trades, orders


def quantity_fields(settings: ExecutionSettings, **quantities: int | Decimal) -> dict:
    """Create schema-compatible display quantities and lossless decimal text."""
    if not settings.fractional_shares:
        return quantities
    return {**{name: _display_number(value) for name, value in quantities.items()},
            **{f"{name}_exact": str(value) for name, value in quantities.items()}}


def _bound(value, name):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be a timezone-aware datetime.")
    return value.astimezone(UTC)


def _display_number(value: Decimal) -> float:
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("Simulation result exceeds the supported Float64 display range.")
    return result
