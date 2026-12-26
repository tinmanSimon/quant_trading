"""Filter fully specified public suspension periods without modifying the source tape."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import re
from typing import ClassVar
import warnings

import polars as pl

from ...exceptions import ProcessingError
from ...security_master import adjustment_master_id, is_security_id
from .base import BaseProcessor


@dataclass(frozen=True, slots=True)
class TradingSuspension:
    """A public trading prohibition in [start, end), keyed by a permanent ID."""

    security_id: str
    start: datetime
    end: datetime
    source: str

    def __post_init__(self):
        if not is_security_id(self.security_id):
            raise ProcessingError("Trading suspensions require permanent security IDs.")
        for key in ("start", "end"):
            stamp = getattr(self, key)
            if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
                raise ProcessingError("Suspension timestamps require an explicit time zone.")
            utc = stamp.astimezone(UTC)
            if utc.minute % 15 or utc.second or utc.microsecond:
                raise ProcessingError("Suspension boundaries must align to the 15m grid.")
            object.__setattr__(self, key, utc)
        if self.end <= self.start:
            raise ProcessingError("A trading suspension must have positive duration.")
        if not isinstance(self.source, str) or not re.fullmatch(
            r"https://www\.sec\.gov/files/litigation/suspensions/[0-9]{4}/34-[0-9]+\.pdf", self.source
        ):
            raise ProcessingError("Include the source URL of the SEC trading suspension order.")


@dataclass(frozen=True, slots=True)
class ExcludeTradingSuspensions(BaseProcessor):
    """Exclude prints during known trading suspensions from a native 15-minute feed.

    Only the effective period of an order can affect an observation. Neither
    delisting announcements nor missing quotes are treated as suspensions.
    """

    security_master: str
    orders: tuple[TradingSuspension, ...]

    name: ClassVar[str] = "exclude_trading_suspensions"
    version: ClassVar[str] = "1"
    label: ClassVar[str] = "Exclude SEC trading suspensions"
    description: ClassVar[str] = (
        "Remove 15m bars during published SEC suspension orders for these permanent IDs. "
        "Use after corporate-action adjustment. The end of each suspension is exclusive."
    )
    causal: ClassVar[bool] = True
    config_schema: ClassVar[dict] = {"properties": {
        "security_master": {"title": "Security master checksum", "pattern": "^[0-9a-f]{64}$"},
        "orders": {"title": "SEC orders", "minItems": 1},
    }}

    def __post_init__(self):
        if not isinstance(self.security_master, str) or not re.fullmatch("[0-9a-f]{64}", self.security_master):
            raise ProcessingError("Specify the checksum of the security master used to review the orders.")
        orders = tuple(self.orders)
        if not orders or any(not isinstance(order, TradingSuspension) for order in orders):
            raise ProcessingError("A list of verified trading suspensions is required.")
        orders = tuple(sorted(orders, key=lambda o: (o.security_id, o.start)))
        for prev, current in zip(orders, orders[1:]):
            if prev.security_id == current.security_id and prev.end > current.start:
                raise ProcessingError("Overlapping suspension orders for a security.")
        object.__setattr__(self, "orders", orders)

    def output_contract(self, input_contract):
        if input_contract.timeframe != "15m" or adjustment_master_id(input_contract.adjustment_json) != self.security_master:
            raise ProcessingError("Use adjusted 15m data and the matching security master to filter suspensions.")
        return input_contract

    def _validate_input(self, frame, input_contract):
        if not all(is_security_id(s) for s in frame["symbol"].unique()):
            raise ProcessingError("Suspension filtering requires permanent security IDs.")
        if (frame["timestamp"].dt.epoch("ms") % 900_000 != 0).any():
            raise ProcessingError("Expected 15m bar opening times on the quarter hour.")

    def _applies(self, frame):
        names = set(frame["symbol"].unique())
        return [o for o in self.orders if o.security_id in names]

    def _transform(self, frame, input_contract, output_contract):
        for order in self._applies(frame):
            reject = ((pl.col("symbol") == order.security_id) &
                      pl.col("timestamp").is_between(order.start, order.end, closed="left"))
            after = frame.filter(~reject)
            if after.height < frame.height:
                warnings.warn(
                    f"Excluded {frame.height - after.height} 15m bar(s) during SEC trading suspension "
                    f"for {order.security_id}. {order.source}", UserWarning, stacklevel=2,
                )
            frame = after
        return frame

    def _validate_output(self, input_frame, output_frame, input_contract, output_contract):
        orders = self._applies(input_frame)
        if orders:
            keep = [
                not any(sid == o.security_id and o.start <= stamp < o.end for o in orders)
                for sid, stamp in input_frame.select("symbol", "timestamp").iter_rows()
            ]
            expected = input_frame.filter(keep)
        else:
            expected = input_frame
        if not output_frame.equals(expected):
            raise ProcessingError("Suspension filtering changed a price or a bar outside the order window.")
