"""Deterministic split-and-cash-dividend adjustment of intraday and daily bars."""

from dataclasses import dataclass, replace
from datetime import timedelta
from functools import cached_property
import json
from typing import ClassVar
import warnings

import polars as pl

from ....corporate_actions.models import ActionSnapshot, CorporateAction, SUPPORTED_TYPES
from ....exceptions import ProcessingError
from ....schemas import CANONICAL_OHLCV_COLUMNS
from ....security_master import HISTORY_METHOD
from ...contracts import DataContract
from ..base import BaseProcessor
from .continuity import split_continuity
from .factors import FactorSchedule, attach_factors, build_schedule
from .validation import relevant_events, validate_symbol


class PriceAdjustmentWarning(UserWarning):
    """A reported corporate action falls outside the supported scope or needs review."""


def _bar_duration(timeframe):
    if timeframe == "1d":
        return None  # Session-date labels have no fixed elapsed duration.
    if timeframe.endswith(("m", "h")):
        minutes = int(timeframe[:-1]) * (60 if timeframe.endswith("h") else 1)
        if minutes < 24 * 60:
            return timedelta(minutes=minutes)
    raise ProcessingError("Price adjustment requires intraday or 1d bars. Adjust before multi-day aggregation.")


@dataclass(frozen=True, slots=True)
class AdjustmentTiming:
    """Contract checks for an already validated adjustment. No event schedule is needed."""

    adjustment_json: str

    def output_contract(self, input_contract: DataContract) -> DataContract:
        _bar_duration(input_contract.timeframe)
        if input_contract.adjustment_json:
            raise ProcessingError("Input already has adjustment metadata; double adjustment is prohibited.")
        if input_contract.source_basis == "vendor_adjusted":
            raise ProcessingError("Vendor-adjusted source data cannot be adjusted again.")
        return replace(input_contract, adjustment_json=self.adjustment_json)

    def validate_backtest_calendar(self, bars, *, input_contract, output_contract):
        if self.output_contract(input_contract) != output_contract:
            raise ProcessingError("Price adjustment must preserve bar timing and its pinned adjustment metadata.")


@dataclass(frozen=True, slots=True)
class AdjustCorporateActions(BaseProcessor):
    """Backward-adjust US-equity intraday or daily OHLCV to one pinned reference date.

    Supported actions are splits and regular/special USD cash dividends. Other
    actions remain unadjusted and are reported. The result is retrospective
    analytical data, without a causal backtest eligibility guarantee.
    """

    snapshot: ActionSnapshot

    name: ClassVar[str] = "adjust_corporate_actions"
    version: ClassVar[str] = "1"
    label: ClassVar[str] = "Adjust prices: splits and cash dividends"
    description: ClassVar[str] = (
        "Backward-adjust raw US-equity intraday or daily prices and split share volumes using a saved "
        "corporate-action snapshot. Security histories may also include priced distributions and conversions."
    )
    causal: ClassVar[bool] = False
    price_basis: ClassVar[str] = "transformed"
    config_schema: ClassVar[dict] = {"properties": {"snapshot": {
        "title": "Corporate-action snapshot", "format": "corporate_action_snapshot",
        "description": "Verified event snapshot with complete coverage and source price/volume basis for every ticker.",
    }}}

    def __post_init__(self):
        if not isinstance(self.snapshot, ActionSnapshot):
            raise ProcessingError("AdjustCorporateActions requires a validated ActionSnapshot.")
        if self.snapshot.methodology_version not in ("1", HISTORY_METHOD):
            raise ProcessingError("Unsupported corporate-action methodology version.")

    @classmethod
    def from_config(cls, config):
        if cls is not AdjustCorporateActions:
            from ...configuration import construct_from_config
            return construct_from_config(cls, config)
        # The registry has already validated the schema. Decode the normalized
        # records directly, without reflecting on each of their constructors.
        return cls(ActionSnapshot.from_dict(config["snapshot"]))

    @property
    def config(self):
        # Snapshot serialization owns backwards-compatible omission of optional
        # evidence fields, preserving saved pipeline identities when reloaded.
        return {"snapshot": self.snapshot.to_dict()}

    @property
    def timing(self) -> AdjustmentTiming:
        metadata = {
            "basis": "split_and_cash_dividend_adjusted", "reference_date": self.snapshot.reference_date.isoformat(),
            "snapshot_checksum": self.snapshot.checksum, "source": self.snapshot.source,
            "methodology": self.snapshot.methodology_version,
            "unsupported_events": "reported_not_adjusted",
        }
        if self.snapshot.security_master:
            metadata["security_master"] = self.snapshot.security_master
        return AdjustmentTiming(json.dumps(metadata, sort_keys=True, separators=(",", ":")))

    def output_contract(self, input_contract: DataContract) -> DataContract:
        return self.timing.output_contract(input_contract)

    def validate_backtest_calendar(self, bars, *, input_contract, output_contract):
        """Adjustment changes units, preserving bar labels and session timing.

        This validates timing only. The processor remains retrospective and
        research must separately opt into its noncausal price adjustments.
        """
        if self.output_contract(input_contract) != output_contract:
            raise ProcessingError("Price adjustment must preserve bar timing and its pinned adjustment metadata.")

    @cached_property
    def _schedules(self) -> dict[tuple[str, str], tuple[tuple[CorporateAction, ...], FactorSchedule]]:
        return {}

    def _schedule(self, symbol, events, convention) -> FactorSchedule:
        # Validate terms lazily so an invalid ticker or a pending event before
        # the first bar cannot block another selection. Retain at most one
        # relevant event range per ticker and timestamp convention.
        key = symbol, convention
        cached = self._schedules.get(key)
        if cached is not None and cached[0] == events:
            return cached[1]
        schedule = build_schedule(events, convention, overnight=bool(self.snapshot.security_master))
        self._schedules[key] = (events, schedule)
        return schedule

    def _validate_input(self, frame, input_contract):
        if frame.select((pl.col("timestamp").dt.epoch("ms") % 60_000 != 0).any()).item():
            raise ProcessingError("Price adjustment requires bars on the whole-minute grid.")
        duration = _bar_duration(input_contract.timeframe)
        for (symbol,), group in frame.partition_by("symbol", as_dict=True).items():
            stamps = group["timestamp"]
            events = validate_symbol(self.snapshot, symbol, stamps[0], stamps[-1], input_contract)
            schedule = self._schedule(symbol, events, input_contract.timestamp_convention)
            if duration and duration > timedelta(minutes=1):
                # A mixed bar cannot be corrected by one multiplier.
                for stamp, _, _ in schedule.terms:
                    prior = stamps.search_sorted(stamp, side="left") - 1
                    if prior >= 0 and stamps[prior] + duration > stamp:
                        raise ProcessingError(f"{symbol}: bar at {stamps[prior]} crosses a corporate-action boundary.")

    def _transform(self, frame, input_contract, output_contract):
        outputs = []
        for (symbol,), group in frame.partition_by("symbol", as_dict=True).items():
            events = relevant_events(self.snapshot, symbol, group["timestamp"][0], input_contract.timestamp_convention)
            unsupported = [event for event in events if event.event_type not in SUPPORTED_TYPES]
            if unsupported:
                warnings.warn(
                    f"{symbol}: {len(unsupported)} other corporate actions reported but not adjusted: "
                    + ", ".join(f"{event.event_type} ({event.event_id})" for event in unsupported),
                    PriceAdjustmentWarning, stacklevel=2,
                )
            schedule = self._schedule(symbol, events, input_contract.timestamp_convention)
            for check in split_continuity(group, schedule, _bar_duration(input_contract.timeframe)):
                if check.suspicious:
                    warnings.warn(check.message(symbol, input_contract.timeframe), PriceAdjustmentWarning, stacklevel=2)
            factored = attach_factors(group, schedule)
            outputs.append(factored.with_columns(
                *[(pl.col(column) * pl.col("_price_factor")).alias(column)
                  for column in ("open", "high", "low", "close")],
                (pl.col("volume") * pl.col("_volume_factor")).alias("volume"),
            ).select(CANONICAL_OHLCV_COLUMNS))
        return pl.concat(outputs).sort("symbol", "timestamp")

    def _validate_output(self, input_frame, output_frame, input_contract, output_contract):
        if not input_frame.select("symbol", "timestamp").equals(output_frame.select("symbol", "timestamp")):
            raise ProcessingError("Price adjustment changed input bar keys.")
        # Independently form expected factors with timestamp predicates rather
        # than trusting the as-of schedule join used by the transformation.
        for (symbol,), group in input_frame.partition_by("symbol", as_dict=True).items():
            events = relevant_events(self.snapshot, symbol, group["timestamp"][0], input_contract.timestamp_convention)
            price, volume = pl.lit(1.), pl.lit(1.)
            schedule = self._schedule(symbol, events, input_contract.timestamp_convention)
            for stamp, price_factor, volume_factor in schedule.terms:
                price = price * pl.when(pl.col("timestamp") < stamp).then(price_factor).otherwise(1.)
                volume = volume * pl.when(pl.col("timestamp") < stamp).then(volume_factor).otherwise(1.)
            actual = output_frame.filter(pl.col("symbol") == symbol)
            expected_factors = group.select(price.alias("price"), volume.alias("volume"))
            for column in ("open", "high", "low", "close", "volume"):
                expected = group[column] * expected_factors["volume" if column == "volume" else "price"]
                if not ((actual[column] - expected).abs() <= expected.abs() * 1e-12 + 1e-12).all():
                    raise ProcessingError(f"Adjusted {column} does not match the expected event factors.")
