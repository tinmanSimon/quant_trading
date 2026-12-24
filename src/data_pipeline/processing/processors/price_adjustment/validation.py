"""Invocation-local coverage and source-basis checks."""

from datetime import UTC, date, datetime, time
from zoneinfo import ZoneInfo

from ....corporate_actions.models import SUPPORTED_TYPES
from ....exceptions import ProcessingError


EXCHANGE_ZONE = ZoneInfo("America/New_York")


def action_date(timestamp: datetime, timestamp_convention: str) -> date:
    """A daily UTC label already names its session, unlike an intraday bar start."""
    zone = UTC if timestamp_convention == "session_date" else EXCHANGE_ZONE
    return timestamp.astimezone(zone).date()


def event_boundary(event, timestamp_convention):
    """Express an ex-date boundary in the same coordinates as the bar keys."""
    if timestamp_convention == "session_date":
        return datetime.combine(event.effective_at.astimezone(EXCHANGE_ZONE).date(), time.min, UTC)
    return event.effective_at.astimezone(UTC)


def relevant_events(snapshot, symbol, earliest, timestamp_convention):
    return tuple(event for event in snapshot.events_for(symbol)
                 if event.status != "cancelled"
                 and earliest < event_boundary(event, timestamp_convention)
                 and event.effective_at.astimezone(EXCHANGE_ZONE).date() <= snapshot.reference_date)


def validate_symbol(snapshot, symbol, earliest, latest, contract):
    first_date = action_date(earliest, contract.timestamp_convention)
    last_date = action_date(latest, contract.timestamp_convention)
    if last_date > snapshot.reference_date:
        raise ProcessingError(f"{symbol}: input contains bars after the adjustment reference date.")
    coverage = snapshot.coverage_for(symbol)
    if coverage is None:
        raise ProcessingError(f"{symbol}: exactly one corporate-action coverage record is required.")
    if coverage.status != "complete" or coverage.start > first_date or coverage.end < snapshot.reference_date:
        detail = f" {coverage.details}" if coverage.status != "complete" and coverage.details else ""
        raise ProcessingError(
            f"{symbol}: complete event coverage is required from {first_date} through {snapshot.reference_date}.{detail}"
        )
    if (coverage.source_basis not in ("unknown", "unadjusted")
            or contract.source_basis == "unknown" and coverage.source_basis != "unadjusted"):
        raise ProcessingError(f"{symbol}: verify the source price and volume basis as unadjusted before adjusting.")
    if not coverage.security_id:
        raise ProcessingError(f"{symbol}: verified security_id mapping is required in event coverage.")
    events = relevant_events(snapshot, symbol, earliest, contract.timestamp_convention)
    seen = set()
    for event in events:
        if event.security_id != coverage.security_id:
            raise ProcessingError(f"{symbol}: event {event.event_id!r} security_id does not match coverage.")
        if event.event_type in SUPPORTED_TYPES and event.status != "apply":
            raise ProcessingError(f"{symbol}: supported event {event.event_id!r} is unresolved ({event.status}).")
        if event.event_type in SUPPORTED_TYPES:
            signature = (event.event_type, event.effective_at, event.share_ratio,
                         event.cash_amount, event.price_factor, event.reference_close)
            if signature in seen:
                raise ProcessingError(f"{symbol}: duplicate supported event terms; resolve duplicate source records first.")
            seen.add(signature)
    return events
