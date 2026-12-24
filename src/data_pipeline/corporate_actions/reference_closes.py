"""Look up unadjusted daily close evidence without substituting intraday prices."""

from collections.abc import Callable, Iterable
from datetime import date, timedelta
from functools import lru_cache
from threading import Lock

from ..exceptions import DataPipelineError, ProviderError
from ..models import DataQuery


@lru_cache(maxsize=32)
def _preceding_sessions(year: int) -> dict[date, date]:
    import exchange_calendars as xcals

    # Include the preceding December for the year's first trading day.
    start = date(year, 1, 1) - timedelta(days=21)
    calendar = xcals.get_calendar("XNYS", start=str(start), end=f"{year}-12-31")
    sessions = calendar.sessions.date
    return dict(zip(sessions[1:], sessions[:-1]))


def massive_reference_closes(store, symbols: Iterable[str]) -> Callable[[str, date], float | None]:
    """Resolve an ex-date to the exact preceding XNYS session's raw Massive close.

    Each fetch owns a bounded cache. Only symbols needing verification open the
    catalog, and the worker releases its read session before returning a price.
    """
    selected = frozenset(symbols)
    lock = Lock()

    @lru_cache(maxsize=32)
    def daily_closes(symbol):
        with store.read_session():
            batches = store.list_datasets(DataQuery(
                layer="raw", provider="massive", symbol=symbol, timeframe="1d"))
            # Raw contracts can have unknown source_basis. The Massive request
            # itself requires unadjusted bars, which its provider verifies.
            if not batches or any(
                item.request.price_adjustment != "unadjusted" or item.adjustment_json
                or item.source_basis not in ("unknown", "unadjusted") for item in batches
            ):
                return {}
            _, frame = store.read_raw_inputs([item.dataset_id for item in batches])
        # Stored daily labels name their session at midnight UTC.
        return dict(zip(frame["timestamp"].dt.date().to_list(), frame["close"].to_list()))

    def lookup(symbol, day):
        if symbol not in selected:
            return None
        try:
            # Serialize local reads, including first use of the calendar, so
            # parallel network workers needn't contend for the catalog lock.
            with lock:
                previous = _preceding_sessions(day.year).get(day)
                return daily_closes(symbol).get(previous) if previous else None
        except (DataPipelineError, OSError, ValueError) as error:
            raise ProviderError(
                f"Cannot verify the previous Massive daily close for {symbol} on {day} "
                f"({type(error).__name__})."
            ) from error

    return lookup
