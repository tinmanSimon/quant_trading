"""Massive Stocks v1 split and cash-distribution snapshots for US equities.

https://massive.com/docs/rest/stocks/corporate-actions/splits
https://massive.com/docs/rest/stocks/corporate-actions/dividends
"""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack
from copy import copy
from datetime import UTC, date, datetime, time
from decimal import Decimal
from itertools import groupby
import json
import math
from threading import Event, Lock, local
from time import monotonic
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import requests

from ...exceptions import ProviderError
from ...providers.massive import MassiveREST, _ORIGIN
from ..models import ActionCoverage, ActionSnapshot, CorporateAction, SPLIT_TYPES
from .massive_dividends import check_issuer_total, verified_distribution

NY = ZoneInfo("America/New_York")
# The later of the two published start dates is the dividend history boundary.
HISTORY_START = date(2000, 1, 15)
DEFAULT_ACTION_WORKERS = 8
MAX_ACTION_WORKERS = 32
_DOCS = "https://massive.com/docs/rest/stocks/corporate-actions/"


class _ActionProgress:
    """Only transport counters are shared. The calling thread owns all ticker state."""

    def __init__(self, callback, total, cached, workers):
        self.callback = callback
        self.total = total
        self.cached = self.completed = cached
        self.workers = workers
        self.failed = self.responses = self.downloaded = 0
        self.lock = Lock()
        self.started = monotonic()

    def record_response(self, byte_count):
        with self.lock:
            self.responses += 1
            self.downloaded += byte_count

    def notify(self, ticker=None):
        if self.callback is None:
            return
        elapsed = max(0., monotonic() - self.started)
        fetched = self.completed - self.cached
        remaining = self.total - self.completed
        with self.lock:
            responses, downloaded = self.responses, self.downloaded
        self.callback(dict(
            total=self.total, completed=self.completed, cached=self.cached, failed=self.failed,
            workers=self.workers, ticker=ticker, elapsed_seconds=elapsed,
            tickers_per_minute=fetched * 60 / elapsed if elapsed else 0.,
            eta_seconds=(elapsed * remaining / fetched if fetched else None) if remaining else 0.,
            requests_completed=responses, downloaded_bytes=downloaded,
            bytes_per_second=downloaded / elapsed if elapsed else 0.,
        ))


class MassiveActionProvider:
    """Retrieve both action types before processing, sharing the bar client's retry policy."""

    def __init__(self, *, client: MassiveREST | None = None, **options):
        if client is not None and options:
            raise ValueError("Supply either a configured Massive client or connection options.")
        self._client = client if client is not None else MassiveREST(**options)

    def fetch(self, tickers: Iterable[str], start: date, reference_date: date,
              source_basis: str = "unadjusted",
              coverage_starts: Mapping[str, date] | None = None, *,
              workers: int = DEFAULT_ACTION_WORKERS, progress: Callable[[dict], None] | None = None,
              cache=None, refresh: bool = False,
              reference_closes: Callable[[str, date], float | None] | None = None) -> ActionSnapshot:
        """Freeze reported events over inclusive New York dates, isolating failed symbols.

        Each worker fetches both action types in order. Only the calling thread writes
        completed ticker checkpoints or reports progress. A refresh ignores prior hits.
        For multiple cash payments, reference_closes(symbol, ex_date) must return the
        preceding regular session's unadjusted USD close. Workers call it on demand.
        """
        if type(workers) is not int or not 1 <= workers <= MAX_ACTION_WORKERS:
            raise ValueError(f"Corporate-action workers must be an integer from 1 to {MAX_ACTION_WORKERS}.")
        if progress is not None and not callable(progress):
            raise ValueError("Corporate-action progress must be callable.")
        if reference_closes is not None and not callable(reference_closes):
            raise ValueError("Massive reference_closes must be callable.")
        if type(refresh) is not bool:
            raise ValueError("Corporate-action refresh must be a boolean.")
        if type(start) is not date or type(reference_date) is not date or start > reference_date:
            raise ValueError("Choose a valid inclusive date range.")
        symbols = tuple(dict.fromkeys(s.strip() for s in tickers if s.strip()))
        if not symbols or any(s == "ALL_SYMBOLS" or "," in s or any(c.isspace() for c in s) for s in symbols):
            raise ValueError("Choose explicit ticker symbols.")
        # Snapshot identities are uppercase, whereas Massive symbols are case-sensitive.
        if any(s != s.upper() for s in symbols):
            raise ValueError("Massive corporate-action snapshots require uppercase ticker symbols.")
        ActionCoverage(symbols[0], start, reference_date, source_basis=source_basis)
        fetched_at = datetime.now(UTC)
        today = fetched_at.astimezone(NY).date()
        if reference_date > today:
            raise ValueError("Massive cannot verify future corporate-action coverage.")

        starts = {}
        for symbol in symbols:
            first = (coverage_starts or {}).get(symbol, start)
            if type(first) is not date or first > reference_date:
                raise ValueError(f"Invalid coverage start for {symbol}.")
            starts[symbol] = max(first, start)

        hits = cache.lookup(starts, reference_date, source_basis) if cache is not None and not refresh else {}
        pieces = {symbol: hits[symbol] for symbol in symbols if symbol in hits}
        missing = [symbol for symbol in symbols if symbol not in pieces]
        stats = _ActionProgress(progress, len(symbols), len(pieces), min(workers, len(missing)))
        if missing:
            headers = self._client._auth_headers()
            if refresh and cache is not None:
                cache.invalidate(starts, reference_date, source_basis)
        stats.notify()
        if missing:
            self._download(missing, starts, reference_date, source_basis, fetched_at, headers,
                           cache, pieces, stats, reference_closes)

        # A completely reused snapshot retains the same timestamp and recipe fingerprint.
        return ActionSnapshot("massive", reference_date, max(p.fetched_at for p in pieces.values()),
                              tuple(c for p in pieces.values() for c in p.coverage),
                              tuple(e for p in pieces.values() for e in p.events))

    def _download(self, missing, starts, reference_date, source_basis, fetched_at, headers,
                  cache, pieces, stats, reference_closes):
        # A batch-local client keeps one throttle and Retry-After deadline across
        # all workers without replacing observers on the application's client.
        worker = copy(self)
        worker._client = copy(self._client)
        worker._client.cancel_event = cancel = Event()
        worker._client.on_response = stats.record_response
        sessions = local()
        waiting = iter(missing)
        pending = {}

        def fetch_one(symbol):
            if not hasattr(sessions, "http"):
                with stats.lock:
                    sessions.http = stack.enter_context(requests.Session())
            return worker._fetch_one(sessions.http, headers, symbol, starts[symbol],
                                     reference_date, source_basis, fetched_at, reference_closes)

        with ExitStack() as stack:
            pool = ThreadPoolExecutor(max_workers=stats.workers, thread_name_prefix="massive-actions")
            try:
                while True:
                    while len(pending) < stats.workers:
                        symbol = next(waiting, None)
                        if symbol is None:
                            break
                        pending[pool.submit(fetch_one, symbol)] = symbol
                    if not pending:
                        break
                    done, _ = wait(pending, timeout=0.5 if stats.callback else None,
                                   return_when=FIRST_COMPLETED)
                    if not done:
                        stats.notify(next(iter(pending.values())))
                    for future in done:
                        symbol = pending.pop(future)
                        piece = future.result()
                        if piece.coverage[0].status != "complete":
                            stats.failed += 1
                        elif cache is not None:
                            cache.save(piece)
                        pieces[symbol] = piece
                        stats.completed += 1
                        stats.notify(symbol)
            finally:
                cancel.set()
                pool.shutdown(wait=True, cancel_futures=True)

    def _fetch_one(self, session, headers, symbol, first, reference_date, source_basis, fetched_at, reference_closes):
        identity = f"massive:{symbol}"
        events = ()
        if first < HISTORY_START:
            coverage = ActionCoverage(
                symbol, first, reference_date, "partial",
                "Massive dividend history begins 2000-01-15. Import verified older coverage.",
                source_basis, other_events_status="unknown")
        else:
            try:
                splits = self._records(session, headers, "splits", "execution_date",
                                       symbol, first, reference_date)
                normalized = [_split(symbol, identity, day, row) for day, row in splits]
                # Include later dividends only to remove their cumulative effect.
                dividends = self._records(session, headers, "dividends", "ex_dividend_date",
                                          symbol, first, reference_date, through=fetched_at.astimezone(NY).date())
                split_days = {event.effective_at.date() for event in normalized}
                normalized.extend(_dividends(symbol, identity, dividends, reference_date,
                                             split_days, reference_closes))
            except ProviderError as exc:
                # A failed second lookup must also discard the first action type.
                coverage = ActionCoverage(symbol, first, reference_date, "error", str(exc),
                                          source_basis, other_events_status="unknown")
            else:
                events = tuple(normalized)
                coverage = ActionCoverage(
                    symbol, first, reference_date, "complete",
                    "Checked Massive's reported splits and cash dividends. Identity is ticker-based. "
                    "Historical ticker reuse and other corporate actions are unverified.",
                    source_basis, identity, other_events_status="unknown")
        return ActionSnapshot("massive", reference_date, fetched_at, (coverage,), events)

    def _records(self, session, headers, endpoint, field, symbol, first, reference_date, *, through=None):
        path = f"/stocks/v1/{endpoint}"
        last = through or reference_date
        params = {"ticker": symbol, f"{field}.gte": first.isoformat(), f"{field}.lte": last.isoformat(),
                  "limit": 5000, "sort": f"{field}.asc"}
        cursors, ids, days = set(), set(), set()
        while True:
            payload = self._client._get_page(session, _ORIGIN + path, params, headers)
            if (not isinstance(payload, dict) or payload.get("status") != "OK"
                    or not isinstance(payload.get("results"), list)):
                raise ProviderError(f"Massive returned incomplete or unsuccessful {endpoint} data.")
            for row in payload["results"]:
                if not isinstance(row, dict) or row.get("ticker") != symbol:
                    raise ProviderError(f"Massive {endpoint} ticker does not match the requested symbol.")
                try:
                    day = date.fromisoformat(row.get(field))
                except (TypeError, ValueError):
                    raise ProviderError(f"Missing or invalid Massive {field}.") from None
                if not first <= day <= last:
                    raise ProviderError(f"Massive {field} outside the requested range.")
                if day <= reference_date:
                    uid = row.get("id")
                    if not isinstance(uid, str) or not uid.strip() or uid in ids:
                        raise ProviderError(f"Missing or duplicate Massive {endpoint} event identity.")
                    ids.add(uid)
                    if endpoint == "splits" and day in days:
                        raise ProviderError(f"Multiple {endpoint} on {day} require verified per-event terms.")
                    days.add(day)
                yield day, row
            if "next_url" not in payload:
                break
            cursor = _cursor(payload["next_url"], path)
            if cursor in cursors:
                raise ProviderError("Massive returned a repeated pagination cursor.")
            cursors.add(cursor)
            params = {"cursor": cursor}


def _cursor(url, path):
    # Rebuild the next request against the original endpoint. Never forward a
    # vendor-supplied key, host or alternate path alongside our bearer token.
    if isinstance(url, str):
        try:
            parsed = urlsplit(url)
            values = parse_qs(parsed.query).get("cursor", [])
            if (parsed.scheme == "https" and parsed.netloc == "api.massive.com"
                    and parsed.path == path and not parsed.fragment and len(values) == 1):
                return values[0]
        except ValueError:
            pass
    raise ProviderError("Invalid Massive corporate-action pagination URL.")


def _positive(row, key):
    value = row.get(key)
    if type(value) in (int, float, Decimal):
        try:
            number = float(value)
            if math.isfinite(number) and number > 0:
                return number
        except (OverflowError, ValueError):
            pass
    raise ProviderError(f"Missing or invalid Massive {key}.")


def _split(symbol, identity, day, row):
    # Split factors are cumulative too. Use the individual share terms directly.
    kind = row.get("adjustment_type")
    old, new = _positive(row, "split_from"), _positive(row, "split_to")
    ratio = new / old
    if (not isinstance(kind, str) or kind not in SPLIT_TYPES or not math.isfinite(ratio)
            or not math.isfinite(old / new) or ratio == 1 or (kind == "reverse_split") != (ratio < 1)):
        raise ProviderError(f"Unverified Massive split type or ratio on {day}.")
    return CorporateAction(
        f"splits:{row['id']}", symbol, kind, datetime.combine(day, time.min, NY), identity,
        price_factor=1 / ratio, share_ratio=ratio, source_ref=_DOCS + "splits",
        details=json.dumps({"split_from": old, "split_to": new}, sort_keys=True))


def _dividends(symbol, identity, records, reference_date, split_days, reference_closes):
    # The first cumulative factor on the next distinct date removes later
    # dividends, including the first one beyond the reference date. Iterate
    # backward so an event can never consume its own day's factor twice.
    ordered = sorted(records, key=lambda pair: pair[0])
    groups = [(day, [row for _, row in rows]) for day, rows in groupby(ordered, key=lambda pair: pair[0])]
    if not groups or groups[0][0] > reference_date:
        return
    following = 1.0
    for i, (day, rows) in enumerate(groups):
        if day > reference_date:
            factors = {_positive(row, "historical_adjustment_factor") for row in rows}
            if len(factors) != 1:
                raise ProviderError(f"Conflicting Massive dividend factors on {day}.")
            following, = factors
            groups = groups[:i]
            break

    for day, rows in reversed(groups):
        parts = []
        for row in rows:
            if row.get("currency") != "USD":
                raise ProviderError(f"Massive dividend currency on {day} is not verified as USD.")
            distribution = row.get("distribution_type")
            if distribution not in ("recurring", "special", "supplemental", "irregular", "unknown"):
                raise ProviderError(f"Unrecognized Massive dividend type on {day}.")
            parts.append(dict(id=row["id"], distribution_type=distribution,
                              cash_amount=_positive(row, "cash_amount"),
                              cumulative=_positive(row, "historical_adjustment_factor"),
                              pay_date=row.get("pay_date"), record_date=row.get("record_date")))
        parts.sort(key=lambda part: (part["cumulative"], part["id"]))
        first = parts[0]
        cumulative = first["cumulative"]
        if not parts[-1]["cumulative"] < following <= 1:
            raise ProviderError(f"Ambiguous Massive dividend factors on {day}.")
        try:
            amount = math.fsum(part["cash_amount"] for part in parts)
        except OverflowError:
            raise ProviderError(f"Invalid total cash dividend on {day}.") from None
        issuer = check_issuer_total(symbol, day, amount)
        reference_close = None
        if len(parts) == 1:
            uid = "dividends:" + first["id"]
            special = first["distribution_type"] in ("special", "supplemental")
            factor = cumulative / following
            details = dict(distribution_type=first["distribution_type"],
                           cumulative=cumulative, following=following)
        else:
            reference_close, details = verified_distribution(
                symbol, day, parts, amount, following, day in split_days, reference_closes, issuer)
            # One ex-date, one cash deduction. Independent per-leg discounts
            # would introduce cross terms even if each leg is verified.
            factor = (reference_close - amount) / reference_close
            uid = f"dividend_group:{day}"
            special = all(p["distribution_type"] in ("special", "supplemental") for p in parts)
        yield CorporateAction(
            uid, symbol, "special_cash_dividend" if special else "cash_dividend",
            datetime.combine(day, time.min, NY), identity, price_factor=factor,
            cash_amount=amount, reference_close=reference_close,
            source_ref=_DOCS + "dividends", details=json.dumps(details, sort_keys=True))
        following = cumulative
