"""Immutable, serializable corporate-action evidence for US equity adjustments."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime
from functools import cached_property
import hashlib
from itertools import groupby
import json
import math
from zoneinfo import ZoneInfo
from collections.abc import Mapping

from ..security_master import HISTORY_METHOD, is_security_id

SPLIT_TYPES = frozenset({'forward_split', 'reverse_split', 'stock_dividend'})
CASH_DIVIDEND_TYPES = frozenset({'cash_dividend', 'special_cash_dividend'})
# An independently valued distribution of another security reduces the
# continuing security's price basis. It does not create more parent shares.
IN_KIND_DISTRIBUTION = 'priced_in_kind_distribution'
SUPPORTED_TYPES = SPLIT_TYPES | CASH_DIVIDEND_TYPES | {IN_KIND_DISTRIBUTION}


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} must be a nonempty string.')


def _aware(value, name):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f'{name} must be timezone aware.')


def _date(value, name):
    if type(value) is not date:
        raise ValueError(f'{name} must be a date.')


@dataclass(frozen=True)
class CorporateAction:
    """One resolved event/benefit, with a verified *per-event* price multiplier.

    ``share_ratio`` means new shares / old shares. ``reference_close`` must be
    the preceding regular-session close in the dividend's currency/share basis.
    ``effective_at`` is midnight of the exchange-local ex-date, including the
    premarket boundary. Event IDs must uniquely identify the selected benefit;
    alternative elections must be resolved before creating a snapshot.
    """
    event_id: str
    symbol: str
    event_type: str
    effective_at: datetime
    security_id: str = ''
    price_factor: float | None = None
    share_ratio: float | None = None
    cash_amount: float | None = None
    reference_close: float | None = None
    currency: str = 'USD'
    status: str = 'apply'
    details: str = ''
    source_ref: str = ''
    # Value of the surviving stake per pre-event share at the ex-session
    # close. Only used for a documented liquidation with continuing shares.
    residual_value: float | None = None

    def __post_init__(self):
        for name in ('event_id', 'symbol', 'event_type', 'currency'):
            _text(getattr(self, name), name)
        for name in ('security_id', 'details', 'source_ref'):
            if not isinstance(getattr(self, name), str):
                raise ValueError(f'{name} must be a string.')
        object.__setattr__(self, 'symbol', self.symbol.strip().upper())
        _aware(self.effective_at, 'effective_at')
        if self.event_type in SUPPORTED_TYPES:
            local = self.effective_at.astimezone(ZoneInfo('America/New_York'))
            if any((local.hour, local.minute, local.second, local.microsecond)):
                raise ValueError('Supported event effective_at must be midnight America/New_York on its ex-date.')
        if self.status not in {'apply', 'pending', 'cancelled'}:
            raise ValueError('Unknown event status.')
        for name in ('price_factor', 'share_ratio', 'cash_amount', 'reference_close', 'residual_value'):
            value = getattr(self, name)
            if value is not None:
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                    raise ValueError(f'{name} must be finite and positive.')
                object.__setattr__(self, name, float(value))
        if self.residual_value is not None:
            if (self.event_type != 'special_cash_dividend' or self.currency != 'USD'
                    or self.cash_amount is None or self.reference_close is None
                    or self.share_ratio is not None or not self.source_ref.strip() or not self.details.strip()
                    or self.price_factor is None or self.price_factor >= 1
                    or not math.isclose(self.price_factor, self.residual_value / (
                        self.residual_value + self.cash_amount), rel_tol=1e-13)):
                raise ValueError('A liquidation adjustment requires verified cash and residual value per old share.')
        if self.event_type == IN_KIND_DISTRIBUTION:
            if (self.currency != 'USD' or self.price_factor is None or self.price_factor >= 1
                    or self.reference_close is None or self.cash_amount is not None
                    or self.share_ratio is not None or not self.source_ref.strip() or not self.details.strip()):
                raise ValueError('A priced in-kind distribution needs a documented price-only factor '
                                 'between zero and one and a USD reference close.')


@dataclass(frozen=True)
class ActionCoverage:
    """Inclusive dates checked for supported adjustment events.

    ``other_events_status`` separately describes coverage of report-only events.
    ``None`` preserves legacy snapshots whose status covered all event types.
    Neither scope treats unknown coverage as evidence that no events occurred.
    """
    symbol: str
    start: date
    end: date
    status: str = 'complete'
    details: str = ''
    source_basis: str = 'unknown'
    security_id: str = ''
    other_events_status: str | None = None

    def __post_init__(self):
        _text(self.symbol, 'symbol')
        for name in ('security_id', 'details'):
            if not isinstance(getattr(self, name), str):
                raise ValueError(f'{name} must be a string.')
        object.__setattr__(self, 'symbol', self.symbol.strip().upper())
        _date(self.start, 'start')
        _date(self.end, 'end')
        if self.end < self.start:
            raise ValueError('Coverage end precedes start.')
        if self.status not in {'complete', 'partial', 'unknown', 'error'}:
            raise ValueError('Unknown coverage status.')
        if self.other_events_status is not None and self.other_events_status not in {'complete', 'partial', 'unknown', 'error'}:
            raise ValueError('Unknown other-events coverage status.')
        if self.source_basis not in {'unadjusted', 'split_adjusted', 'dividend_adjusted', 'vendor_adjusted', 'unknown'}:
            raise ValueError('Unknown source basis.')


@dataclass(frozen=True)
class ActionSnapshot:
    source: str
    reference_date: date
    fetched_at: datetime
    coverage: tuple[ActionCoverage, ...]
    events: tuple[CorporateAction, ...]
    methodology_version: str = '1'
    security_master: str | None = None

    def __post_init__(self):
        _text(self.source, 'source')
        _text(self.methodology_version, 'methodology_version')
        _date(self.reference_date, 'reference_date')
        _aware(self.fetched_at, 'fetched_at')
        if any(not isinstance(item, ActionCoverage) for item in self.coverage):
            raise ValueError('Invalid coverage record.')
        if any(not isinstance(item, CorporateAction) for item in self.events):
            raise ValueError('Invalid event record.')
        object.__setattr__(self, 'coverage', tuple(sorted(self.coverage, key=lambda c: c.symbol)))
        object.__setattr__(self, 'events', tuple(sorted(self.events, key=lambda e: (e.symbol, e.effective_at, e.event_id))))
        if len({c.symbol for c in self.coverage}) != len(self.coverage):
            raise ValueError('Duplicate coverage symbol.')
        if self.methodology_version == HISTORY_METHOD:
            if (self.source != 'massive' or not isinstance(self.security_master, str)
                    or len(self.security_master) != 64 or set(self.security_master) - set('0123456789abcdef')):
                raise ValueError('A security history snapshot requires a pinned Massive security master.')
            if not self.coverage or any(not is_security_id(c.symbol) or c.symbol != c.security_id
                                        for c in self.coverage):
                raise ValueError('Each history must use its permanent ID as the coverage key.')
            keys = {c.symbol for c in self.coverage}
            if any(e.symbol != e.security_id or e.symbol not in keys for e in self.events):
                raise ValueError('A security action refers to the wrong permanent ID.')
        elif self.security_master is not None:
            raise ValueError('A security master requires a security history methodology.')
        if self.methodology_version != HISTORY_METHOD and any(e.residual_value is not None for e in self.events):
            raise ValueError('Liquidation adjustments require a reviewed security history.')
        distributions = [(e.symbol, e.effective_at) for e in self.events
                         if e.event_type == IN_KIND_DISTRIBUTION and e.status != 'cancelled']
        if distributions and self.methodology_version != HISTORY_METHOD:
            raise ValueError('Priced in-kind distributions require a reviewed security history.')
        if len(set(distributions)) != len(distributions):
            raise ValueError('Combine same-day in-kind distributions into a single price-only factor.')
        identities = [(e.symbol, e.event_id) for e in self.events]
        if len(set(identities)) != len(identities):
            raise ValueError('Duplicate event identity; resolve revisions/options first.')

    def to_dict(self) -> dict:
        def encode(value):
            if isinstance(value, (date, datetime)):
                return value.isoformat()
            if isinstance(value, dict):
                return {key: encode(item) for key, item in value.items()}
            if isinstance(value, (tuple, list)):
                return [encode(item) for item in value]
            return value
        fields = asdict(self)
        if self.security_master is None:
            del fields['security_master']
        for event in fields['events']:
            if event['residual_value'] is None:
                del event['residual_value']
        # Persisted snapshots are content-addressed. Preserve their original
        # canonical representation when this optional scope was not supplied.
        for coverage in fields['coverage']:
            if coverage['other_events_status'] is None:
                del coverage['other_events_status']
        return encode(fields)

    @classmethod
    def from_dict(cls, value: Mapping) -> ActionSnapshot:
        if not isinstance(value, Mapping):
            raise ValueError('Snapshot must be an object.')
        try:
            fields = dict(value)
            fields['reference_date'] = date.fromisoformat(fields['reference_date'])
            fields['fetched_at'] = datetime.fromisoformat(fields['fetched_at'])
            fields['coverage'] = tuple(ActionCoverage(**{
                **c, 'start': date.fromisoformat(c['start']), 'end': date.fromisoformat(c['end']),
            }) for c in fields['coverage'])
            fields['events'] = tuple(CorporateAction(**{
                **e, 'effective_at': datetime.fromisoformat(e['effective_at']),
            }) for e in fields['events'])
            return cls(**fields)
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f'Invalid corporate-action snapshot: {exc}') from exc

    @cached_property
    def _events_by_symbol(self) -> dict[str, tuple[CorporateAction, ...]]:
        # The frozen records are already sorted by ticker and effective date.
        return {key: tuple(rows) for key, rows in groupby(self.events, key=lambda e: e.symbol)}

    def events_for(self, symbol: str) -> tuple[CorporateAction, ...]:
        return self._events_by_symbol.get(symbol, ())

    @cached_property
    def _coverage_by_symbol(self) -> dict[str, ActionCoverage]:
        return {record.symbol: record for record in self.coverage}

    def coverage_for(self, symbol: str) -> ActionCoverage | None:
        return self._coverage_by_symbol.get(symbol)

    @cached_property
    def checksum(self) -> str:
        # These derived values are not dataclass fields. Serialized snapshots
        # retain their original format, and dataclasses.replace starts fresh.
        return hashlib.sha256(json.dumps(self.to_dict(), sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
