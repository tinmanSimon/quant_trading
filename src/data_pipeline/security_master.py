"""Immutable US security histories, versioned separately from vendor symbols.

A security is the unit of ownership in a research account. Its periods name
the ticker and venue where it traded. The published master is pinned by both
its unadjusted input revisions and its adjustment snapshot.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import date
from functools import cached_property, lru_cache
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from types import MappingProxyType
from uuid import uuid4

from .exceptions import DataIntegrityError, InvalidDataRequestError


HISTORY_PREFIX = "massive-security-v1:"
HISTORY_METHOD = "massive-security-v1"
_ID = re.compile(r"SID_[0-9A-F]{32}")
_DIGEST = re.compile(r"[0-9a-f]{64}")


def new_security_id() -> str:
    """Allocate once on admission. Keep this value through every later revision."""
    return "SID_" + uuid4().hex.upper()


def is_security_id(value) -> bool:
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def raw_master_id(item) -> str | None:
    version = getattr(getattr(item, "quality", None), "provider_version", None)
    if getattr(item.request, "provider", None) != "massive" or not version or not version.startswith(HISTORY_PREFIX):
        return None
    digest = version[len(HISTORY_PREFIX):]
    if not is_security_id(item.request.symbol) or not _DIGEST.fullmatch(digest):
        raise DataIntegrityError("Invalid security history provenance.")
    return digest


@lru_cache(maxsize=256)
def adjustment_master_id(adjustment: str | None) -> str | None:
    """Read the small output contract without expanding an action recipe."""
    if not adjustment:
        return None
    try:
        metadata = json.loads(adjustment)
    except (ValueError, TypeError):
        return None
    if not isinstance(metadata, dict) or metadata.get("methodology") != HISTORY_METHOD:
        return None
    key = metadata.get("security_master")
    if not isinstance(key, str) or not _DIGEST.fullmatch(key) or metadata.get("source") != "massive":
        raise DataIntegrityError("Missing or invalid security master in the adjustment record.")
    return key


@dataclass(frozen=True, slots=True)
class Listing:
    security_id: str
    ticker: str
    start: date
    end: date
    market: str
    local_alias: str = ""
    name: str = ""
    left_exchange: date | None = None
    reported: bool = False
    source: str = ""
    reported_end: date | None = None

    def __post_init__(self):
        if not is_security_id(self.security_id):
            raise ValueError("Invalid permanent security ID.")
        if not isinstance(self.ticker, str) or not self.ticker.strip() or self.ticker != self.ticker.strip():
            raise ValueError("A case-sensitive ticker is required.")
        if not all(isinstance(s, str) for s in (self.local_alias, self.name, self.source)):
            raise ValueError("Invalid listing text.")
        if any(is_security_id(s) for s in (self.ticker, self.local_alias)):
            raise ValueError("A ticker or alias cannot be a reserved security ID.")
        if type(self.start) is not date or type(self.end) is not date or self.start > self.end:
            raise ValueError("Listing periods must contain ordered session dates.")
        if self.market not in ("stocks", "otc"):
            raise ValueError("Unknown security market.")
        if type(self.reported) is not bool or self.reported and self.left_exchange is None:
            raise ValueError("Invalid listing status.")
        if self.left_exchange is not None and (type(self.left_exchange) is not date or
                                               self.market != "otc" or self.left_exchange > self.start):
            raise ValueError("Invalid transition to OTC.")
        if self.reported_end is not None and (type(self.reported_end) is not date or self.reported_end <= self.end):
            raise ValueError("A reported terminal date must follow the last included trading day.")

    def contains(self, day: date) -> bool:
        return self.start <= day <= self.end


@dataclass(frozen=True)
class SecurityMaster:
    listings: tuple[Listing, ...]
    evidence_hash: str

    def __post_init__(self):
        if not isinstance(self.evidence_hash, str) or not _DIGEST.fullmatch(self.evidence_hash):
            raise ValueError("A security master requires a SHA-256 evidence fingerprint.")
        rows = tuple(self.listings)
        if not rows or any(not isinstance(p, Listing) for p in rows):
            raise ValueError("At least one validated listing is required.")
        object.__setattr__(self, "listings", tuple(sorted(rows, key=lambda p: (p.security_id, p.start))))
        # Distinct spellings may refer to a single holding, never two holdings
        # on one date. Historical local aliases are selectors, not listings.
        last = {}
        for row in sorted(rows, key=lambda p: p.start):
            for key in (row.security_id, row.ticker):
                if key in last and last[key] >= row.start:
                    raise ValueError(f"Overlapping security or ticker periods for {key} on {row.start}.")
                last[key] = row.end

    @cached_property
    def by_id(self):
        result = defaultdict(list)
        for p in self.listings:
            result[p.security_id].append(p)
        return MappingProxyType({key: tuple(value) for key, value in result.items()})

    @cached_property
    def by_alias(self):
        result = defaultdict(list)
        for p in sorted(self.listings, key=lambda p: p.start):
            result[p.ticker].append(p)
            if p.local_alias and p.local_alias != p.ticker:
                result[p.local_alias].append(p)
        return MappingProxyType({key: tuple(value) for key, value in result.items()})

    def listing_on(self, security_id: str, day: date) -> Listing | None:
        """A missing period is a gap. Never borrow the next ticker or a different issue."""
        return next((p for p in self.by_id.get(security_id, ()) if p.contains(day)), None)

    def security_on(self, ticker: str, day: date) -> str | None:
        """Strict point-in-time mapping for a vendor symbol, excluding local aliases."""
        return next((p.security_id for p in self.by_alias.get(ticker, ())
                     if p.ticker == ticker and p.contains(day)), None)

    def matching(self, value: str, *, start: date | None = None, end: date | None = None) -> tuple[str, ...]:
        """Resolve a research selector over inclusive dates.

        A unique alias selects its full history, including indicator warm-up
        under other tickers. Only a reused name needs date disambiguation.
        """
        if value in self.by_id:
            return (value,)
        possible = self.by_alias.get(value, ())
        ids = tuple(dict.fromkeys(p.security_id for p in possible))
        if len(ids) <= 1 or (start is None and end is None):
            return ids
        return tuple(dict.fromkeys(p.security_id for p in possible
                                   if (start is None or start <= p.end) and (end is None or p.start <= end)))

    def resolve(self, values, *, start: date | None = None, end: date | None = None,
                expand_reused: bool = False) -> tuple[str, ...]:
        if isinstance(values, str):
            values = [values]
        if start is not None and end is not None and start > end:
            raise InvalidDataRequestError("The selection starts after its last session.")
        resolved = {}
        for name in values:
            if not isinstance(name, str) or not name.strip():
                raise InvalidDataRequestError("A nonempty ticker or security ID is required.")
            name = name.strip()
            keys = self.matching(name, start=start, end=end)
            if not keys:
                raise InvalidDataRequestError(f"No matching security history for {name} in the selection.")
            if len(keys) > 1 and not expand_reused:
                choices = ", ".join(self.describe(key) for key in keys)
                raise InvalidDataRequestError(f"{name} refers to multiple securities. Select a dated alias or ID. {choices}")
            resolved.update(dict.fromkeys(keys))
        return tuple(resolved)

    def describe(self, security_id: str, *, as_of: date | None = None) -> str:
        """Retrospective picker label. Simulation views must supply their cutoff."""
        periods = [p for p in self.by_id[security_id] if as_of is None or p.start <= as_of]
        if not periods:
            return security_id
        labels = []
        for p in periods:
            token = p.local_alias if as_of is None and p.local_alias else p.ticker
            if token != p.ticker and not token.startswith(p.ticker + "_"):
                token = f"{p.ticker} ({token})"
            if not labels or labels[-1] != token:
                labels.append(token)
        first = periods[0].start
        last = periods[-1].end if as_of is None else min(as_of, periods[-1].end)
        return f"{' → '.join(labels)} · {first} – {last} · {security_id}"

    def _bytes(self) -> bytes:
        return json.dumps(dict(version=1, evidence_hash=self.evidence_hash,
                               listings=[asdict(p) for p in self.listings]),
                          sort_keys=True, separators=(",", ":"), default=date.isoformat).encode()

    @cached_property
    def checksum(self) -> str:
        return sha256(self._bytes()).hexdigest()

    def save(self, data_dir: str | Path) -> Path:
        payload = self._bytes()
        target = _master_path(data_dir, self.checksum)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".security-")
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(tmp, target)
            except FileExistsError:
                if target.read_bytes() != payload:
                    raise DataIntegrityError("Security master differs from its content address.")
        finally:
            os.unlink(tmp)
        return target


def _master_path(data_dir, checksum):
    from .storage.layout import contained_path

    if not isinstance(checksum, str) or not _DIGEST.fullmatch(checksum):
        raise DataIntegrityError("Invalid security master checksum.")
    root = Path(data_dir).resolve()
    return contained_path(root, Path("metadata/security_masters") / f"{checksum}.json")


@lru_cache(maxsize=3)
def _decode_master(payload: bytes) -> SecurityMaster:
    try:
        data = json.loads(payload)
        if data.pop("version") != 1:
            raise ValueError("Unknown security master version.")
        records = []
        for row in data.pop("listings"):
            for key in ("start", "end", "left_exchange", "reported_end"):
                if row.get(key) is not None:
                    row[key] = date.fromisoformat(row[key])
            records.append(Listing(**row))
        return SecurityMaster(tuple(records), **data)
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise DataIntegrityError(f"Invalid security master. {exc}") from exc


def load_master(data_dir: str | Path, checksum: str) -> SecurityMaster:
    path = _master_path(data_dir, checksum)
    try:
        payload = path.read_bytes()
    except OSError as exc:
        raise DataIntegrityError(f"Cannot read security master {checksum} at {path}.") from exc
    if sha256(payload).hexdigest() != checksum:
        raise DataIntegrityError(f"Security master checksum mismatch for {checksum}.")
    return _decode_master(payload)


def allocate_ids(histories, *, previous: SecurityMaster | None = None, assignments=None,
                 reviewed_successions=None):
    """Keep prior IDs on date overlap, and reject silent merges or rewrites.

    Histories map audit keys to reviewed (ticker, first date, last date)
    sequences. A new extract with no overlap must carry its assigned IDs
    explicitly. Ticker spelling alone cannot establish continuity. An audited
    correction may join exactly two previously disjoint paths. The caller must
    identify both IDs in chronological order and retain all previously mapped
    periods. The earlier ID survives. Ordinary runs reject merges by default.
    """
    fixed = dict(assignments or {})
    if fixed.keys() - histories.keys():
        raise ValueError("An ID assignment refers to an unknown history.")
    successions = dict(reviewed_successions or {})
    if successions.keys() - histories.keys() or (successions and previous is None):
        raise ValueError("A reviewed succession needs a known history and a preceding master.")
    ids = {}
    used = set()
    for key, spans in histories.items():
        spans = tuple(spans)
        candidates = set()
        if previous is not None:
            for ticker, first, last in spans:
                candidates.update(p.security_id for p in previous.by_alias.get(ticker, ())
                                  if p.ticker == ticker and p.start <= last and first <= p.end)
        if key in successions:
            keep, retire = successions[key]
            if keep == retire or candidates != {keep, retire} or retire in used:
                raise ValueError(f"{key} does not match the two reviewed permanent IDs.")
            earlier, later = previous.by_id[keep], previous.by_id[retire]
            if earlier[-1].end >= later[0].start:
                raise ValueError("Cannot join simultaneous or reversed security histories.")
            for listing in (*earlier, *later):
                if not any(ticker == listing.ticker and first <= listing.start and listing.end <= last
                           for ticker, first, last in spans):
                    raise ValueError(f"{key} would discard part of a reviewed history.")
            used.add(retire)
            candidates.remove(retire)
        if key in fixed:
            candidates.add(fixed[key])
        if len(candidates) > 1:
            raise ValueError(f"{key} would combine multiple permanent IDs. Review the proposed history.")
        sid = candidates.pop() if candidates else new_security_id()
        if not is_security_id(sid) or sid in used:
            raise ValueError(f"Invalid or repeated permanent ID for {key}.")
        used.add(sid)
        ids[key] = sid
    return ids

