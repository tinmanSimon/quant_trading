"""Optional retrospective listing evidence for a specific immutable security master.

Keep quote dates, reported delistings, suspensions and filing dates distinct.
This ledger is for inspection only. No engine, indicator or simulation reads it.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime
from functools import lru_cache
from hashlib import sha256
import json
import os
import re
from pathlib import Path
import tempfile
from types import MappingProxyType

from .exceptions import DataIntegrityError
from .security_master import SecurityMaster
from .storage.layout import contained_path


@dataclass(frozen=True, slots=True)
class ListingEvidence:
    security_id: str
    start: date
    first_trade: date
    last_trade: date
    vendor_delisted: date | None = None
    suspended: date | None = None
    suspension_timing: str = ""
    form_25: date | None = None
    source: str = ""
    suspension_source: str = ""
    scheduled_removal: date | None = None
    sec_start: datetime | None = None
    sec_end_exclusive: datetime | None = None
    sec_order: str = ""
    finra_otc: date | None = None
    finra_notice: str = ""


def _index(master, rows):
    result = {}
    for row in rows:
        key = row.security_id, row.start
        if key in result:
            raise ValueError("Duplicate listing evidence.")
        result[key] = row
    if len(result) != len(master.listings):
        raise ValueError("Incomplete listing evidence.")
    for sid, periods in master.by_id.items():
        for i, p in enumerate(periods):
            r = result[sid, p.start]
            if not p.start <= r.first_trade <= r.last_trade <= p.end:
                raise ValueError("Trades must be inside the listing period.")
            if r.finra_otc is not None or r.finra_notice:
                if (p.market != "otc" or not i or periods[i-1].market != "stocks"
                        or type(r.finra_otc) is not date or not isinstance(r.finra_notice, str)
                        or not re.fullmatch(r"[1-9][0-9]*", r.finra_notice)
                        or not result[sid, periods[i-1].start].last_trade < r.finra_otc <= r.first_trade):
                    raise ValueError("A FINRA OTC addition must match the move from exchange trading.")
            nxt = periods[i + 1] if i + 1 < len(periods) else None
            # A legal predecessor can withdraw its shares at the close and
            # be replaced by successor shares under the same ticker. A filing
            # for that last day does not suspend or delist the continuing ID.
            predecessor_filing = (
                nxt is not None and p.market == nxt.market == "stocks" and p.ticker == nxt.ticker
                and r.form_25 == r.last_trade == p.end and not r.suspended and not r.vendor_delisted
            )
            if (r.vendor_delisted or r.suspended or r.form_25) and (
                p.market != "stocks" or (nxt and nxt.market != "otc" and not predecessor_filing)
            ):
                raise ValueError("An exchange exit cannot be inferred from a ticker change.")
            if r.vendor_delisted and (r.vendor_delisted <= p.end or (
                nxt and r.vendor_delisted > result[sid, nxt.start].first_trade
            )):
                raise ValueError("Inconsistent vendor delisting date.")
            if r.suspended and (r.suspended < r.last_trade or (
                nxt and r.suspended > result[sid, nxt.start].first_trade
            )):
                raise ValueError("Inconsistent suspension date.")
            if r.suspension_timing not in ("", "before open", "close", "immediate", "unspecified"):
                raise ValueError("Invalid suspension timing.")
            if bool(r.suspended) != bool(r.suspension_timing) or bool(r.suspended) != bool(r.suspension_source):
                raise ValueError("A suspension requires supporting evidence.")
            if bool(r.form_25) != bool(r.source):
                raise ValueError("A filing requires a source.")
            if r.scheduled_removal and (not r.form_25 or r.scheduled_removal <= r.form_25):
                raise ValueError("An announced removal must follow the filing.")
            if r.sec_start is not None or r.sec_end_exclusive is not None or r.sec_order:
                # SEC suspensions can apply to OTC trading too. A temporary order
                # need not cause an exchange exit or coincide with its date.
                if (not isinstance(r.sec_start, datetime) or not isinstance(r.sec_end_exclusive, datetime)
                        or r.sec_start.utcoffset() is None or r.sec_end_exclusive.utcoffset() is None
                        or r.sec_start >= r.sec_end_exclusive
                        or r.sec_start.date() < p.start or (nxt and r.sec_start.date() >= nxt.start)
                        or not re.fullmatch(r"https://www\.sec\.gov/files/litigation/suspensions/\d{4}/34-\d+\.pdf",
                                            r.sec_order)):
                    raise ValueError("Invalid SEC suspension interval or order.")
            filing = "https://www.sec.gov/Archives/edgar/data/"
            if r.source and not r.source.startswith(filing):
                raise ValueError("Invalid filing address.")
            if r.suspension_source and not r.suspension_source.startswith((
                filing, "https://ir.theice.com/press/news-details/",
            )):
                raise ValueError("Invalid suspension source.")
    return MappingProxyType(result)


def _path(data_dir, master):
    return contained_path(Path(data_dir).resolve(),
                          Path("metadata/security_masters/listings") / f"{master.checksum}.json")


def _bytes(obj):
    return json.dumps(obj, default=lambda d: d.isoformat(), separators=(",", ":"), sort_keys=True).encode()


def save_listing_evidence(data_dir, master: SecurityMaster, rows) -> Path:
    index = _index(master, rows)
    periods = []
    for key in sorted(index):
        row = asdict(index[key])
        if not row["sec_order"]:
            for name in ("sec_start", "sec_end_exclusive", "sec_order"):
                row.pop(name)
        if not row["finra_notice"]:
            row.pop("finra_otc")
            row.pop("finra_notice")
        periods.append(row)
    body = dict(version=1, master=master.checksum, periods=periods)
    payload = _bytes(dict(sha256=sha256(_bytes(body)).hexdigest(), **body))
    path = _path(data_dir, master)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".listing-")
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(tmp, path)
        except FileExistsError:
            if path.read_bytes() != payload:
                raise DataIntegrityError("A different listing ledger exists for this master.")
    finally:
        os.unlink(tmp)
    return path


@lru_cache(maxsize=3)
def _decode(payload: bytes, master: SecurityMaster):
    data = json.loads(payload)
    checksum = data.pop("sha256")
    if checksum != sha256(_bytes(data)).hexdigest():
        raise ValueError("Listing evidence checksum mismatch.")
    if data["version"] != 1 or data["master"] != master.checksum:
        raise ValueError("Listing evidence belongs to another security master.")
    rows = []
    for row in data["periods"]:
        for key in ("start", "first_trade", "last_trade", "vendor_delisted", "suspended",
                    "form_25", "scheduled_removal", "finra_otc"):
            if row.get(key) is not None:
                row[key] = date.fromisoformat(row[key])
        for key in ("sec_start", "sec_end_exclusive"):
            if row.get(key) is not None:
                row[key] = datetime.fromisoformat(row[key])
        rows.append(ListingEvidence(**row))
    return _index(master, rows)


def load_listing_evidence(data_dir, master: SecurityMaster):
    """Absence is supported for older snapshots. Corruption must be visible to the caller."""
    path = _path(data_dir, master)
    try:
        return _decode(path.read_bytes(), master)
    except FileNotFoundError:
        return {}
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise DataIntegrityError(f"Cannot read listing evidence for {master.checksum}. {exc}") from exc
