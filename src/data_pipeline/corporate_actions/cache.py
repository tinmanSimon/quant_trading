"""Resumable Massive ticker fetches, separate from immutable recipe snapshots."""
from collections import defaultdict
from collections.abc import Mapping
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import UTC, date
import json
import math
from pathlib import Path
import sqlite3

from ..exceptions import StorageError
from ..storage.layout import contained_path
from .models import ActionSnapshot, CASH_DIVIDEND_TYPES, SPLIT_TYPES
from .providers.massive import HISTORY_START, NY


class MassiveActionCache:
    """Commit each verified ticker independently, with no price data or credentials.

    Keys deliberately omit bar size. Splits and dividend factors are already
    per-event, so a covered subrange can use the same normalized events.
    """

    def __init__(self, data_dir: str | Path):
        self.path = contained_path(Path(data_dir).resolve(), "corporate_actions/massive_fetch.sqlite")

    @contextmanager
    def _connection(self):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
                db.execute("""CREATE TABLE IF NOT EXISTS massive_v1 (
                    symbol TEXT NOT NULL, basis TEXT NOT NULL, first_day TEXT NOT NULL,
                    last_day TEXT NOT NULL, fetched_at TEXT NOT NULL, payload TEXT NOT NULL,
                    checksum TEXT NOT NULL, PRIMARY KEY(symbol, basis, first_day, last_day)
                )""")
                yield db
        except sqlite3.Error as exc:
            raise StorageError(f"Could not access Massive action checkpoints at {self.path}: {exc}") from exc

    def lookup(
        self, starts: Mapping[str, date], reference_date: date, source_basis: str,
    ) -> dict[str, ActionSnapshot]:
        """Only reuse complete evidence spanning every requested day for a symbol."""
        hits = {}
        if not self.path.exists():
            return hits
        with self._connection() as db:
            for symbol, first in starts.items():
                row = db.execute("""SELECT payload, checksum FROM massive_v1
                    WHERE symbol=? AND basis=? AND first_day<=? AND last_day>=?
                    ORDER BY fetched_at DESC LIMIT 1""",
                    (symbol, source_basis, first.isoformat(), reference_date.isoformat())).fetchone()
                if not row:
                    continue
                try:
                    snap = ActionSnapshot.from_dict(json.loads(row[0]))
                    if snap.checksum != row[1] or not _verified(snap):
                        continue
                except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                    continue  # Refetch damaged checkpoints. Never treat them as no actions.
                coverage, = snap.coverage
                if (coverage.symbol != symbol or coverage.source_basis != source_basis or
                        coverage.start > first or coverage.end < reference_date):
                    continue
                events = tuple(e for e in snap.events
                               if first <= e.effective_at.astimezone(NY).date() <= reference_date)
                hits[symbol] = replace(snap, reference_date=reference_date, events=events,
                                       coverage=(replace(coverage, start=first, end=reference_date),))
        return hits

    def invalidate(self, starts: Mapping[str, date], reference_date: date, source_basis: str) -> None:
        """Keep an interrupted refresh from silently falling back to older checkpoints."""
        with self._connection() as db:
            db.executemany("""DELETE FROM massive_v1 WHERE symbol=? AND basis=?
                              AND last_day>=? AND first_day<=?""",
                           ((s, source_basis, first.isoformat(), reference_date.isoformat())
                            for s, first in starts.items()))

    def save(self, snapshot: ActionSnapshot) -> None:
        """Return only after the completed ticker has been committed to disk."""
        if not _verified(snapshot):
            raise ValueError("Expected complete Massive action evidence for one ticker.")
        with self._connection() as db:
            self._put(db, snapshot)

    def seed(self, snapshot: ActionSnapshot) -> int:
        """Explicitly import complete tickers from an existing Massive recipe."""
        if snapshot.source != "massive" or snapshot.methodology_version != "1":
            raise ValueError("Only Massive v1 action snapshots can populate this cache.")
        by_symbol = defaultdict(list)
        for event in snapshot.events:
            by_symbol[event.symbol].append(event)
        saved = 0
        with self._connection() as db:
            for record in snapshot.coverage:
                part = replace(snapshot, coverage=(record,), events=tuple(by_symbol[record.symbol]))
                if _verified(part):
                    saved += self._put(db, part)
        return saved

    @staticmethod
    def _put(db, snapshot):
        record, = snapshot.coverage
        return db.execute("""INSERT INTO massive_v1 VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(symbol, basis, first_day, last_day) DO UPDATE SET
                payload=excluded.payload, checksum=excluded.checksum, fetched_at=excluded.fetched_at
            WHERE excluded.fetched_at > massive_v1.fetched_at""",
            (record.symbol, record.source_basis, record.start.isoformat(), record.end.isoformat(),
             snapshot.fetched_at.astimezone(UTC).isoformat(),
             json.dumps(snapshot.to_dict(), separators=(",", ":"), allow_nan=False),
             snapshot.checksum)).rowcount


def _verified(snapshot: ActionSnapshot) -> bool:
    if snapshot.source != "massive" or snapshot.methodology_version != "1" or len(snapshot.coverage) != 1:
        return False
    record, = snapshot.coverage
    if (record.status != "complete" or record.end != snapshot.reference_date
            or record.start < HISTORY_START or record.end > snapshot.fetched_at.astimezone(NY).date()
            or record.security_id != f"massive:{record.symbol}"):
        return False
    # Imported recipes can be edited. Only accept the normalized terms that the
    # Massive v1 provider returns, including one event of each kind per day.
    seen = set()
    for event in snapshot.events:
        day = event.effective_at.astimezone(NY).date()
        split = event.event_type in SPLIT_TYPES
        if (event.status != "apply" or event.symbol != record.symbol or event.security_id != record.security_id
                or not record.start <= day <= record.end or (day, split) in seen or event.price_factor is None):
            return False
        seen.add((day, split))
        if split:
            ratio = event.share_ratio
            if (ratio is None or ratio == 1 or (event.event_type == "reverse_split") != (ratio < 1)
                    or not math.isclose(event.price_factor, 1 / ratio, rel_tol=1e-12)):
                return False
        elif (event.event_type not in CASH_DIVIDEND_TYPES or event.currency != "USD"
              or event.cash_amount is None or event.price_factor >= 1):
            return False
    return True
