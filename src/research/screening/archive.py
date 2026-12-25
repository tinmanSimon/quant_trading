"""Durable, workspace-scoped records of successful, completed screen decisions."""

from contextlib import closing, contextmanager
from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import zlib

import polars as pl

from ..errors import ResearchError
from .changes import _change
from .engine import ScreenResult, _RuleDetail
from .storage import _decode, _encode, _stamp


_TIME = pl.Datetime("us", "UTC")
_RECORD = dict(screen_id=pl.String, closed_at=_TIME, as_of=_TIME, origin=pl.String, revision=pl.Int64)
_DECISION = dict(_RECORD, matched=pl.Int64, entered=pl.Int64, exited=pl.Int64, unavailable=pl.Int64, total=pl.Int64)
_EVENT = dict(_RECORD, ticker=pl.String, matched=pl.Boolean, change=pl.String, reason=pl.String)
_EPISODE = dict(screen_id=pl.String, ticker=pl.String, start=_TIME, end=_TIME, observations=pl.Int64, status=pl.String)


def _pack(value):
    return zlib.compress(_encode(value), level=1)


def _digest(key, data):
    digest = sha256(json.dumps([1, *key], separators=(",", ":")).encode())
    digest.update(data)
    return digest.digest()


def _unpack(key, data, checksum):
    if data is None or _digest(key, data) != checksum:
        raise ResearchError("Screen history checksum mismatch.")
    try:
        return _decode(zlib.decompress(data))
    except Exception as exc:
        raise ResearchError("Invalid screen history data.") from exc


class _Archive:
    def __init__(self, research):
        self.research = research
        self.path = Path(research.runs_dir) / "screening-history" / "history.sqlite"
        run = getattr(research, "simulation", None)
        self.run_id = run.run_id if run else None
        self.clock = run.now if run else None
        identity = [str(research.pipeline.store.data_dir), str(research.runs_dir),
                    self.run_id, _stamp(run.start) if run else None]
        self.scope = sha256(json.dumps(identity).encode()).hexdigest()

    @property
    def limit(self):
        return self.clock or datetime.now(UTC)

    @contextmanager
    def _open(self):
        path = self.path
        if path.parent.resolve() != path.parent or any(
                Path(str(path) + suffix).is_symlink() for suffix in ("", "-journal", "-wal", "-shm")):
            raise ResearchError("Unsafe screen history path.")
        try:
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with closing(sqlite3.connect(path, timeout=5)) as db, db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA trusted_schema = OFF")
                db.execute("PRAGMA foreign_keys = ON")
                db.execute("""CREATE TABLE IF NOT EXISTS receipts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, history TEXT NOT NULL,
                    visible TEXT NOT NULL, metadata BLOB NOT NULL, checksum BLOB NOT NULL)""")
                db.execute("""CREATE INDEX IF NOT EXISTS receipt_history ON receipts(scope, history, id)""")
                db.execute("""CREATE TABLE IF NOT EXISTS decisions (
                    scope TEXT NOT NULL, history TEXT NOT NULL, screen TEXT NOT NULL, closed TEXT NOT NULL,
                    revision INTEGER NOT NULL, receipt INTEGER REFERENCES receipts(id) ON DELETE CASCADE,
                    stamp TEXT NOT NULL, origin TEXT NOT NULL,
                    summary BLOB NOT NULL, summary_hash BLOB NOT NULL,
                    result BLOB NOT NULL, result_hash BLOB NOT NULL, inputs BLOB, inputs_hash BLOB,
                    PRIMARY KEY (scope, history, screen, closed, revision))""")
                db.execute("CREATE INDEX IF NOT EXISTS by_receipt ON decisions(receipt, revision, closed)")
                yield db
        except (sqlite3.Error, OSError) as exc:
            raise ResearchError(f"Screen history storage failed · {exc}") from exc

    def _metadata(self, row):
        return _unpack((self.scope, row["history"], row["visible"]), row["metadata"], row["checksum"])

    def _info(self, db, history_id):
        args = self.scope, history_id, _stamp(self.limit)
        latest = db.execute("""SELECT * FROM receipts WHERE scope=? AND history=? AND visible<=?
                               ORDER BY id DESC LIMIT 1""", args).fetchone()
        if latest is None:
            return None
        count, start, end = db.execute("""SELECT COUNT(*), MIN(closed), MAX(closed)
            FROM decisions WHERE scope=? AND history=? AND receipt IN (
                SELECT id FROM receipts WHERE scope=? AND history=? AND visible<=?) AND revision=1""",
                                       (self.scope, history_id, *args)).fetchone()
        return dict(history_id=history_id, metadata=self._metadata(latest), decisions=count, generation=latest["id"],
                    start=datetime.fromisoformat(start) if start else None,
                    end=datetime.fromisoformat(end) if end else None)


def list_histories(research):
    archive = _Archive(research)
    if not archive.path.exists():
        return []
    with archive._open() as db:
        db.execute("BEGIN")
        ids = db.execute("""SELECT history FROM receipts WHERE scope=? AND visible<=?
                            GROUP BY history ORDER BY MAX(id) DESC""", (archive.scope, _stamp(archive.limit)))
        return [archive._info(db, key) for key, in ids]


def delete_history(research, history_id):
    return ScreenHistory(research, history_id).delete()


def _identity(row):
    return tuple(row[k] for k in ("scope", "history", "screen", "closed", "revision", "receipt", "stamp", "origin"))


def _read(row, column):
    return _unpack((*_identity(row), column), row[column], row[column + "_hash"])


def _same(old, data):
    # Reimports, hash randomization and different IPC chunk boundaries may
    # produce different bytes even for identical decisions.
    if old["result"] == data and _digest((*_identity(old), "result"), data) == old["result_hash"]:
        return True
    left, right = _read(old, "result"), _decode(zlib.decompress(data))
    return left.pop("frame").equals(right.pop("frame")) and left == right


def _affected(old, new):
    """Earliest changed revision label per feed. Later disjoint files do not revise prior closes."""
    starts = {}
    for tf in old.keys() & new.keys():
        before, after = old[tf], new[tf]
        first = min((stamp for ticker in before.keys() | after.keys()
                     for stamp, _ in before.get(ticker, frozenset()) ^ after.get(ticker, frozenset())),
                    default=None)
        if first:
            starts[tf] = first
    return starts


class ScreenHistory(_Archive):
    """One reproducible set of screens, settings and market selection."""

    def __init__(self, research, history_id, *, metadata=None):
        super().__init__(research)
        if not isinstance(history_id, str) or not history_id.strip():
            raise ValueError("Provide a nonempty screen history ID.")
        self.history_id = history_id
        self._initial = metadata
        self.stats = {}

    def info(self):
        if self.path.exists():
            with self._open() as db:
                db.execute("BEGIN")
                row = self._info(db, self.history_id)
                if row:
                    return row
        if self._initial is not None:
            return dict(history_id=self.history_id, metadata=self._initial, decisions=0, generation=0, start=None, end=None)
        raise ResearchError(f"Unknown screen history {self.history_id!r}.")

    @property
    def metadata(self):
        return self.info()["metadata"]

    def delete(self):
        if not self.path.exists():
            return False
        with self._open() as db:
            db.execute("BEGIN IMMEDIATE")
            self._check_writer(db)
            removed = db.execute("DELETE FROM receipts WHERE scope=? AND history=?", (self.scope, self.history_id))
            self._initial = None
            return bool(removed.rowcount)

    def _check_writer(self, db):
        if self.clock and db.execute("SELECT 1 FROM receipts WHERE scope=? AND history=? AND visible>? LIMIT 1",
                                     (self.scope, self.history_id, _stamp(self.clock))).fetchone():
            raise ResearchError("This simulation view is older than the saved screen history.")

    def _stage(self, db, decisions, origin):
        # Stage a generator on SQLite's temporary database so the archive writer
        # lock does not span market reads and user callbacks.
        db.execute("""CREATE TEMP TABLE staged (
            screen TEXT, closed TEXT, stamp TEXT, origin TEXT, summary BLOB, result BLOB, inputs BLOB)""")
        for stamp, results, *extra in decisions:
            kind = extra[0] if extra else origin
            inputs = extra[1] if len(extra) > 1 else None
            if len(extra) > 2 or kind not in ("observed", "replay"):
                raise ValueError("Choose observed or replay as the history origin.")
            when = _stamp(stamp)
            if stamp > self.limit:
                raise ResearchError("Screen observation exceeds the current clock.")
            for key, item in results.items():
                if item.screen_id != key or item.simulation_id != self.run_id:
                    raise ResearchError("The screen decision belongs to another screen or simulation.")
                if item.closed_at is None:
                    continue
                closes = (*item.feed_closes.values(), *(detail.closed_at for detail in item.details))
                if (not item.closed_at <= item.as_of <= stamp
                        or any(t and t > item.closed_at for t in closes)):
                    raise ResearchError("Screen decision exceeds its observation cutoff.")
                summary = _pack(dict(as_of=item.as_of, feeds=item.feed_closes,
                                     rows=item.frame.select("ticker", "matched", "reason").rows()))
                result = _pack(dict(frame=item.frame, definition=item.definition, feed_closes=item.feed_closes,
                                    details=tuple(vars(rule) for rule in item.details)))
                evidence = _pack(inputs[key]) if inputs and key in inputs else None
                db.execute("INSERT INTO staged VALUES (?, ?, ?, ?, ?, ?, ?)",
                           (key, _stamp(item.closed_at), when, kind, summary, result, evidence))

    def append(self, decisions, *, origin="replay", metadata=None, expected_generation=None, full_rebuild=False):
        """Atomically append (stamp, results[, origin[, inputs]]) pairs. Return new revisions."""
        with self._open() as db:
            self._stage(db, decisions, origin)
            db.commit()
            db.execute("BEGIN IMMEDIATE")
            self._check_writer(db)
            scope = self.scope, self.history_id
            previous = db.execute("SELECT * FROM receipts WHERE scope=? AND history=? ORDER BY id DESC LIMIT 1",
                                  scope).fetchone()
            if expected_generation is not None and (previous["id"] if previous else 0) != expected_generation:
                raise ResearchError("Screen history changed in another session. Refresh before continuing.")
            if full_rebuild and db.execute("""SELECT screen, closed FROM decisions
                    WHERE scope=? AND history=? AND revision=1
                    EXCEPT SELECT screen, closed FROM staged LIMIT 1""", scope).fetchone():
                # Never certify old matches against an empty replacement feed.
                raise ResearchError("Market data no longer covers the saved decisions. The history is unchanged.")
            prior = self._metadata(previous) if previous else self._initial or {}
            if metadata is None:
                metadata = prior
            data = _pack(metadata)
            visible = _stamp(self.limit)
            receipt = db.execute("""INSERT INTO receipts (scope, history, visible, metadata, checksum)
                                    VALUES (?, ?, ?, ?, ?)""",
                                 (*scope, visible, data, _digest((*scope, visible), data))).lastrowid
            enriched = False
            affected = {}
            count = 0
            for screen, closed, stamp, kind, summary, result, inputs in db.execute("SELECT * FROM staged ORDER BY rowid"):
                point = *scope, screen, closed
                old = db.execute("""SELECT * FROM decisions WHERE scope=? AND history=? AND screen=? AND closed=?
                                    ORDER BY revision DESC LIMIT 1""", point).fetchone()
                if old:
                    feeds = _read(old, "summary")["feeds"]
                    previous_id = old["receipt"]
                    if previous_id not in affected:
                        original = db.execute("SELECT * FROM receipts WHERE id=?", (previous_id,)).fetchone()
                        affected[previous_id] = _affected(self._metadata(original).get("source_proof", {}),
                                                          metadata.get("source_proof", {}))
                    revised = any(feeds.get(tf) and feeds[tf] > stamp
                                  for tf, stamp in affected[previous_id].items())
                    if _same(old, result) and not revised:
                        if inputs and old["inputs"] is None:
                            db.execute("UPDATE decisions SET inputs=?, inputs_hash=? "
                                       "WHERE scope=? AND history=? AND screen=? AND closed=? AND revision=?",
                                       (inputs, _digest((*_identity(old), "inputs"), inputs), *point, old["revision"]))
                            enriched = True
                        continue
                key = (*point, old["revision"] + 1 if old else 1, receipt, stamp, kind)
                db.execute("INSERT INTO decisions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                           (*key, summary, _digest((*key, "summary"), summary), result,
                            _digest((*key, "result"), result), inputs, _digest((*key, "inputs"), inputs) if inputs else None))
                count += 1
            if not count and not enriched and previous and prior == metadata:
                db.execute("DELETE FROM receipts WHERE id=?", (receipt,))
            return count

    def _proofs(self, receipts):
        with self._open() as db:
            db.execute("BEGIN")
            for receipt in receipts:
                row = db.execute("SELECT * FROM receipts WHERE id=? AND scope=? AND history=? AND visible<=?",
                                 (receipt, self.scope, self.history_id, _stamp(self.limit))).fetchone()
                if row is None:
                    raise ResearchError("The archived market proof is missing.")
                yield receipt, self._metadata(row).get("source_proof", {})

    def _one(self, screen_id, closed_at, revision, column):
        with self._open() as db:
            row = db.execute(f"""SELECT scope, history, screen, closed, revision, receipt, stamp, origin,
                summary, summary_hash, {column}, {column}_hash FROM decisions
                WHERE scope=? AND history=? AND screen=? AND closed=? AND (? IS NULL OR revision=?)
                AND receipt IN (SELECT id FROM receipts WHERE scope=? AND history=? AND visible<=?)
                ORDER BY revision DESC LIMIT 1""", (self.scope, self.history_id, screen_id, _stamp(closed_at),
                revision, revision, self.scope, self.history_id, _stamp(self.limit))).fetchone()
            if row is None or datetime.fromisoformat(row["stamp"]) > self.limit:
                raise ResearchError("No matching screen decision is available at this clock.")
            return row

    def result(self, screen_id, closed_at, *, revision=None):
        row = self._one(screen_id, closed_at, revision, "result")
        summary = _read(row, "summary")
        result = _read(row, "result")
        details = tuple(_RuleDetail(**rule) for rule in result.pop("details"))
        return ScreenResult(screen_id=screen_id, as_of=summary["as_of"], closed_at=datetime.fromisoformat(row["closed"]),
                            simulation_id=self.run_id, stats={}, details=details, **result)

    def inputs(self, screen_id, closed_at, *, revision=None):
        row = self._one(screen_id, closed_at, revision, "inputs")
        return _read(row, "inputs") if row["inputs"] is not None else None

    def _records(self, *, revisions=False, as_of=None):
        limit = as_of or self.limit
        if limit > self.limit:
            raise ResearchError("History cutoff exceeds the current clock.")
        if not self.path.exists():
            return
        with self._open() as db:
            db.execute("BEGIN")
            seen = set()
            rows = db.execute("""SELECT scope, history, screen, closed, revision, receipt, stamp, origin,
                summary, summary_hash FROM decisions WHERE scope=? AND history=? AND stamp<=?
                AND receipt IN (SELECT id FROM receipts WHERE scope=? AND history=? AND visible<=?)
                ORDER BY closed, screen, revision DESC""", (self.scope, self.history_id, _stamp(limit),
                self.scope, self.history_id, _stamp(self.limit)))
            for row in rows:
                point = row["screen"], row["closed"]
                if not revisions and point in seen:
                    continue
                seen.add(point)
                summary = _read(row, "summary")
                header = dict(screen_id=row["screen"], closed_at=datetime.fromisoformat(row["closed"]),
                              as_of=summary["as_of"], origin=row["origin"], revision=row["revision"])
                yield header, summary, row["receipt"]

    def _timeline(self, *, as_of=None):
        previous = {}
        for header, summary, receipt in self._records(as_of=as_of):
            key = header["screen_id"]
            prior = previous.get(key, {})
            rows = [(s, m, _change(s, m, prior), reason) for s, m, reason in summary["rows"]]
            previous[key] = {s: m for s, m, _ in summary["rows"]}
            yield header, rows, summary["feeds"], receipt

    @property
    def revisions(self):
        return pl.DataFrame([header for header, _, _ in self._records(revisions=True)], schema=_RECORD)

    @property
    def decisions(self):
        def summaries():
            for header, rows, _, _ in self._timeline():
                yield dict(**header, matched=sum(m is True for _, m, _, _ in rows), total=len(rows),
                           entered=sum(c == "entered" for _, _, c, _ in rows),
                           exited=sum(c == "exited" for _, _, c, _ in rows),
                           unavailable=sum(m is None for _, m, _, _ in rows))

        return pl.DataFrame(summaries(), schema=_DECISION)

    @property
    def events(self):
        def events():
            for header, rows, _, _ in self._timeline():
                for ticker, matched, change, reason in rows:
                    yield (*header.values(), ticker, matched, change, reason)

        return pl.DataFrame(events(), schema=_EVENT, orient="row")

    @property
    def episodes(self):
        active = {}
        episodes = []

        def finish(screen, ticker, end, status):
            start, count = active[screen].pop(ticker)
            episodes.append((screen, ticker, start, end, count, status))

        for header, rows, _, _ in self._timeline():
            screen, stamp = header["screen_id"], header["closed_at"]
            prior = active.setdefault(screen, {})
            for symbol in prior.keys() - {s for s, *_ in rows}:
                finish(screen, symbol, stamp, "removed")
            for symbol, matched, change, _ in rows:
                if matched:
                    start, count = prior.get(symbol, (stamp, 0))
                    prior[symbol] = start, count + 1
                elif symbol in prior:
                    finish(screen, symbol, stamp, change)
        for screen, tickers in active.items():
            for symbol in tuple(tickers):
                finish(screen, symbol, None, "open")
        return pl.DataFrame(episodes, schema=_EPISODE, orient="row").sort("start", "screen_id", "ticker")

    def performance(self, horizons=(1, 5, 20), *, horizon_unit="sessions", entry="close", sample="entered",
                    group_by=("screen_id",), as_of=None):
        from .outcomes import performance

        return performance(self, horizons, horizon_unit=horizon_unit, entry=entry, sample=sample,
                           group_by=group_by, as_of=as_of)
