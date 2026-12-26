"""Disposable, checksummed screening state. Only data crosses the restart boundary."""

from contextlib import closing, contextmanager
from datetime import UTC, datetime
import fcntl
from functools import lru_cache
from hashlib import sha256
from io import BytesIO
from itertools import batched
import json
from pathlib import Path
import sqlite3
from types import MappingProxyType

import numpy as np
import polars as pl

from ..runs import _file_id
from ..snapshot_cache import _lock, _version as market_version


_DEFAULT_BYTES = 512 << 20
_COUNTERS = ("hits", "misses", "writes", "evictions", "errors", "read_bytes", "written_bytes")


@lru_cache(maxsize=1)
def _version():
    # Fingerprint source and runtime once per process, as for market snapshots.
    import talib
    return (1, market_version(), talib.__version__, str(talib.__ta_version__))


@lru_cache(maxsize=1024)
def _utc_time(value):
    # Thousands of histories share the same close times. JSON writes
    # tuples as arrays, preserving the existing on-disk representation.
    return ("time", value.isoformat())


def _encode(value):
    """JSON structure followed by raw buffers, in traversal order. Never pickle."""
    buffers = bytearray()

    def block(data):
        buffers.extend(data)
        return len(data)

    def visit(item):
        kind = type(item)
        if item is None or kind in (str, bool, int, float):
            return item
        # Equal datetimes can have different offsets and ISO strings.
        if kind is datetime and item.tzinfo is UTC:
            return _utc_time(item)
        if kind is dict or kind is MappingProxyType:
            if not all(isinstance(k, str) for k in item):
                raise TypeError("Screen cache mappings need string keys.")
            values = {k: visit(v) for k, v in item.items()}
            return values if kind is dict else ["proxy", values]
        if kind in (tuple, list, set, frozenset):
            return [kind.__name__, [visit(v) for v in item]]
        if kind is bytes:
            return ["bytes", block(item)]
        if isinstance(item, datetime):
            return ["time", item.isoformat()]
        if isinstance(item, (np.ndarray, np.generic)):
            dtype = item.dtype
            if dtype.hasobject or dtype.fields:
                raise TypeError("Cannot store object or structured arrays.")
            shape = None if isinstance(item, np.generic) else item.shape
            return ["array", dtype.str, shape, block(item.tobytes())]
        if isinstance(item, pl.DataFrame) and pl.Object not in item.dtypes:
            return ["frame", block(item.write_ipc_stream(None).getvalue())]
        raise TypeError(f"Unsupported screen cache value {kind.__name__}.")

    header = json.dumps(visit(value), separators=(",", ":")).encode()
    return len(header).to_bytes(4, "little") + header + buffers


def _decode(data):
    end = 4 + int.from_bytes(data[:4], "little")
    header = json.loads(data[4:end])
    buffers = memoryview(data)[end:]

    def block(size):
        nonlocal buffers
        if not 0 <= size <= len(buffers):
            raise ValueError("Invalid screen cache block.")
        result, buffers = buffers[:size], buffers[size:]
        return result

    def visit(item):
        if isinstance(item, dict):
            return {k: visit(v) for k, v in item.items()}
        if not isinstance(item, list):
            return item
        tag, value = item[:2]
        if tag == "proxy":
            return MappingProxyType(visit(value))
        if tag == "bytes":
            return bytes(block(value))
        if tag == "time":
            return datetime.fromisoformat(value)
        if tag == "frame":
            return pl.read_ipc_stream(BytesIO(block(value)))
        if tag == "array":
            dtype = np.dtype(value)
            if dtype.hasobject or dtype.fields:
                raise ValueError("Invalid screen cache dtype.")
            array = np.frombuffer(block(item[3]), dtype=dtype)
            return array[0] if item[2] is None else array.reshape(item[2]).copy()
        container = {"tuple": tuple, "list": list, "set": set, "frozenset": frozenset}[tag]
        return container(visit(v) for v in value)

    result = visit(header)
    if buffers:
        raise ValueError("Unexpected trailing screen cache data.")
    return result


def _stamp(value):
    if value.utcoffset() is None:
        raise ValueError("Screen cache cutoffs must be timezone aware.")
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def _checksum(scope, name, cutoff, payload):
    digest = sha256(json.dumps([scope, name, cutoff]).encode())
    digest.update(payload)
    return digest.digest()


def _damaged(exc):
    return (getattr(exc, "sqlite_errorcode", 0) & 255) in (sqlite3.SQLITE_NOTADB, sqlite3.SQLITE_CORRUPT)


def _quarantine(path, identity):
    """Recheck under an exclusive directory lock after closing the failed reader."""
    with _lock(path.parent, fcntl.LOCK_EX):
        if (path.is_symlink() or _file_id(path) != identity
                or any(Path(str(path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm"))):
            return
        try:
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as db:
                db.execute("PRAGMA trusted_schema = OFF")
                if db.execute("PRAGMA quick_check(1)").fetchone() == ("ok",):
                    return
        except sqlite3.DatabaseError as exc:
            if not _damaged(exc):
                return
        if _file_id(path) == identity:
            path.replace(path.with_suffix(".sqlite.corrupt"))


class ScreenStore:
    """One generation-aware handle for a calculation or dashboard operation.

    Each read uses a single SQLite snapshot. The generation observed at handle
    creation prevents late workers from undoing a clear or a newer publication.
    The two namespaces can be updated independently. Failures are cache misses.
    """

    def __init__(self, research):
        self.path = Path(research.runs_dir) / "screening" / "cache.sqlite"
        self.max_bytes = getattr(research, "screen_cache_bytes", _DEFAULT_BYTES)
        self.status = "ready" if self.max_bytes else "disabled"
        self.error = ""
        for counter in _COUNTERS:
            setattr(self, counter, 0)
        self._generation = [0, 0]
        self._scope = None
        if not self.max_bytes:
            return
        try:
            run = getattr(research, "simulation", None)
            self._limit = _stamp(run.now) if run else None
            identity = [str(research.pipeline.store.data_dir), str(research.runs_dir),
                        (run.run_id, _stamp(run.start)) if run else None]
            self._workspace = sha256(json.dumps(identity).encode()).hexdigest()
            # Clearing and accounting include obsolete formats in this workspace.
            # A read always requires the exact engine and library versions.
            self._scope = self._workspace + ":" + sha256(json.dumps(_version()).encode()).hexdigest()
            if self.path.exists() and self.path.stat().st_size:
                with self._open() as db:
                    self._generation = self._versions(db)
        except Exception as exc:
            self._fail(exc)
            if not _damaged(exc) or self.path.exists():
                self._scope = None

    def _fail(self, exc):
        self.errors += 1
        self.error = f"{type(exc).__name__} · {exc}"
        self.status = "error"

    @contextmanager
    def _open(self, *, write=False):
        root = self.path.parent
        if root.resolve() != root or any(Path(str(self.path) + suffix).is_symlink()
                                         for suffix in ("", "-journal", "-wal", "-shm")):
            raise OSError("Unsafe screening cache path.")
        if write:
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            with _lock(root, fcntl.LOCK_SH):
                identity = _file_id(self.path) if self.path.exists() else None
                with self._connect(write) as db:
                    yield db
        except sqlite3.DatabaseError as exc:
            if identity and _damaged(exc):
                _quarantine(self.path, identity)
            raise

    @contextmanager
    def _connect(self, write):
        with closing(sqlite3.connect(self.path, timeout=0.1)) as db, db:
            db.execute("PRAGMA trusted_schema = OFF")
            if write:
                db.execute("PRAGMA auto_vacuum = FULL")
                db.execute("BEGIN IMMEDIATE")
                db.execute("""CREATE TABLE IF NOT EXISTS generations (
                    scope TEXT PRIMARY KEY, calculations INTEGER, dashboard INTEGER)""")
                db.execute("""CREATE TABLE IF NOT EXISTS entries (
                    scope TEXT, name TEXT, cutoff TEXT, payload BLOB, checksum BLOB,
                    PRIMARY KEY (scope, name, cutoff))""")
            else:
                db.execute("BEGIN")
            yield db

    def _versions(self, db):
        row = db.execute("SELECT calculations, dashboard FROM generations WHERE scope=?", (self._workspace,)).fetchone()
        return list(row or (0, 0))

    def _advance(self, db, current, buckets):
        updated = [v + int(i in buckets) for i, v in enumerate(current)]
        db.execute("INSERT OR REPLACE INTO generations VALUES (?, ?, ?)", (self._workspace, *updated))
        return [v if i in buckets else self._generation[i] for i, v in enumerate(updated)]

    def load(self, key, as_of):
        return self.load_many([key], as_of).get(key)

    def load_many(self, keys, as_of):
        """Fetch the newest version of each requested key at or before the cutoff."""
        keys = tuple(dict.fromkeys(keys))
        if not keys:
            return {}
        hits = {}
        errors = self.errors
        try:
            if self._scope and self.path.exists():
                cutoff = _stamp(as_of)
                if self._limit:
                    cutoff = min(cutoff, self._limit)
                with self._open() as db:
                    for part in batched(keys, 512):
                        names = ",".join(["(?)"] * len(part))
                        rows = db.execute(f"""WITH requested(name) AS (VALUES {names})
                            SELECT e.name, e.cutoff, e.payload, e.checksum FROM requested
                            JOIN entries e ON e.rowid = (
                                SELECT rowid FROM entries WHERE scope=? AND name=requested.name AND cutoff<=?
                                ORDER BY cutoff DESC LIMIT 1)
                            WHERE length(e.payload)<=?""", (*part, self._scope, cutoff, self.max_bytes))
                        for name, stamp, payload, expected in rows:
                            self.read_bytes += len(payload)
                            try:
                                if _checksum(self._scope, name, stamp, payload) != expected:
                                    raise ValueError("Screen cache checksum mismatch.")
                                hits[name] = _decode(payload)
                            except Exception as exc:
                                self._fail(exc)
            if self._scope and self.errors == errors:
                self.status = "hit" if len(hits) == len(keys) else "partial" if hits else "miss"
        except Exception as exc:
            self._fail(exc)
            hits = {}
        self.hits += len(hits)
        self.misses += len(keys) - len(hits)
        return hits

    def _trim(self, db, keys):
        # Retain two cutoffs to support short rewinds. Evict by write order
        # across all versions under this runs directory to bound payload bytes.
        before = db.total_changes
        db.executemany("""DELETE FROM entries WHERE rowid IN (
            SELECT rowid FROM entries WHERE scope=? AND name=? ORDER BY cutoff DESC LIMIT -1 OFFSET 2)""",
                       ((self._scope, name) for name in keys))
        used, = db.execute("SELECT COALESCE(SUM(length(payload)), 0) FROM entries").fetchone()
        if used > self.max_bytes:
            for rowid, size in db.execute("SELECT rowid, length(payload) FROM entries ORDER BY rowid"):
                used -= size
                if used <= self.max_bytes:
                    db.execute("DELETE FROM entries WHERE rowid<=?", (rowid,))
                    break
        return db.total_changes - before

    def save(self, entries):
        """Publish all changed entries together, retaining newer cutoffs on rewind."""
        if not self._scope or not entries:
            return bool(self._scope)
        try:
            rows = []
            for name, (when, value) in entries.items():
                stamp = _stamp(when)
                if self._limit and stamp > self._limit:
                    raise ValueError("Cannot save a checkpoint beyond the simulation clock.")
                payload = _encode(value)
                if len(payload) > self.max_bytes:
                    self.status = "oversized"
                    return False
                rows.append((self._scope, name, stamp, payload, _checksum(self._scope, name, stamp, payload)))
            buckets = {int(name.startswith("dashboard")) for name in entries}
            with self._open(write=True) as db:
                current = self._versions(db)
                if any(current[i] != self._generation[i] for i in buckets):
                    self.status = "stale"
                    return False
                count = written = 0
                for row in rows:
                    change = db.execute("""INSERT INTO entries VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(scope, name, cutoff) DO UPDATE SET
                        payload=excluded.payload, checksum=excluded.checksum
                        WHERE checksum!=excluded.checksum OR payload!=excluded.payload""", row)
                    count += change.rowcount
                    written += change.rowcount * len(row[3])
                evicted = self._trim(db, entries)
                updated = self._advance(db, current, buckets) if count or evicted else self._generation
            self._generation = updated
            self.writes += count
            self.written_bytes += written
            self.evictions += evicted
            self.status = "saved" if count else "unchanged"
            return True
        except Exception as exc:
            self._fail(exc)
            return False

    def remove(self, key):
        """Remove every cutoff of a single key."""
        return self._delete("name=?", (key,), {int(key.startswith("dashboard"))})

    def clear(self, prefix=None):
        """Default to calculations. Pass 'dashboard' for dashboard state or '' for both."""
        if prefix is None:
            return self._delete("substr(name, 1, 9)!='dashboard'", (), {0})
        buckets = {int(prefix.startswith("dashboard"))}
        if "dashboard".startswith(prefix):
            buckets.add(1)
        return self._delete("substr(name, 1, ?)=?", (len(prefix), prefix), buckets)

    def _delete(self, where, params, buckets):
        if not self._scope:
            return False
        try:
            with self._open(write=True) as db:
                current = self._versions(db)
                db.execute(f"DELETE FROM entries WHERE scope GLOB ? AND {where}", (self._workspace + ":*", *params))
                updated = self._advance(db, current, buckets)
            self._generation = updated
            self.status = "cleared"
            return True
        except Exception as exc:
            self._fail(exc)
            return False

    def info(self):
        count = size = 0
        try:
            if self._scope and self.path.exists():
                with self._open() as db:
                    count, size = db.execute("""SELECT count(*), COALESCE(SUM(length(payload)), 0)
                        FROM entries WHERE scope GLOB ?""", (self._workspace + ":*",)).fetchone()
        except Exception as exc:
            self._fail(exc)
        return dict(entries=count, bytes=size, max_bytes=self.max_bytes, path=str(self.path),
                    status=self.status, error=self.error, **{k: getattr(self, k) for k in _COUNTERS})
