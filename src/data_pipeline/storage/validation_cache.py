"""Disposable, version-keyed validation receipts; never a source of market data.

Receipts only skip repeat semantic checks after callers verify the current file
checksum. Missing, damaged, or unavailable caches always behave as cache misses.
"""

from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from threading import local

from ..exceptions import DataIntegrityError
from .layout import contained_path


def source_fingerprint(paths) -> str:
    """Fingerprint the implementation of the checks a receipt certifies."""
    digest = sha256()
    for path in sorted(map(Path, paths), key=str):
        digest.update(path.name.encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class ValidationCache:
    """Small persistent JSON receipts, with a connection per thread/session.

    Callers can nest ``session()`` to share a single SQLite connection and
    commit all receipt writes once at the end of a bounded batch.
    """

    def __init__(self, data_dir):
        self.root = Path(data_dir).resolve()
        self._local = local()

    @property
    def path(self):
        return contained_path(self.root, "metadata/validation_cache.sqlite")

    def _open(self):
        connection = None
        try:
            relative = self.root / "metadata/validation_cache.sqlite"
            if relative.is_symlink():
                return None
            path = self.path
            path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(path, timeout=0.1)
            connection.execute('''CREATE TABLE IF NOT EXISTS receipts (
                namespace TEXT NOT NULL, cache_key TEXT NOT NULL,
                payload TEXT NOT NULL, payload_hash TEXT NOT NULL,
                PRIMARY KEY(namespace, cache_key)
            )''')
            return connection
        except (OSError, sqlite3.Error, DataIntegrityError):
            if connection is not None:
                connection.close()
            return None

    @contextmanager
    def session(self):
        if getattr(self._local, "active", False):
            yield self
            return
        connection = self._open()
        self._local.active = True
        self._local.connection = connection
        try:
            yield self
        finally:
            self._local.active = False
            self._local.connection = None
            if connection is not None:
                try:
                    connection.commit()
                except sqlite3.Error:
                    pass
                finally:
                    connection.close()

    def __enter__(self):
        # Keep nested `with cache:` invocations distinct on each thread.
        manager = self.session()
        stack = getattr(self._local, "managers", None)
        if stack is None:
            self._local.managers = stack = []
        stack.append(manager)
        return manager.__enter__()

    def __exit__(self, *args):
        return self._local.managers.pop().__exit__(*args)

    def get(self, namespace, key):
        try:
            cache_key = sha256(_json(key).encode()).hexdigest()
            with self.session():
                connection = self._local.connection
                if connection is None:
                    return None
                row = connection.execute(
                    "SELECT payload,payload_hash FROM receipts WHERE namespace=? AND cache_key=?",
                    (namespace, cache_key),
                ).fetchone()
                if row is None or sha256(row[0].encode()).hexdigest() != row[1]:
                    return None
                value = json.loads(row[0])
                return value if isinstance(value, dict) else None
        except (OSError, sqlite3.Error, ValueError, TypeError, AttributeError):
            return None

    def put(self, namespace, key, payload):
        try:
            if not isinstance(payload, dict):
                return
            cache_key = sha256(_json(key).encode()).hexdigest()
            text = _json(payload)
            checksum = sha256(text.encode()).hexdigest()
            with self.session():
                connection = self._local.connection
                if connection is not None:
                    connection.execute("INSERT OR REPLACE INTO receipts VALUES (?,?,?,?)",
                                       (namespace, cache_key, text, checksum))
        except (OSError, sqlite3.Error, ValueError, TypeError):
            pass
