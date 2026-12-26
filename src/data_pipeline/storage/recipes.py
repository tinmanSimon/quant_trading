"""Content-addressed, immutable processing recipes shared by catalog rows.

The public StoredDataset still carries the exact canonical recipe. Only the
internal catalog representation replaces the JSON with a fingerprint.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from functools import cache, lru_cache
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile

from ..exceptions import DataIntegrityError, RequestDataMismatchError
from .models import StoredDataset


_PREFIX = "sha256:"


def _canonical(pipeline_id: str, processors_json: str) -> str:
    specs = json.loads(processors_json)
    if not isinstance(specs, list) or not specs or any(
        not isinstance(spec, dict) or set(spec) != {"name", "version", "config"}
        or not isinstance(spec["name"], str) or not spec["name"].strip()
        or not isinstance(spec["version"], str) or not spec["version"].strip()
        or not isinstance(spec["config"], dict) for spec in specs
    ):
        raise ValueError("Invalid processor identities")
    canonical = json.dumps(specs, sort_keys=True, separators=(",", ":"), allow_nan=False)
    if sha256(canonical.encode()).hexdigest() != pipeline_id:
        raise ValueError("Pipeline fingerprint does not match processor metadata")
    return processors_json if canonical == processors_json else canonical


def _directory(connection) -> Path:
    path, = connection.execute(
        "SELECT path FROM duckdb_databases() WHERE database_name=current_database()"
    ).fetchone()
    return Path(path).resolve().parent / "pipelines"


@lru_cache(maxsize=4)
def _shared_text(text: str) -> str:
    # A processing recipe can be tens of MB. Give separate read sessions
    # the same immutable string so per-ticker lookups in the simulation's
    # recipe cache don't compare every byte on every hit.
    return text


def _load(path, signature) -> str:
    # The file signature is part of the cache key so replacements invalidate
    # a verified copy even when the path, size and mtime stay the same.
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != path.stem:
        raise DataIntegrityError(f"Pipeline recipe checksum mismatch: {path}")
    return _shared_text(payload.decode("utf-8"))


class _RecipeCache:
    def __init__(self):
        self.validate = lru_cache(maxsize=1)(_canonical)
        self.directory = lru_cache(maxsize=1)(_directory)
        # A list can interleave many recipes by ticker. Never materialize
        # multiple copies of a large recipe in the same list.
        self.load = cache(_load)


_cache: ContextVar[_RecipeCache | None] = ContextVar("recipe_cache", default=None)


@contextmanager
def recipe_session():
    """Keep immutable recipes across bounded catalog sessions of one job."""
    if _cache.get() is not None:
        yield
        return
    token = _cache.set(_RecipeCache())
    try:
        yield
    finally:
        _cache.reset(token)


def validate_recipe(pipeline_id: str, processors_json: str) -> str:
    try:
        return (_cache.get() or _RecipeCache()).validate(pipeline_id, processors_json)
    except (TypeError, ValueError) as error:
        raise RequestDataMismatchError(f"Invalid processing lineage: {error}") from error


def _publish(path: Path, text: str) -> None:
    from .store import _sync_directory

    path.parent.mkdir(exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".recipe-") as stream:
        stream.write(text.encode())
        stream.flush()
        os.fsync(stream.fileno())
        try:
            os.link(stream.name, path)
        except FileExistsError:
            # Another writer won the race. Verify its copy before using it.
            pass
    _sync_directory(path.parent)
    _sync_directory(path.parent.parent)


def _shared(connection, pipeline_id: str, *, publish: str | None = None) -> str:
    if not re.fullmatch(r"[a-f0-9]{64}", pipeline_id):
        raise DataIntegrityError("Invalid shared pipeline fingerprint.")
    cache = _cache.get() or _RecipeCache()
    path = cache.directory(connection) / f"{pipeline_id}.json"
    if path.parent.is_symlink() or path.is_symlink():
        raise DataIntegrityError(f"Refusing a redirected pipeline recipe: {path}")
    if publish is not None and not path.exists():
        _publish(path, publish)
    try:
        stat = path.stat()
        signature = stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns
        return cache.load(path, signature)
    except (OSError, UnicodeError) as error:
        raise DataIntegrityError(f"Cannot read pipeline recipe: {path}") from error


def compact_metadata(item: StoredDataset) -> str:
    """Use a verified recipe's ID in catalog rows and validation receipts."""
    if item.layer == "processed":
        item = replace(item, processors_json=_PREFIX + item.pipeline_id)
    return item.to_json()


def encode(connection, item: StoredDataset) -> str:
    if item.layer == "processed":
        canonical = validate_recipe(item.pipeline_id, item.processors_json)
        _shared(connection, item.pipeline_id, publish=canonical)
    return compact_metadata(item)


def decode(connection, text: str, *, active: bool, pipeline_id: str | None = None) -> StoredDataset:
    item = StoredDataset.from_json(text, active=active)
    if (not isinstance(item.processors_json, str) or not isinstance(item.pipeline_id, str)
            or pipeline_id is not None and pipeline_id != item.pipeline_id):
        raise DataIntegrityError(f"Pipeline reference mismatch: {item.dataset_id}")
    if item.processors_json.startswith(_PREFIX):
        if item.layer != "processed" or item.processors_json != _PREFIX + item.pipeline_id:
            raise DataIntegrityError(f"Pipeline reference mismatch: {item.dataset_id}")
        return replace(item, processors_json=_shared(connection, item.pipeline_id))
    if item.layer == "processed" and sha256(item.processors_json.encode()).hexdigest() != item.pipeline_id:
        raise DataIntegrityError(f"Inline pipeline checksum mismatch: {item.dataset_id}")
    return item
