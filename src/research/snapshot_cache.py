"""Disposable, verified market feeds shared across local backtests.

Only data and metadata cross the persistence boundary. Worker pickles, strategy
plans, readiness, signals, account state and checkpoints never enter this cache.
"""

from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import datetime
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
from shutil import disk_usage
import sys
from tempfile import TemporaryDirectory

import exchange_calendars as xcals
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa

from data_pipeline import DataPipeline
from data_pipeline.storage.recipes import compact_metadata
from data_pipeline.storage.store import LocalDataStore
from data_pipeline.storage.validation_cache import source_fingerprint

from .availability import gap_record
from .batch_snapshot import _dump_feed, _load_feed
from .datasets import DatasetSnapshot, PreflightReport
from .instruments import Instrument, expected_bars
from .processed import _load_processors
from .runs import _checksum
from .timeframes import BACKTEST_TIMEFRAMES


_MAX_FEED_BYTES = 2 * 1024**3


def _json(obj):
    return json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()


def _version():
    root = Path(__file__).parents[1]
    return (source_fingerprint(p for name in ("research", "data_pipeline")
                               for p in (root / name).rglob("*.py")),
            sys.version_info[:3], xcals.__version__, pd.__version__, pl.__version__, pa.__version__, np.__version__)


@contextmanager
def _lock(root, mode):
    # Readers pin their mappings before a writer can unlink an old generation.
    # A busy cache is optional. Never wait here while holding a store lock.
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _identity(digest, symbol, revisions, parents):
    # Each record contains exactly one symbol, then two length-prefixed
    # sequences of canonical JSON documents. An empty selection adds no
    # record, but every requested symbol is already in the request key.
    digest.update(_json([symbol, len(revisions), len(parents)]))
    for text in (*revisions, *parents):
        digest.update(text.encode())
        digest.update(b"\n")


def _definitions(validation):
    return [asdict(validation.registry.definition(s["name"], s["version"])) for s in validation.specs]


class SnapshotCache:
    """One replaceable entry per timeframe under the user's results root."""

    def __init__(self, runs_dir):
        self.root = runs_dir / ".market-snapshots"
        self.stats = {}
        self.version = None

    def feed(self, pipeline, query, symbols, instruments, as_of, calendar, lookback, trading_period, **policy):
        tf = query.timeframe
        status = self.stats[tf] = {"status": "bypassed", "bytes": 0}
        # Simulation facades and custom stores can enforce other visibility
        # policies. Only ordinary local backtests have this provenance model.
        if (type(pipeline) is not DataPipeline or type(pipeline.store) is not LocalDataStore
                or tf not in BACKTEST_TIMEFRAMES or calendar != "XNYS"
                or any(s in instruments and instruments[s] != Instrument(s, calendar) for s in symbols)):
            return None
        try:
            if self.version is None:
                self.version = _version()
            grid = expected_bars(Instrument(symbols[0], calendar), start=query.start, end=query.end,
                                 timeframe=tf, lookback=lookback, trading_period=trading_period)
            key = sha256(_json([
                self.version, str(pipeline.store.data_dir), symbols, query.provider, query.layer,
                query.dataset, query.pipeline_id, tf, query.start.isoformat(), query.end.isoformat(),
                min(as_of, query.end).isoformat(), calendar, lookback, trading_period, policy,
                [(b.timestamp.isoformat(), b.open.isoformat(), b.close.isoformat()) for b in grid],
            ])).hexdigest()
            return _Feed(self.root, pipeline.store, replace(query, start=grid[0].timestamp),
                         symbols, grid, key, as_of, status)
        except Exception:
            # Normal preflight owns diagnostics, including invalid calendars.
            status["status"] = "unavailable"
            return None


class _Feed:
    def __init__(self, root, store, selection, symbols, grid, key, as_of, status):
        self.root = root
        self.path = root / selection.timeframe
        self.store = store
        self.selection = selection
        self.symbols = symbols
        self.grid = grid
        self.key = key
        self.as_of = as_of
        self.status = status
        self.sources = sha256()

    def record(self, symbol, revisions, parents):
        _identity(self.sources, symbol, revisions, parents)

    def _verify_sources(self, index, registry, validation):
        # Re-select with the original warm-up boundary, including symbols
        # with no data or insufficient history on the previous run.
        selected = self.store.verify_snapshot_sources(self.selection, self.symbols)
        digest = sha256()
        check_recipe = registry is not None
        for symbol in self.symbols:
            items, parents = selected[symbol]
            if not items:
                continue
            if check_recipe:
                # The normal recipe loader only populates this optimization
                # for exact, frozen built-ins whose effective config matches.
                _load_processors(items[0], registry, validation)
                if (validation.registry is not registry or validation.pipeline_id != items[0].pipeline_id
                        or validation.text != items[0].processors_json
                        or _definitions(validation) != index["definitions"]):
                    return False
                check_recipe = False
            _identity(digest, symbol, [compact_metadata(i) for i in items], [p.to_json() for p in parents])
        return digest.hexdigest() == index["sources"]

    def _file(self, name):
        path = self.path / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("Invalid snapshot artifact.")
        return path

    def load(self, registry, validation):
        try:
            if self.root.is_symlink() or self.path.is_symlink() or not self.path.is_dir():
                return None
            with _lock(self.root, fcntl.LOCK_SH):
                raw = self._file("index.json").read_bytes()
                if sha256(raw).hexdigest() != self._file("index.sha256").read_text():
                    return None
                index = json.loads(raw)
                if index["key"] != self.key or not self._verify_sources(index, registry, validation):
                    return None
                for name in _files(index["masked"]):
                    if _checksum(self._file(name)) != index["files"][name]:
                        return None
                with self._file("manifest.json").open(encoding="utf-8") as file:
                    manifest = json.load(file)
                if registry is not None:
                    manifest["processors"] = validation.specs
                manifest["as_of"] = self.as_of.isoformat()
                sizes = dict(index["sizes"])
                if (list(sizes) != manifest["tickers"] or not sizes
                        or any(type(n) is not int or n <= 0 for n in sizes.values())):
                    return None
                feed = _load_feed(self.path / "prices", manifest, self.grid, sizes, index["masked"])
                starts = {s: datetime.fromisoformat(t) for s, t in index["starts"].items()}
                if starts.keys() != sizes.keys():
                    return None
                report = PreflightReport(notes=tuple(manifest["notes"]), warnings=tuple(manifest["warnings"]))
                snapshot = DatasetSnapshot(**feed, effective_starts=starts, report=report)
                self.status.update(status="hit", bytes=_size(self.path))
                return snapshot
        except Exception:
            # Unreadable sources must go through ordinary per-ticker validation.
            # Cache damage, lock contention and incompatible IPC are misses too.
            return None

    def publish(self, snapshot, validation):
        # Never persist an exception (including transient I/O errors) as a
        # ticker exclusion. Custom processors must run their own checks again.
        if not snapshot.report.ok:
            return
        processed = self.selection.layer == "processed"
        if processed and (not validation.processors or validation.pipeline_id != self.selection.pipeline_id):
            return
        try:
            estimate = sum(f.estimated_size() for f in snapshot.frames.values())
            if estimate > _MAX_FEED_BYTES or self.root.is_symlink():
                return
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
            if disk_usage(self.root).free < 2 * estimate + 64 * 1024**2:
                return
            with TemporaryDirectory(dir=self.root, prefix=".writing-") as work:
                staging = Path(work) / "new"
                staging.mkdir()
                _, _, sizes, masked = _dump_feed(snapshot, staging / "prices")
                # The verified recipe is loaded from the catalog on each hit.
                # Use the same bounded gap representation as saved runs.
                metadata = dict(snapshot.manifest)
                metadata.pop("processors", None)
                for kind in ("synthetic_bars", "unavailable_bars"):
                    if kind in metadata:
                        metadata[kind] = {s: gap_record(snapshot, s, kind, stamps)
                                          for s, stamps in metadata[kind].items()}
                (staging / "manifest.json").write_bytes(_json(metadata))
                index = _json(dict(key=self.key, sources=self.sources.hexdigest(),
                                   definitions=_definitions(validation) if processed else [],
                                   sizes=list(sizes.items()), masked=masked,
                                   starts={s: t.isoformat() for s, t in snapshot.effective_starts.items()},
                                   files={name: _checksum(staging / name) for name in _files(masked)}))
                (staging / "index.json").write_bytes(index)
                (staging / "index.sha256").write_text(sha256(index).hexdigest())
                size = _size(staging)
                if size > _MAX_FEED_BYTES:
                    return
                with _lock(self.root, fcntl.LOCK_EX):
                    if self.path.exists():
                        # Only replace our own fixed set of disposable artifacts.
                        known = {"index.json", "index.sha256", *_files(True)}
                        if self.path.is_symlink() or any(
                                p.name not in known or p.is_symlink() or not p.is_file()
                                for p in self.path.iterdir()):
                            return
                        self.path.rename(Path(work) / "old")
                    staging.rename(self.path)
                self.status.update(status="built", bytes=size)
        except Exception:
            self.status.update(status="unavailable", bytes=0)


def _files(masked):
    return ("prices.arrow", "manifest.json") + (("prices.masks",) if masked else ())


def _size(directory):
    return sum(p.stat().st_size for p in directory.iterdir())
