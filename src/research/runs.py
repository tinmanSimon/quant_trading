"""Versioned, checksummed research artifacts, separate from market data."""

from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import lru_cache
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
from uuid import uuid4

import polars as pl

from .backtesting import BacktestResult, ExecutionSettings, compare_results
from .backtesting.compare import strategy_name
from .backtesting.metrics import order_summary
from .errors import ResearchError


_REQUIRED_TABLES = ("equity", "trades", "orders")
_OPTIONAL_TABLES = ("completed_trades", "open_positions", "factor_values", "rebalances", "targets", "positions",
                    "entry_decisions")


@dataclass(frozen=True)
class ResearchRun:
    run_id: str
    created_at: str
    results: tuple[BacktestResult, ...]
    comparison: pl.DataFrame
    manifest: dict
    path: Path


def _json(value) -> str:
    return json.dumps(value, sort_keys=True, indent=2, allow_nan=False)


def _checksum(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _file_id(path: Path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@lru_cache(maxsize=16_384)
def _stable_checksum(path: Path, identity) -> str:
    """Cache hashes of unchanged files, never the ledger contents."""
    digest = _checksum(path)
    if _file_id(path) != identity:
        raise ResearchError(f"Research artifact changed during verification: {path.name}.")
    return digest


def _run_path(root: Path, run_id: str) -> Path:
    if not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{32}", run_id):
        raise ResearchError("Invalid run ID.")
    path = root.resolve() / run_id
    if path.is_symlink() or path.resolve().parent != root.resolve():
        raise ResearchError("Run path escapes the results directory.")
    return path


def _sync(path: Path):
    with path.open("rb") as handle:
        os.fsync(handle.fileno())


def _pack_feed_recipes(manifest):
    """Store a shared leading adjustment once, even for different resamplers."""
    steps = manifest.get("processors")
    if not steps or steps[0]["name"] != "adjust_corporate_actions" or not manifest.get("additional_feeds"):
        return manifest
    feeds = {}
    for tf, feed in manifest["additional_feeds"].items():
        recipe = feed.get("processors")
        if recipe and recipe[0] == steps[0]:
            feed = dict(feed)
            feed["processors_after_shared_adjustment"] = feed.pop("processors")[1:]
        feeds[tf] = feed
    return dict(manifest, additional_feeds=feeds)


def _expand_feed_recipes(document):
    """Expose complete recipes to callers of both backtest and load_run."""
    for feed in document.get("additional_feeds", {}).values():
        if "processors_after_shared_adjustment" in feed:
            feed["processors"] = [document["processors"][0], *feed.pop("processors_after_shared_adjustment")]
    return document


def save_run(root: Path, results: list[BacktestResult], manifest: dict) -> ResearchRun:
    if not results:
        raise ResearchError("Cannot save an empty backtest run.")
    # Validate the ranking before publishing any artifacts. Custom account
    # implementations may omit the equity needed to compare strategies.
    comparison = compare_results(results)
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    run_id = uuid4().hex
    final = _run_path(root, run_id)
    staging = root / (".staging-" + run_id)
    created_at = datetime.now(UTC).isoformat()
    document = json.loads(_json(_pack_feed_recipes(manifest)))
    document.update({"format_version": 1, "run_id": run_id, "created_at": created_at})
    entries = []
    staging.mkdir()
    try:
        for index, result in enumerate(results):
            entry = {"symbol": result.symbol, "strategy_spec": result.strategy_spec,
                     "settings": result.settings.to_dict(), "metrics": result.metrics,
                     "metadata": result.metadata, "files": {}}
            for name in _REQUIRED_TABLES + _OPTIONAL_TABLES:
                frame = getattr(result, name)
                if name in _OPTIONAL_TABLES and frame.width == 0:
                    continue
                path = staging / f"{index}-{name}.parquet"
                frame.write_parquet(path)
                if not pl.read_parquet(path).equals(frame):
                    raise ResearchError("Research artifact changed during Parquet round trip.")
                _sync(path)
                entry["files"][name] = {"path": path.name, "sha256": _checksum(path)}
            entries.append(entry)
        document["results"] = entries
        manifest_path = staging / "manifest.json"
        manifest_path.write_text(_json(document), encoding="utf-8")
        _sync(manifest_path)
        checksum_path = staging / "manifest.sha256"
        checksum_path.write_text(_checksum(manifest_path), encoding="ascii")
        _sync(checksum_path)
        descriptor = os.open(staging, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        staging.rename(final)
        descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except BaseException:
        # Only our uncommitted, uniquely named directory can be removed.
        if staging.exists():
            shutil.rmtree(staging)
        raise
    return ResearchRun(run_id, created_at, tuple(results), comparison, _expand_feed_recipes(document), final)


def _manifest_checksum(path: Path) -> str:
    manifest_path = path / "manifest.json"
    try:
        if manifest_path.is_symlink() or (path / "manifest.sha256").is_symlink():
            raise ResearchError("Manifest must not be a symbolic link.")
        digest = _stable_checksum(manifest_path, _file_id(manifest_path))
        if digest != (path / "manifest.sha256").read_text(encoding="ascii"):
            raise ResearchError(f"Research manifest checksum failed: {path.name}.")
        return digest
    except (OSError, ValueError) as exc:
        raise ResearchError(f"Cannot read research run {path.name}: {exc}") from exc


def _manifest(path: Path) -> dict:
    _manifest_checksum(path)
    try:
        manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
        if manifest["format_version"] != 1 or manifest["run_id"] != path.name:
            raise ResearchError("Unsupported or mismatched research manifest.")
        return _expand_feed_recipes(manifest)
    except (OSError, KeyError, ValueError) as exc:
        raise ResearchError(f"Cannot read research run {path.name}: {exc}") from exc


@dataclass(frozen=True, slots=True)
class _StoredTable:
    path: Path
    digest: str
    identity: tuple

    @classmethod
    def open(cls, directory, item, *, verified):
        artifact = directory / item["path"]
        if artifact.is_symlink() or artifact.resolve().parent != directory.resolve():
            raise ResearchError("Artifact path escapes its run directory.")
        if not artifact.is_file():
            raise ResearchError(f"Missing research artifact: {artifact.name}.")
        identity = _file_id(artifact)
        if not verified and _stable_checksum(artifact, identity) != item["sha256"]:
            raise ResearchError(f"Research artifact checksum failed: {artifact.name}.")
        return cls(artifact, item["sha256"], identity)

    def scan(self):
        # A browser session may hold a run for hours. Verify that even a
        # previously validated file has not been replaced before using it.
        if self.path.parent.is_symlink() or self.path.is_symlink() or not self.path.is_file():
            raise ResearchError(f"Research artifact changed since loading: {self.path.name}. Reopen the run.")
        identity = _file_id(self.path)
        if identity != self.identity and _stable_checksum(self.path, identity) != self.digest:
            raise ResearchError(f"Research artifact checksum changed since loading: {self.path.name}.")
        return pl.scan_parquet(self.path)


@lru_cache(maxsize=1024)
def _legacy_order_summary(orders: _StoredTable):
    """Cache only the compact summary, keyed by file identity and checksum."""
    return order_summary(orders.scan())


class _SavedResult(BacktestResult):
    """Expose the regular DataFrame API without retaining every table read."""

    __slots__ = ()

    def __getattribute__(self, name):
        value = super().__getattribute__(name)
        return value.scan().collect() if isinstance(value, _StoredTable) else value

    def scan_table(self, name):
        value = super().__getattribute__(name)
        return value.scan() if isinstance(value, _StoredTable) else value.lazy()

    def _order_summary(self):
        return deepcopy(_legacy_order_summary(super().__getattribute__("orders")))

    def __repr__(self):
        # Printing a run in a notebook should not read all its Parquet files.
        return f"BacktestResult(symbol={self.symbol!r}, strategy={strategy_name(self.strategy_spec)!r}, saved=True)"


def _open_run(path: Path, document: dict, *, verified=False) -> ResearchRun:
    """Rank account summaries. Only legacy results need a projected order scan."""
    results = []
    for entry in document["results"]:
        frames = {}
        for name in _REQUIRED_TABLES + _OPTIONAL_TABLES:
            if name in _OPTIONAL_TABLES and name not in entry["files"]:
                continue
            frames[name] = _StoredTable.open(path, entry["files"][name], verified=verified)
        settings = ExecutionSettings(**{
            key: value if key == "fractional_shares" else Decimal(value)
            for key, value in entry["settings"].items()
        })
        results.append(_SavedResult(symbol=entry["symbol"], strategy_spec=entry["strategy_spec"],
                                    settings=settings, metrics=entry["metrics"],
                                    metadata=entry["metadata"], **frames))
    return ResearchRun(document["run_id"], document["created_at"], tuple(results), compare_results(results),
                       document, path)


def load_run(root: Path, run_id: str) -> ResearchRun:
    path = _run_path(root, run_id)
    return _open_run(path, _manifest(path))


@lru_cache(maxsize=256)
def _summary(path: Path, digest: str) -> dict:
    """Retain the menu fields only, keyed by the verified manifest digest."""
    document = _manifest(path)
    return ({key: document[key] for key in ("run_id", "created_at", "timeframe", "start", "end")}
            | {"tickers": tuple(document["tickers"]),
               "strategy_names": tuple(item.get("metadata", {}).get("strategy_label")
                                       or strategy_name(item["strategy_spec"]) for item in document["results"])})


def list_runs(root: Path) -> list[dict]:
    if not root.exists():
        return []
    summaries = []
    for path in sorted(root.iterdir()):
        if not path.is_dir() or not re.fullmatch(r"[a-f0-9]{32}", path.name):
            continue
        path = _run_path(root, path.name)
        summary = _summary(path, _manifest_checksum(path))
        summaries.append(dict(summary, tickers=list(summary["tickers"]), strategy_names=list(summary["strategy_names"])))
    return sorted(summaries, key=lambda item: item["created_at"], reverse=True)


def comparison_identity(manifest: dict) -> dict:
    """Compare only identical market revisions, intervals and account rules."""
    keys = ("tickers", "provider", "timeframe", "layer", "start", "end",
            "instruments", "calendar_version", "price_basis", "return_basis", "account_mode",
            "execution_settings", "engine_sha256")
    result = {key: manifest[key] for key in keys}
    result["research_mode"] = manifest.get("research_mode", "strict")
    result["trading_period"] = manifest.get("trading_period", "regular")
    result["flow"] = manifest.get("flow", "strategy")
    if result["flow"] == "unified":
        result["mode"] = manifest["mode"]
        result["lookbacks"] = manifest["lookbacks"]
        result["alignment"] = manifest["alignment"]
        result["additional_feeds"] = manifest["additional_feeds"]
    if manifest.get("mode") == "portfolio":
        # Policies and factor configurations are the experiment variables. The
        # fill/funding assumptions must still agree for a fair comparison.
        result["factor_execution"] = manifest.get("factor_execution", {})
    if manifest.get("mode") == "batch":
        # Account order and filenames may change. Match the multiset of
        # per-strategy timing, sizing and funding assumptions across batches.
        fields = ("mode", "timeframe", "lookbacks", "alignment", "account_mode", "allocation_mode",
                  "factor_execution", "initial_available_holdings", "entry_percentage", "effective_starts")
        result["accounts"] = sorted(json.dumps({key: account.get(key) for key in fields}, sort_keys=True)
                                    for account in manifest["strategy_runs"])
    result["allocation_mode"] = manifest.get("allocation_mode", "per_entry")
    if result["allocation_mode"] == "holding_slots":
        result["initial_available_holdings"] = manifest["initial_available_holdings"]
    if result["allocation_mode"] == "fixed_tenth":
        result["entry_percentage"] = format(Decimal(str(manifest.get("entry_percentage", 10))).normalize(), "f")
    result["skip_initial_missing_bars"] = manifest.get("skip_initial_missing_bars", False)
    result["skip_problematic_tickers"] = manifest.get("skip_problematic_tickers", False)
    result["fill_isolated_intraday_bars"] = manifest.get("fill_isolated_intraday_bars", False)
    result["synthetic_bars"] = manifest.get("synthetic_bars", {})
    result["trade_valid_stretches"] = manifest.get("trade_valid_stretches", False)
    result["unavailable_bars"] = manifest.get("unavailable_bars", {})
    result["effective_starts"] = manifest.get("effective_starts", {})
    result["requested_tickers"] = manifest.get("requested_tickers", manifest["tickers"])
    result["skipped_tickers"] = manifest.get("skipped_tickers", {})
    result["pipeline_id"] = manifest.get("pipeline_id")
    result["pipeline_ids"] = manifest.get("pipeline_ids")
    result["processors"] = manifest.get("processors")
    result["parent_sources"] = {
        symbol: sorted((item["dataset_id"], item["checksum_sha256"]) for item in items)
        for symbol, items in manifest.get("parent_sources", {}).items()
    }
    result["lookback"] = manifest.get("lookback")
    result["packages"] = manifest.get("packages")
    result["sources"] = {symbol: sorted((item["dataset_id"], item["checksum_sha256"]) for item in items)
                         for symbol, items in manifest["sources"].items()}
    return result
