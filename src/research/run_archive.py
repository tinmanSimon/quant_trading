"""Portable, checksummed backtest results. Only the manifest and tables are authoritative."""

import csv
from hashlib import sha256
from io import StringIO
import json
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import BinaryIO
from zipfile import BadZipFile, ZIP_STORED, ZipFile

import polars as pl

from . import runs
from .backtesting.compare import strategy_name
from .backtesting.entry_audit import DECISION_SCHEMA, ENTRY_COUNTS, FULL_DECISION_SCHEMA, entry_summary
from .errors import ResearchError
from .runs import ResearchRun


_SUMMARY = "strategy_summary.csv"
_METADATA = {"manifest.json", "manifest.sha256", _SUMMARY}
_MAX_MANIFEST_BYTES = 1 << 30  # The JSON document, unlike the ledgers, is decoded in memory.
_ARCHIVE_ERRORS = (OSError, BadZipFile, EOFError, KeyError, ValueError, TypeError, IndexError,
                   AttributeError, ArithmeticError, RuntimeError, pl.exceptions.PolarsError)


def _csv_cell(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        # Keep signed exact amounts intact, but prevent spreadsheet formulas
        # in custom strategy labels, metric names and other free text.
        if not re.fullmatch(r"[+-](?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", value):
            return "'" + value
    return value


def _entry_column(field, existing):
    """Keep user metrics under their original names in mixed comparisons."""
    name = f"entry_{field}"
    if name not in existing:
        return name
    name = f"entry_summary_{field}"
    suffix = 2
    while name in existing:
        name = f"entry_summary_{field}_{suffix}"
        suffix += 1
    return name


def summary_csv(run: ResearchRun) -> bytes:
    """Keep the dashboard ranking first, followed by every metric and the strategy configuration."""
    data = run.comparison
    details = run.manifest.get("strategy_runs")
    indices = data["result_index"].to_list() if "result_index" in data.columns else range(data.height)
    accounts = [details[i] for i in indices] if details else [run.manifest] * data.height
    columns = [
        pl.Series("timeframe", [account.get("timeframe") for account in accounts]),
        pl.lit(run.manifest.get("report_mode", "full")).alias("report_mode"),
        pl.Series("stale_positions", [len(account.get("stale_positions", {})) for account in accounts]),
        pl.lit(run.run_id).alias("run_id"),
        *(pl.lit(run.manifest.get(key)).alias(key) for key in ("start", "end")),
    ]
    summaries = [entry_summary(run.results[i].metadata) for i in indices]
    if any(summaries):
        existing = set(data.columns)
        for field in ENTRY_COUNTS:
            columns.append(pl.Series(_entry_column(field, existing), [s[field] if s else None for s in summaries]))
        columns.append(pl.Series(_entry_column("skip_reasons", existing), [
            json.dumps(s["skip_reasons"], sort_keys=True) if s else None for s in summaries]))
    for metric in ("total_return", "max_drawdown", "order_rejection_rate",
                   "entry_rejection_rate", "exit_rejection_rate"):
        if metric in data.columns:
            columns.append((100 * pl.col(metric)).alias(metric + "_pct"))
    data = data.with_columns(columns)
    first = ("rank", "strategy", "timeframe", "total_pnl", "total_return_pct", "final_equity",
             "max_drawdown_pct", "trade_count", "order_count", "rejected_order_count",
             "order_rejection_rate_pct", "entry_rejection_rate_pct", "exit_rejection_rate_pct",
             "total_fees", "stale_positions")
    data = data.select(*[key for key in first if key in data.columns], pl.exclude(first))
    # Custom account metrics can include lists or nested objects.
    output = StringIO()
    writer = csv.writer(output)
    writer.writerow(map(_csv_cell, data.columns))
    for row in data.iter_rows():
        writer.writerow(map(_csv_cell, row))
    return output.getvalue().encode("utf-8")


def _tables(document):
    """Derive every filename from its table and result index, never an archive path."""
    if (document["format_version"] != 1 or not document["results"]
            or not isinstance(document["results"], list)
            or not isinstance(document["tickers"], list)
            or not all(isinstance(t, str) for t in document["tickers"])
            or not all(isinstance(document[k], str) for k in ("created_at", "timeframe", "start", "end"))):
        raise ResearchError("Invalid or unsupported run manifest.")
    if "strategy_runs" in document:
        details = document["strategy_runs"]
        if (not isinstance(details, list) or len(details) != len(document["results"])
                or not all(isinstance(item["timeframe"], str) for item in details)):
            raise ResearchError("Invalid strategy details in research archive.")
    tables = {}
    for index, result in enumerate(document["results"]):
        if (not isinstance(result["metadata"], dict) or not isinstance(result["symbol"], str)
                or not isinstance(strategy_name(result["strategy_spec"]), str)):
            raise ResearchError("Invalid account metadata in research archive.")
        files = result["files"]
        if not set(runs._REQUIRED_TABLES) <= files.keys() <= set(runs._REQUIRED_TABLES + runs._OPTIONAL_TABLES):
            raise ResearchError("Invalid or missing result tables.")
        for key, info in files.items():
            filename = f"{index}-{key}.parquet"
            if info["path"] != filename:
                raise ResearchError(f"Invalid artifact path for {filename}.")
            if not isinstance(info["sha256"], str) or not re.fullmatch("[0-9a-f]{64}", info["sha256"]):
                raise ResearchError(f"Invalid artifact checksum for {filename}.")
            tables[filename] = info["sha256"]
    return tables


def _check_table(path):
    schema = pl.read_parquet_schema(path)
    if path.name.endswith("-equity.parquet") and not {"valuation_time", "equity"} <= schema.keys():
        raise ResearchError("Missing equity or valuation time in research archive.")
    if (path.name.endswith("-orders.parquet") and "signal_evidence" in schema
            and not {"symbol", "side", "timestamp"} <= schema.keys()):
        raise ResearchError("Invalid order evidence in research archive.")
    if path.name.endswith("-entry_decisions.parquet"):
        expected = FULL_DECISION_SCHEMA if "alpha_values" in schema else DECISION_SCHEMA
        if any(schema.get(name) != dtype for name, dtype in expected.items()):
            raise ResearchError("Invalid entry decisions in research archive.")


def _copy(source, target, name, expected):
    """Verify the exact bytes copied, including when reopening an existing run."""
    digest = sha256()
    for block in iter(lambda: source.read(1024 * 1024), b""):
        if target is not None:
            target.write(block)
        digest.update(block)
    if expected is not None and digest.hexdigest() != expected:
        raise ResearchError(f"Research archive checksum failed for {name}.")


def export_run(root: Path, run_id: str, destination: Path) -> Path:
    """Publish a complete ZIP64 snapshot without replacing any existing file."""
    destination = Path(destination)
    try:
        if destination.exists() or destination.is_symlink():
            raise ResearchError(f"Archive destination already exists: {destination}.")
        path = runs._run_path(Path(root), run_id)
        if (path / "manifest.json").stat().st_size > _MAX_MANIFEST_BYTES:
            raise ResearchError("Research manifest exceeds the 1 GiB archive metadata limit.")
        digest = runs._manifest_checksum(path)
        document = runs._manifest(path)
        tables = _tables(document)
        # _copy checks every table while writing, avoiding a separate multi-GB pass.
        run = runs._open_run(path, document, verified=True)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=destination.parent) as temp:
            with ZipFile(temp, "w", allowZip64=True) as archive:
                archive.writestr("manifest.sha256", digest)
                archive.writestr(_SUMMARY, summary_csv(run))
                for name, checksum in {"manifest.json": digest, **tables}.items():
                    with (path / name).open("rb") as source, archive.open(name, "w", force_zip64=True) as target:
                        _copy(source, target, name, checksum)
                    if name in tables:
                        _check_table(path / name)
            temp.flush()
            os.fsync(temp.fileno())
            os.link(temp.name, destination)
        return destination
    except _ARCHIVE_ERRORS as exc:
        raise ResearchError(f"Cannot export research run: {exc}") from exc


def _validate_members(archive):
    # Parquet already uses compression. Requiring stored members prevents
    # compressed input from expanding beyond the size of the archive on disk.
    names = set()
    for item in archive.infolist():
        if (item.filename in names or item.orig_filename != item.filename
                or stat.S_IFMT(item.external_attr >> 16) not in (0, stat.S_IFREG)
                or item.flag_bits & 1 or item.compress_type != ZIP_STORED
                or item.file_size != item.compress_size):
            raise ResearchError("Duplicate or unsupported research archive entry.")
        names.add(item.filename)
    if not _METADATA <= names or archive.getinfo("manifest.sha256").file_size != 64:
        raise ResearchError("Missing or invalid research archive metadata.")
    if archive.getinfo("manifest.json").file_size > _MAX_MANIFEST_BYTES:
        raise ResearchError("Research manifest exceeds the 1 GiB archive metadata limit.")
    return names


def _restore(archive, name, digest, directory):
    with archive.open(name) as source:
        if directory is None:
            _copy(source, None, name, digest)
            return
        with (directory / name).open("xb") as target:
            _copy(source, target, name, digest)
            target.flush()
            os.fsync(target.fileno())


def import_run(root: Path, archive: Path | BinaryIO) -> ResearchRun:
    """Verify the whole archive before publishing. Identical runs can be reopened in place."""
    try:
        root = Path(root).resolve()
        root.mkdir(parents=True, exist_ok=True)
        with ZipFile(archive) as source, TemporaryDirectory(dir=root, prefix=".import-") as temp:
            names = _validate_members(source)
            staging = Path(temp) / "run"
            staging.mkdir(mode=0o700)
            digest = source.read("manifest.sha256").decode("ascii")
            _restore(source, "manifest.json", digest, staging)
            with (staging / "manifest.json").open(encoding="utf-8") as file:
                document = runs._expand_feed_recipes(json.load(file))
            final = runs._run_path(root, document["run_id"])
            tables = _tables(document)
            if names != _METADATA | tables.keys():
                raise ResearchError("Research archive has missing or unexpected entries.")
            existing = final.exists()
            if existing and runs._manifest_checksum(final) != digest:
                raise ResearchError("A different run with this ID already exists. Nothing was replaced.")
            # Read the CSV for ZIP integrity only. Opening a run never depends
            # on parsing spreadsheet values or the current CSV presentation.
            _restore(source, _SUMMARY, None, None)
            for name, checksum in tables.items():
                _restore(source, name, checksum, None if existing else staging)
                if not existing:
                    _check_table(staging / name)
            if existing:
                return runs._open_run(final, document)
            checksum_path = staging / "manifest.sha256"
            checksum_path.write_text(digest, encoding="ascii")
            runs._sync(checksum_path)
            # Validate settings, required account fields and rankings before
            # the directory can appear in the saved runs list.
            runs._open_run(staging, document, verified=True)
            staging.rename(final)
            return runs._open_run(final, document, verified=True)
    except _ARCHIVE_ERRORS as exc:
        raise ResearchError(f"Cannot import research archive: {exc}") from exc
