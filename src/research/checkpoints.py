"""Private, restartable account artifacts and atomic publication of a complete run."""

from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
from tempfile import mkdtemp
from time import perf_counter
from uuid import uuid4

import cloudpickle
import polars as pl

from . import runs
from .backtesting.streaming import stream_tables
from .errors import ResearchError


def _sync_dir(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_document(path, document):
    # Large data lineages can dwarf the actual summary. Avoid a second
    # serialized copy in memory, even while the run is being finalized.
    with path.open("x", encoding="utf-8") as file:
        json.dump(document, file, sort_keys=True, allow_nan=False, separators=(",", ":"))
        file.flush()
        os.fsync(file.fileno())
    checksum = path.with_suffix(".sha256")
    checksum.write_text(runs._checksum(path), encoding="ascii")
    runs._sync(checksum)


def resume_key(manifest, plans, options, *, as_of, share_alphas, share_signals=True):
    """Fingerprint the freshly validated inputs, excluding scheduling decisions."""
    # An implicit validation timestamp changes on each retry. The exact bar
    # range, data revisions, pipeline recipes and coverage are all pinned.
    pinned = dict(runs._pack_feed_recipes(manifest))
    if as_of is None:
        pinned.pop("as_of", None)
    request = dict(manifest=pinned, allocation_mode=options["allocation_mode"],
                   entry_percentage=str(options["entry_percentage"]),
                   initial_available_holdings=options["initial_available_holdings"],
                   share_alphas=share_alphas, share_signals=share_signals, profile=options.get("profile", False))
    digest = sha256()
    # File programs already include source hashes and dependency declarations.
    # Programmatic hooks can have different implementations under one spec.
    try:
        for plan in plans:
            if plan.spec["name"] != "file_strategy":
                digest.update(sha256(cloudpickle.dumps(plan.worker)).digest())
        if options["portfolio_registry"] is not None:
            digest.update(sha256(cloudpickle.dumps(options["portfolio_registry"])).digest())
    except Exception:
        # A non-transferable callback cannot safely identify a future run.
        return None
    encoder = json.JSONEncoder(sort_keys=True, allow_nan=False, separators=(",", ":"))
    for piece in encoder.iterencode(request):
        digest.update(piece.encode())
    return digest.hexdigest()


@contextmanager
def workspace(root, key):
    """One writer per identical request. A process death releases its lock."""
    root = root.resolve()
    root.mkdir(exist_ok=True, parents=True)
    path = root / (".backtest-" + (key or uuid4().hex))
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink():
        raise ResearchError("Backtest checkpoint directory cannot be a symbolic link.")
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ResearchError("An identical backtest is already running in this results directory.") from exc
        # A worker killed in mid-write never creates an account directory.
        for partial in path.glob(".writing-*"):
            if partial.is_dir() and not partial.is_symlink():
                shutil.rmtree(partial)
            elif partial.name == ".writing-alphas":
                partial.unlink()
        finished = False
        try:
            yield path
            finished = True
        except (ResearchError, OSError) as exc:
            completed = sum(1 for _ in path.glob("account-*/account.json")) if key else 0
            if completed:
                hint = (f" {completed} completed strategies have checkpoints. "
                        "Rerun the same comparison to resume after validation.")
                raise ResearchError(f"{exc}{hint}") from exc
            if isinstance(exc, OSError):
                raise ResearchError(f"Cannot write backtest files in {root}. {exc}") from exc
            raise
        finally:
            if finished or key is None or not any(path.glob("account-*")):
                shutil.rmtree(path, ignore_errors=True)
    finally:
        os.close(descriptor)


@contextmanager
def account_writer(work, index, *, stream):
    """Write all files beside their final destination on the same filesystem."""
    directory = Path(mkdtemp(prefix=f".writing-{index}-", dir=work))
    try:
        with (stream_tables(directory, index) if stream else nullcontext(set())) as written:
            yield directory, written
    except BaseException:
        shutil.rmtree(directory, ignore_errors=True)
        raise


def finish_account(directory, index, written, result, details, hits=0, misses=0, *, signal_hits=0, signal_misses=0):
    """Commit after the engine has closed and verified the streamed row groups."""
    started = perf_counter()
    entry = dict(symbol=result.symbol, strategy_spec=result.strategy_spec,
                 settings=result.settings.to_dict(), metrics=result.metrics,
                 metadata=result.metadata, files={})
    identities = {}
    for name in runs._REQUIRED_TABLES + runs._OPTIONAL_TABLES:
        path = directory / f"{index}-{name}.parquet"
        if name not in written:
            frame = getattr(result, name)
            if name in runs._OPTIONAL_TABLES and frame.width == 0:
                continue
            frame.write_parquet(path)
            if not pl.read_parquet(path).equals(frame):
                raise ResearchError(f"{name} changed during Parquet round trip.")
        runs._sync(path)
        identities[name] = runs._file_id(path)
        entry["files"][name] = dict(path=path.name, sha256=runs._stable_checksum(path, identities[name]))
    work = directory.parent
    if "account_profile" in details:
        details["account_profile"]["seconds"]["save_tables"] = perf_counter() - started
    _write_document(directory / "account.json", dict(request=work.name, index=index,
                    entry=entry, details=details, identities=identities, hits=hits, misses=misses,
                    signal_hits=signal_hits, signal_misses=signal_misses))
    _sync_dir(directory)
    directory.rename(work / f"account-{index}")
    _sync_dir(work)


def _read_account(work, index, *, verify_files):
    directory = work / f"account-{index}"
    record, checksum = directory / "account.json", directory / "account.sha256"
    if (directory.is_symlink() or record.is_symlink() or checksum.is_symlink()
            or runs._checksum(record) != checksum.read_text(encoding="ascii")):
        raise ResearchError("Invalid account checkpoint.")
    item = json.loads(record.read_bytes())
    if item["request"] != work.name or item["index"] != index:
        raise ResearchError("Account checkpoint does not match the request.")
    files = item["entry"]["files"]
    if not set(runs._REQUIRED_TABLES) <= files.keys() <= set(runs._REQUIRED_TABLES + runs._OPTIONAL_TABLES):
        raise ResearchError("Invalid checkpoint tables.")
    for name, info in files.items():
        artifact = directory / f"{index}-{name}.parquet"
        if info["path"] != artifact.name or artifact.is_symlink() or not artifact.is_file():
            raise ResearchError(f"Invalid checkpoint file {artifact.name}.")
        # A long-running comparison can leave the first account on disk for
        # hours. Check again if it changed before publication.
        identity = runs._file_id(artifact)
        if verify_files or tuple(item["identities"][name]) != identity:
            if runs._stable_checksum(artifact, identity) != info["sha256"]:
                raise ResearchError(f"Checkpoint checksum failed for {artifact.name}.")
    return item


def completed_accounts(work, total):
    """Verify each reusable checkpoint independently. Never trust a partial table."""
    ready = set()
    for i in range(total):
        directory = work / f"account-{i}"
        if directory.is_symlink():
            raise ResearchError("Account checkpoint cannot be a symbolic link.")
        if directory.is_dir():
            try:
                _read_account(work, i, verify_files=True)
            except (ValueError, KeyError, TypeError, OSError, ResearchError):
                # The private checkpoint is unusable. Recompute just this slot.
                shutil.rmtree(directory)
            else:
                ready.add(i)
    return ready


def publish(work, manifest, *, stats=None):
    """Link completed ledgers into one checksummed run without rereading tables."""
    root = work.parent
    run_id = uuid4().hex
    final = runs._run_path(root, run_id)
    staging = work / (".writing-publish-" + run_id)
    staging.mkdir(mode=0o700)
    document = dict(manifest, format_version=1, run_id=run_id, created_at=datetime.now(UTC).isoformat(),
                    results=[])
    if stats is not None:
        document.update(mode="batch", account_mode="independent_strategy_accounts",
                        allocation_mode="per_strategy", strategy_runs=[], batch_execution=stats)
    try:
        for i in range(len(manifest["strategies"])):
            item = _read_account(work, i, verify_files=False)
            entry, details = item["entry"], item["details"]
            for info in entry["files"].values():
                os.link(work / f"account-{i}" / info["path"], staging / info["path"])
            document["results"].append(entry)
            if stats is not None:
                document["strategy_runs"].append(details)
                stats["alpha_hits"] += item["hits"]
                stats["alpha_misses"] += item["misses"]
                if stats.get("shared_signals"):
                    stats["signal_hits"] += item["signal_hits"]
                    stats["signal_misses"] += item["signal_misses"]
            else:
                document["warnings"] = [*manifest["warnings"], *details.pop("warnings")]
                document.update(details)
        # Custom strategies can omit required ranking fields. Check them
        # before making a directory visible to list_runs().
        runs._open_run(staging, document, verified=True)
        _write_document(staging / "manifest.json", runs._pack_feed_recipes(document))
        _sync_dir(staging)
        staging.rename(final)
        _sync_dir(root)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return final, document
