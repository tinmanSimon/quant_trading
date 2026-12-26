"""Immutable raw and processed Parquet storage with transactional catalog publication."""

from contextlib import contextmanager
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import file_digest
from itertools import batched, chain
import os
from pathlib import Path
from threading import local
from uuid import uuid4

import duckdb
import polars as pl

from ..exceptions import (
    ConfirmationRequiredError, DataAlreadyExistsError, DataIntegrityError,
    DatasetNotFoundError, InvalidDataRequestError, OverlappingDataError, RequestDataMismatchError,
    StorageError, StorageWriteError,
)
from ..models import DataQuery, DataRequest
from ..schemas import OHLCV_SCHEMA, validate_ohlcv
from ..processing.contracts import DataContract
from ..quality import FetchQuality, FetchResult, merge_quality
from . import catalog
from .deletion import DeletionPlan, DeletionReport
from .layout import contained_files, contained_path, relative_path
from .locking import store_lock
from .models import DatasetRef, StoredDataset
from .recipes import compact_metadata, recipe_session, validate_recipe
from .validation_cache import ValidationCache, source_fingerprint


class LocalDataStore:
    """A local POSIX store. All catalog operations hold one cross-process lock.

    Immutable files are flushed before publication; the DuckDB commit is the
    visibility boundary. Recovery finishes committed deletion cleanup before
    quarantining abandoned writes. Reads by ID include surviving history.
    """

    def __init__(self, data_dir: str | Path, *, lock_timeout: float = 10) -> None:
        self.data_dir = Path(data_dir).resolve()
        if self.data_dir.exists() and not self.data_dir.is_dir():
            raise StorageError(f"data_dir must be a directory: {self.data_dir}")
        self.lock_timeout = lock_timeout
        self._read_sessions = local()
        self._processing_sessions = local()
        self.validation_cache = ValidationCache(self.data_dir)
        self._validation_version = source_fingerprint((
            Path(__file__), Path(__file__).with_name("models.py"),
            Path(__file__).parents[1] / "models.py",
            Path(__file__).parents[1] / "schemas" / "ohlcv.py",
        )) + ":polars=" + pl.__version__

    @property
    def catalog_path(self) -> Path:
        return contained_path(self.data_dir, "metadata/catalog.duckdb")

    @contextmanager
    def read_session(self):
        """Reuse catalog setup and the read lock for a bounded group of reads.

        Sessions are thread-local; another thread or store instance still takes
        its own lock. Writes are prohibited inside this read-only context.
        """
        if getattr(self._read_sessions, "active", False):
            yield self
            return
        with self._session(create=False) as connection:
            self._read_sessions.active = True
            self._read_sessions.connection = connection
            try:
                with self.validation_cache.session():
                    yield self
            finally:
                # Never reuse metadata beyond the lock that selected it.
                self._read_sessions.revisions = None
                self._read_sessions.selection = None
                self._read_sessions.verified = None
                self._read_sessions.active = False
                self._read_sessions.connection = None

    @contextmanager
    def _processing_session(self):
        """Amortize DuckDB setup over a short group of independent ticker commits."""
        if getattr(self._read_sessions, "active", False):
            raise StorageError("Writes are not permitted inside a read session.")
        if getattr(self._processing_sessions, "connection", None) is not None:
            yield
            return
        with self._session(create=False) as connection:
            self._processing_sessions.connection = connection
            try:
                with self.validation_cache.session():
                    yield
            finally:
                self._processing_sessions.connection = None

    @contextmanager
    def _session(self, *, create: bool = True):
        if getattr(self._read_sessions, "active", False):
            if create:
                raise StorageError("Writes are not permitted inside a read session.")
            yield self._read_sessions.connection
            return
        processing = getattr(self._processing_sessions, "connection", None)
        if processing is not None:
            yield processing
            return
        try:
            with store_lock(self.data_dir, self.lock_timeout):
                if not self.catalog_path.exists():
                    # An absent catalog is not proof of an empty store. Check
                    # under the same lock as initialization to avoid a race.
                    has_data = any(
                        path.is_file()
                        for folder in ("raw", "processed")
                        for path in contained_path(self.data_dir, folder).rglob("*")
                    )
                    if has_data or self.catalog_path.with_suffix(".duckdb.wal").exists():
                        raise DataIntegrityError(
                            "The catalog is missing but stored data or a journal remains; "
                            "restore metadata/catalog.duckdb from backup before proceeding."
                        )
                    if not create:
                        yield None
                        return
                with catalog.connect(self.catalog_path) as connection:
                    yield connection
        except duckdb.Error as error:
            raise StorageError(f"Catalog operation failed: {error}") from error

    def write_raw(
        self, request: DataRequest, frame: pl.DataFrame, *, quality: FetchQuality | None = None,
    ) -> StoredDataset:
        canonical = _validate_batch(request, frame)
        with self._session() as connection:
            return self._write(connection, request, canonical, layer="raw", quality=quality)

    def write_processed(
        self, parent_id: str | Sequence[str], frame: pl.DataFrame, *, pipeline_id: str,
        processors_json: str, output_contract: DataContract | None = None,
    ) -> StoredDataset:
        with self._session() as connection:
            parents = self._raw_parents(connection, parent_id)
            parent_ids = tuple(item.dataset_id for item in parents)
            parent = parents[0]
            if not pipeline_id or processors_json == "[]":
                raise RequestDataMismatchError("Processed storage requires a nonempty processor pipeline.")
            processors_json = validate_recipe(pipeline_id, processors_json)
            contract = parent.contract if output_contract is None else output_contract
            if not isinstance(contract, DataContract):
                raise RequestDataMismatchError("Processed output requires a DataContract.")
            canonical = contract.validate(frame)
            first, last = _bounds(canonical)
            # Source requests stay available through parent_ids. A processed
            # request describes the output, including labels outside intraday
            # request bounds (e.g. midnight for a session opening at 14:30).
            request = replace(parent.request, dataset=contract.dataset, timeframe=contract.timeframe,
                              start=first, end=last + timedelta(milliseconds=1))
            canonical = _validate_batch(request, canonical)
            for item in parents:
                self._read_verified(item)
            # Every ticker in a batch can share a large, frozen action recipe.
            # Only outputs for this instrument can have the same raw parents.
            for existing in catalog.select(connection, DataQuery(
                    layer="processed", provider=request.provider, symbol=request.symbol, pipeline_id=pipeline_id)):
                if set(existing.parent_ids) == set(parent_ids):
                    raise DataAlreadyExistsError(
                        f"Inputs {parent_ids} already processed by {pipeline_id}: {existing.dataset_id}"
                    )
            return self._write(connection, request, canonical, layer="processed",
                               pipeline_id=pipeline_id, processors_json=processors_json,
                               parent_ids=parent_ids, quality=merge_quality([item.quality for item in parents]),
                               output_contract=contract)

    def _raw_parents(self, connection, raw_ids: str | Sequence[str]) -> list[StoredDataset]:
        if isinstance(raw_ids, str):
            raw_ids = [raw_ids]
        if not isinstance(raw_ids, Sequence) or isinstance(raw_ids, bytes):
            raise RequestDataMismatchError("Supply an ordered sequence of raw dataset IDs.")
        if not raw_ids or any(not isinstance(key, str) or not key for key in raw_ids):
            raise RequestDataMismatchError("At least one nonempty raw dataset ID is required.")
        if len(set(raw_ids)) != len(raw_ids):
            raise RequestDataMismatchError("Raw input IDs must be distinct.")
        items = [catalog.get(connection, key) for key in raw_ids]
        if any(not item.active or item.layer != "raw" for item in items):
            raise RequestDataMismatchError("Processing requires active raw input revisions.")
        if len({_identity(item.request) for item in items}) != 1:
            raise RequestDataMismatchError("Raw inputs must share dataset, provider, symbol and timeframe.")
        if len({item.contract for item in items}) != 1:
            raise RequestDataMismatchError("Raw inputs must share the same price adjustment contract.")
        return sorted(items, key=lambda item: (item.first_timestamp, item.dataset_id))

    def read_raw_inputs(self, raw_ids: str | Sequence[str]) -> tuple[list[StoredDataset], pl.DataFrame]:
        """Load compatible active raw batches in timestamp order under one lock.

        Publication rechecks that every parent is still active after processing.
        """
        with self._session(create=False) as connection:
            if connection is None:
                raise DatasetNotFoundError("No raw datasets were found.")
            parents = self._raw_parents(connection, raw_ids)
            frame = pl.concat([self._read_verified(item) for item in parents]).sort("symbol", "timestamp")
            return parents, validate_ohlcv(frame)

    def replace_raw(
        self, dataset_id: str, frame: pl.DataFrame, *, confirm: str,
        quality: FetchQuality | None = None,
    ) -> StoredDataset:
        if confirm != dataset_id:
            raise ConfirmationRequiredError("confirm must equal the exact dataset ID being replaced.")
        with self._session() as connection:
            old = catalog.get(connection, dataset_id)
            if old.layer != "raw" or not old.active:
                raise RequestDataMismatchError("Replacement requires an active raw dataset.")
            canonical = _validate_batch(old.request, frame)
            if _bounds(canonical) != (old.first_timestamp, old.last_timestamp):
                raise RequestDataMismatchError("Replacement must cover the entire target's first/last bar range.")
            return self._write(connection, old.request, canonical, layer="raw", supersedes=(dataset_id,),
                               quality=quality)

    def refresh_raw(
        self, request: DataRequest, frame: pl.DataFrame, *, supersedes: Sequence[str],
        quality: FetchQuality | None = None,
    ) -> StoredDataset:
        """Publish a fetched range over exact active raw revisions atomically.

        Vendor responses may revise prices or add bars, but must retain every
        stored bar key from the selected revisions. Targets are checked again
        under the publication lock, so a fetch planned against stale catalog
        state cannot replace newer revisions. Originals remain readable history.
        """
        if (not isinstance(supersedes, Sequence) or isinstance(supersedes, (str, bytes))
                or not supersedes
                or any(not isinstance(key, str) or not key for key in supersedes)):
            raise RequestDataMismatchError("Refresh requires a nonempty sequence of raw dataset IDs.")
        target_ids = tuple(supersedes)
        if len(set(target_ids)) != len(target_ids):
            raise RequestDataMismatchError("Refresh target IDs must be distinct.")
        canonical = _validate_batch(request, frame)
        with self._session() as connection:
            targets = [catalog.get(connection, key) for key in target_ids]
            if any(not item.active or item.layer != "raw" for item in targets):
                raise RequestDataMismatchError("Refresh requires active raw target revisions.")
            if any(_identity(item.request) != _identity(request)
                   or item.request.price_adjustment != request.price_adjustment for item in targets):
                raise RequestDataMismatchError(
                    "Refresh targets must match the request's dataset, provider, symbol, "
                    "timeframe and price adjustment."
                )
            incoming_keys = canonical.select("symbol", "timestamp")
            for item in targets:
                original_keys = self._read_verified(item).select("symbol", "timestamp")
                missing = original_keys.join(incoming_keys, on=["symbol", "timestamp"], how="anti")
                if missing.height:
                    raise RequestDataMismatchError(
                        f"Refresh response omits {missing.height} existing bar(s) from dataset "
                        f"{item.dataset_id}; existing data was preserved."
                    )
            return self._write(connection, request, canonical, layer="raw",
                               supersedes=target_ids, quality=quality)

    def merge_raw(
        self, request: DataRequest, fetched: Sequence[tuple[DataRequest, FetchResult]], *,
        supersedes: Sequence[str] = (),
    ) -> StoredDataset:
        """Atomically combine exact old revisions with fetched missing ranges.

        Existing bars are copied unchanged from verified files. Each nonempty
        response must fit its own disjoint gap request; requests cannot repair
        holes inside a stored first-to-last span. All chunks publish together,
        retaining originals as history and retiring their processed derivatives.
        """
        if not isinstance(request, DataRequest):
            raise RequestDataMismatchError("A validated DataRequest is required.")
        if (not isinstance(supersedes, Sequence) or isinstance(supersedes, (str, bytes))
                or any(not isinstance(key, str) or not key for key in supersedes)):
            raise RequestDataMismatchError("Merge targets must be a sequence of raw dataset IDs.")
        target_ids = tuple(supersedes)
        if len(set(target_ids)) != len(target_ids):
            raise RequestDataMismatchError("Merge target IDs must be distinct.")
        if (not isinstance(fetched, Sequence) or isinstance(fetched, (str, bytes)) or not fetched):
            raise RequestDataMismatchError("Merge requires at least one fetched missing range.")
        chunks = []
        for pair in fetched:
            if (not isinstance(pair, Sequence) or isinstance(pair, (str, bytes)) or len(pair) != 2
                    or not isinstance(pair[0], DataRequest) or not isinstance(pair[1], FetchResult)):
                raise RequestDataMismatchError("Each fetched range must contain a DataRequest and FetchResult.")
            gap, result = pair
            if (_identity(gap) != _identity(request)
                    or gap.price_adjustment != request.price_adjustment):
                raise RequestDataMismatchError("Fetched missing ranges must match the full request's identity.")
            if gap.start < request.start or gap.end > request.end:
                raise RequestDataMismatchError("Fetched missing ranges must lie inside the full request.")
            chunks.append((gap, _validate_batch(gap, result.frame), result.quality))
        chunks.sort(key=lambda chunk: (chunk[0].start, chunk[0].end))
        if any(left[0].end > right[0].start for left, right in zip(chunks, chunks[1:])):
            raise RequestDataMismatchError("Fetched missing-range requests must be disjoint.")
        with self._session() as connection:
            targets = [catalog.get(connection, key) for key in target_ids]
            if any(not item.active or item.layer != "raw" for item in targets):
                raise RequestDataMismatchError("Merge requires active raw target revisions.")
            if any(_identity(item.request) != _identity(request)
                   or item.request.price_adjustment != request.price_adjustment for item in targets):
                raise RequestDataMismatchError("Merge targets must match the full request's identity.")
            for gap, _, _ in chunks:
                conflicts = [item.dataset_id for item in targets
                             if gap.start <= item.last_timestamp and gap.end > item.first_timestamp]
                if conflicts:
                    raise RequestDataMismatchError(
                        "Fetched missing-range requests overlap stored coverage: " + ", ".join(conflicts)
                    )
            original_frames = [self._read_verified(item) for item in targets]
            combined = pl.concat(original_frames + [frame for _, frame, _ in chunks]).sort("symbol", "timestamp")
            canonical = _validate_batch(request, combined)
            quality = merge_quality([item.quality for item in targets] + [quality for _, _, quality in chunks])
            return self._write(connection, request, canonical, layer="raw",
                               supersedes=target_ids, quality=quality)

    def compact_raw(self, dataset_ids: list[str], *, confirm: list[str]) -> StoredDataset:
        """Merge whole batches; keep old revisions and retire their derivatives."""
        if len(set(dataset_ids)) < 2 or len(dataset_ids) != len(set(dataset_ids)):
            raise RequestDataMismatchError("Compaction needs at least two distinct dataset IDs.")
        if sorted(confirm) != sorted(dataset_ids):
            raise ConfirmationRequiredError("Confirm every exact dataset ID to compact.")
        with self._session() as connection:
            items = [catalog.get(connection, key) for key in dataset_ids]
            if any(not item.active or item.layer != "raw" for item in items):
                raise RequestDataMismatchError("Compaction requires active raw datasets.")
            if len({_identity(item.request) for item in items}) != 1:
                raise RequestDataMismatchError("Compaction inputs must share provider, symbol and timeframe.")
            request = replace(items[0].request,
                              start=min(item.request.start for item in items),
                              end=max(item.request.end for item in items))
            frame = pl.concat([self._read_verified(item) for item in items]).sort("symbol", "timestamp")
            return self._write(connection, request, _validate_batch(request, frame),
                               layer="raw", supersedes=tuple(dataset_ids),
                               quality=merge_quality([item.quality for item in items]))

    def _write(self, connection, request, frame, *, layer, pipeline_id="",
               processors_json="[]", parent_ids=(), supersedes=(), quality=None,
               output_contract=None) -> StoredDataset:
        contract = DataContract.from_request(request) if output_contract is None else output_contract
        if quality is None:
            quality = FetchQuality()
        if not isinstance(quality, FetchQuality):
            raise RequestDataMismatchError("quality must be a FetchQuality report.")
        first, last = _bounds(frame)
        existing = catalog.select(connection, DataQuery(
            layer=layer, provider=request.provider, symbol=request.symbol,
            timeframe=request.timeframe, pipeline_id=pipeline_id or None,
        ))
        conflicts = [item.dataset_id for item in existing
                     if item.dataset_id not in supersedes
                     and item.first_timestamp <= last and item.last_timestamp >= first]
        if conflicts:
            raise OverlappingDataError(f"Incoming data overlaps active datasets: {', '.join(conflicts)}")

        key = uuid4().hex
        relative = relative_path(request, layer, key, first.year)
        final = contained_path(self.data_dir, relative)
        staged = contained_path(self.data_dir, Path("staging") / f"{key}.parquet")
        published = False
        committed = False
        transaction = False
        staged_owned = False
        try:
            staged.parent.mkdir(parents=True, exist_ok=True)
            # Exclusive creation: neither staging nor final may replace a file.
            with staged.open("xb") as handle:
                staged_owned = True
                frame.write_parquet(handle, compression="zstd", statistics=True, row_group_size=128_000)
                handle.flush()
                os.fsync(handle.fileno())
            persisted = pl.read_parquet(staged, hive_partitioning=False)
            if persisted.schema != frame.schema or not persisted.equals(frame):
                raise DataIntegrityError("Staged Parquet differs from the validated input.")
            item = StoredDataset(
                dataset_id=key, layer=layer, request=request, first_timestamp=first,
                last_timestamp=last, row_count=frame.height, relative_path=str(relative),
                checksum_sha256=_checksum(staged), schema_version=1, created_at=datetime.now(UTC),
                pipeline_id=pipeline_id, processors_json=processors_json,
                parent_ids=tuple(parent_ids), supersedes=tuple(supersedes),
                quality=quality,
                source_basis=contract.source_basis, adjustment_json=contract.adjustment_json,
            )
            final.parent.mkdir(parents=True, exist_ok=True)
            connection.execute("BEGIN TRANSACTION")
            transaction = True
            if supersedes:
                retired = set(supersedes)
                # Raw replacement/compaction invalidates all active derived outputs.
                for derived in catalog.select(connection, DataQuery(layer="processed")):
                    if retired.intersection(derived.parent_ids):
                        retired.add(derived.dataset_id)
                for retired_id in retired:
                    connection.execute("UPDATE datasets SET active=false WHERE dataset_id=?", [retired_id])
            catalog.insert(connection, item)
            _publish(staged, final)
            published = True
            # Flush the directory chain so newly created partitions are durable too.
            directory = final.parent
            while directory != self.data_dir.parent:
                _sync_directory(directory)
                directory = directory.parent
            connection.execute("COMMIT")
            transaction = False
            committed = True
            return item
        except Exception as error:
            if transaction:
                try:
                    connection.execute("ROLLBACK")
                except duckdb.Error as rollback_error:
                    raise StorageWriteError(
                        "Catalog outcome is uncertain; data retained for audit/recover."
                    ) from rollback_error
            # A failing publication hook may have linked successfully before raising.
            own_final = (staged_owned and final.exists() and staged.exists()
                         and os.path.samefile(staged, final))
            if (published or own_final) and not committed:
                final.unlink(missing_ok=True)
            if isinstance(error, StorageError):
                raise
            raise StorageWriteError(f"Failed to store {layer} data: {error}") from error
        finally:
            # A stale staging link is harmless and recoverable after a successful commit.
            try:
                if staged_owned:
                    staged.unlink(missing_ok=True)
            except OSError:
                if not committed:
                    raise

    def _prefetch_pins(self, dataset_ids, *, verification=None):
        """Prime only immutable metadata for the current batch, never price data."""
        connection = getattr(self._read_sessions, "connection", None)
        if connection is not None and dataset_ids:
            selected, parents = catalog.pinned_sources(connection, dataset_ids, verification=verification)
            self._read_sessions.revisions = {item.dataset_id: item for item in chain(selected, parents.values())}

    def _metadata(self, connection, dataset_id):
        revisions = getattr(self._read_sessions, "revisions", None)
        if revisions and dataset_id in revisions:
            return revisions[dataset_id]
        return catalog.get(connection, dataset_id)

    def get_metadata(self, dataset_id: str) -> StoredDataset:
        with self._session(create=False) as connection:
            if connection is None:
                raise DatasetNotFoundError(f"Dataset {dataset_id!r} was not found.")
            return self._metadata(connection, dataset_id)

    def active_processed_ids(self) -> set[str]:
        """Check saved output availability without loading a full action recipe per ticker."""
        with self._session(create=False) as connection:
            if connection is None:
                return set()
            rows = connection.execute(
                "SELECT dataset_id FROM datasets WHERE layer='processed' AND active"
            ).fetchall()
            return {row[0] for row in rows}

    def _processed_symbols(self, pipeline_id: str) -> set[str]:
        """A cheap hint for the resume path. A match still requires full verification."""
        with self._session(create=False) as connection:
            if connection is None:
                return set()
            return {r[0] for r in connection.execute(
                "SELECT DISTINCT symbol FROM datasets WHERE layer='processed' AND active AND pipeline_id=?",
                [pipeline_id]).fetchall()}

    def _verified_output(self, symbol, raw_ids, pipeline_id):
        """Only skip an exact, active result whose input and output files are intact."""
        with self._session(create=False) as connection:
            if connection is None:
                return None
            parents = self._raw_parents(connection, raw_ids)
            if any(item.request.symbol != symbol for item in parents):
                raise RequestDataMismatchError("Selected raw batches do not match the requested ticker.")
            candidates = catalog.select(connection, DataQuery(
                layer="processed", provider=parents[0].request.provider, symbol=symbol,
                pipeline_id=pipeline_id))
            parent_ids = tuple(p.dataset_id for p in parents)
            matching = [item for item in candidates if item.parent_ids == parent_ids]
            if not matching:
                return None
            if len(matching) != 1:
                raise DataIntegrityError("Multiple outputs match the same input revisions and recipe.")
            for parent in parents:
                self._verified_path(parent)
            self._read_verified(matching[0])
            return parents, matching[0]

    def active_series(self, layer: str) -> list[DatasetRef]:
        """List lightweight identities for pinning large selections; reads still verify by ID."""
        query = DataQuery(layer=layer)
        with self._session(create=False) as connection:
            if connection is None:
                return []
            rows = connection.execute(
                "SELECT dataset_id, provider, symbol, timeframe, pipeline_id, first_timestamp "
                "FROM datasets WHERE active AND layer=? AND dataset=? "
                "ORDER BY provider, symbol, timeframe, first_timestamp, dataset_id",
                [query.layer, query.dataset],
            ).fetchall()
            return [DatasetRef(*row) for row in rows]

    def massive_adjustments(self, pipeline_id: str) -> tuple[str, ...]:
        """Read the identity contract without expanding every large adjustment recipe."""
        with self._session(create=False) as connection:
            if connection is None:
                return ()
            rows = connection.execute(
                "SELECT DISTINCT coalesce(json_extract_string(metadata_json, '$.adjustment_json'), '') "
                "FROM datasets WHERE active AND provider='massive' AND layer='processed' AND pipeline_id=?",
                [pipeline_id],
            ).fetchall()
        return tuple(row[0] for row in rows)

    def list_datasets(self, query: DataQuery | None = None) -> list[StoredDataset]:
        """Without a query, list active datasets in both layers."""
        selection = getattr(self._read_sessions, "selection", None)
        if selection and query and query.symbol in selection[1]:
            # The verified selection starts at the beginning of history.
            # Only a narrower lower bound for the very same feed can reuse it.
            if replace(query, symbol=None, start=None) == selection[0]:
                return [item for item in selection[1][query.symbol][0]
                        if query.start is None or item.last_timestamp >= query.start]
        with self._session(create=False) as connection:
            if connection is None:
                return []
            if query is not None:
                return catalog.select(connection, query)
            return catalog.select(connection, DataQuery()) + catalog.select(connection, DataQuery(layer="processed"))

    def _screen_series(self, query, symbols, verification):
        with self._session(create=False) as connection:
            if connection is None:
                return []
            return catalog.screen_series(connection, query, symbols, verification)

    def verify_snapshot_sources(
        self, query: DataQuery, symbols: tuple[str, ...], *, prefetch: bool = False, verification=None,
    ) -> dict[str, tuple[tuple[StoredDataset, ...], tuple[StoredDataset, ...]]]:
        """Check active revisions and pinned raw inputs without loading their bars.

        Include empty selections so that new data for a skipped symbol invalidates
        a prior snapshot. Each batch holds the store lock through file verification.
        """
        if (query.symbol is not None or query.include_history or not query.provider
                or (query.layer == "processed") != bool(query.pipeline_id)):
            raise InvalidDataRequestError("Supply one active feed query without a symbol.")
        normalized = {s: replace(query, symbol=s).symbol for s in symbols}
        result = {}
        with recipe_session():
            for batch in batched(dict.fromkeys(normalized.values()), 512):
                with self._session(create=False) as connection:
                    if connection is None:
                        result.update(dict.fromkeys(batch, ((), ())))
                        continue
                    selected, parents = catalog.snapshot_sources(connection, query, batch, verification=verification)
                    grouped = {s: [] for s in batch}
                    for item in selected:
                        if ((item.layer == "processed") != bool(item.parent_ids)
                                or len(set(item.parent_ids)) != len(item.parent_ids)):
                            raise DataIntegrityError(f"Invalid source lineage: {item.dataset_id}")
                        for key in item.parent_ids:
                            parent = parents[key]
                            if parent.layer != "raw" or _identity(parent.request)[:3] != _identity(item.request)[:3]:
                                raise DataIntegrityError(f"Invalid raw parent: {key}")
                        grouped[item.request.symbol].append(item)
                    # Only file I/O runs in worker threads. Keep DuckDB on the
                    # caller's thread and join workers before releasing the lock.
                    self._verify_files(chain(selected, parents.values()), prefetch=prefetch, verification=verification)
                    for symbol, items in grouped.items():
                        keys = sorted({key for item in items for key in item.parent_ids})
                        result[symbol] = tuple(items), tuple(parents[key] for key in keys)
        if prefetch and getattr(self._read_sessions, "active", False):
            self._read_sessions.revisions = {item.dataset_id: item for pair in result.values()
                                             for group in pair for item in group}
            if query.start is None:
                self._read_sessions.selection = (query, result)
        return {s: result[key] for s, key in normalized.items()}

    def read_dataset(self, dataset_id: str) -> pl.DataFrame:
        # Physical deletion can remove an immutable file. Keep lookup,
        # verification and materialization within the same store lock.
        with self._session(create=False) as connection:
            if connection is None:
                raise DatasetNotFoundError(f"Dataset {dataset_id!r} was not found.")
            return self._read_verified(self._metadata(connection, dataset_id))

    def _verified_path(self, item: StoredDataset) -> Path:
        path = contained_path(self.data_dir, item.relative_path)
        if not path.is_file():
            raise DataIntegrityError(f"Cataloged data file is missing: {path}")
        self._check_file(item, path)
        return path

    @staticmethod
    def _check_file(item, path, *, schema_verified=False):
        if item.schema_version != 1:
            raise DataIntegrityError(f"Unsupported data schema version: {item.schema_version}")
        if _checksum(path) != item.checksum_sha256:
            raise DataIntegrityError(f"Checksum mismatch: {path}")
        if not schema_verified and pl.read_parquet_schema(path) != OHLCV_SCHEMA:
            raise DataIntegrityError(f"Stored schema mismatch: {path}")

    def _verify_files(self, items, *, prefetch=False, verification=None):
        """A range read can reuse paths only inside the lock that verified them."""
        items = tuple(items)
        if verification is None:
            with ThreadPoolExecutor(max_workers=4) as pool:
                paths = tuple(pool.map(self._verified_path, items))
        else:
            paths = tuple(contained_files(self.data_dir, (i.relative_path for i in items)))
            self._check_batch(items, paths, verification)
            verification.record(items)
        if prefetch and getattr(self._read_sessions, "active", False):
            self._read_sessions.verified = {
                item.dataset_id: (item, path) for item, path in zip(items, paths, strict=True)
            }

    def _check_batch(self, items, paths, verification):
        """The same checksum certifies the same schema. Always reread the bytes."""
        def verify(indices):
            for i in indices:
                item = items[i]
                self._check_file(item, paths[i], schema_verified=verification.schema_verified(item))

        # Dispatch a few groups for long feeds. Scheduling a separate task
        # per small file costs more than reading and hashing it inline.
        indices = range(len(items))
        if len(items) >= 4 and sum(i.row_count for i in items) >= 100_000:
            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(verify, (indices[i::4] for i in range(4))))
        else:
            verify(indices)

    def _read_verified_window(self, items, start, end, *, timestamps_only=False, sessions=None):
        """Materialize [start, end) for exact revisions in the current verified batch.

        Screen boundaries are whole milliseconds. Keep the predicate on the
        physical column so Parquet can prune row groups. Attribute rows by
        file, even for multiple output or parent revisions of one symbol.
        """
        verified = getattr(self._read_sessions, "verified", None) or {}
        paths = {}
        for item in items:
            if item.last_timestamp < start or item.first_timestamp >= end:
                continue
            checked, path = verified.get(item.dataset_id, (None, None))
            if checked is not item:
                raise DataIntegrityError("Window requires a current verified revision.")
            paths[str(path)] = item.dataset_id
        if not paths:
            return {}
        scan = pl.scan_parquet(list(paths), glob=False, hive_partitioning=False, include_file_paths="_file")
        stamp = pl.col("timestamp")
        scan = scan.filter((stamp >= pl.lit(start, dtype=OHLCV_SCHEMA["timestamp"]))
                           & (stamp < pl.lit(end, dtype=OHLCV_SCHEMA["timestamp"])))
        if sessions is not None:
            # Alternating open / close instants make odd positions in the
            # sorted boundary array the inside of a session, including opens.
            scan = scan.filter(pl.lit(sessions).search_sorted(stamp, side="right") % 2 == 1)
        if timestamps_only:
            scan = scan.select("_file", "timestamp")
        batch = scan.collect()
        runs = batch["_file"].rle()
        rows = batch.drop("_file")
        result = {}
        offset = 0
        for count, path in zip(runs.struct.field("len"), runs.struct.field("value"), strict=True):
            result[paths[path]] = rows.slice(offset, count)
            offset += count
        return result

    def _read_verified(self, item: StoredDataset) -> pl.DataFrame:
        try:
            # Never trust a receipt before verifying the current physical file.
            frame = pl.read_parquet(self._verified_path(item), hive_partitioning=False)
            key = {"version": self._validation_version, "metadata": compact_metadata(item)}
            if self.validation_cache.get("stored_ohlcv", key) != {"valid": True}:
                _validate_batch(item.request, frame)
                if frame.height != item.row_count or _bounds(frame) != (item.first_timestamp, item.last_timestamp):
                    raise DataIntegrityError(f"Catalog metadata mismatch: {item.dataset_id}")
                self.validation_cache.put("stored_ohlcv", key, {"valid": True})
            return frame
        except DataIntegrityError:
            raise
        except Exception as error:
            raise DataIntegrityError(f"Cannot read dataset {item.dataset_id}: {error}") from error

    def scan(self, query: DataQuery, *, columns: list[str] | None = None) -> pl.LazyFrame:
        """Return a lazy view of a verified in-memory snapshot.

        Materialize the requested projection/range while holding the store lock;
        the returned LazyFrame never keeps disk files alive or races deletion.
        Narrow query bounds to keep snapshot memory use small.
        """
        if query.include_history:
            raise RequestDataMismatchError("Query history via list_datasets and read_dataset by ID; revisions may overlap.")
        if columns is not None:
            if not columns or len(columns) != len(set(columns)) or set(columns) - set(OHLCV_SCHEMA):
                raise RequestDataMismatchError("Select distinct canonical OHLCV columns.")
        with self._session(create=False) as connection:
            items = [] if connection is None else catalog.select(connection, query)
            identities = {(_identity(item.request), item.pipeline_id) for item in items}
            # Multiple symbols are fine; provider/timeframe/pipeline mixtures are ambiguous.
            if len({(identity[0][0], identity[0][1], identity[0][3], identity[1]) for identity in identities}) > 1:
                raise RequestDataMismatchError("Narrow query to a single provider, timeframe and processor pipeline.")
            if len({item.contract for item in items}) > 1:
                raise RequestDataMismatchError("Query mixes incompatible price adjustment contracts.")
            paths = [str(self._verified_path(item)) for item in items]
            lazy = (pl.scan_parquet(paths, hive_partitioning=False) if paths
                    else pl.DataFrame(schema=OHLCV_SCHEMA).lazy())
            if query.start is not None:
                lazy = lazy.filter(pl.col("timestamp").cast(pl.Datetime("us", "UTC")) >= pl.lit(query.start, dtype=pl.Datetime("us", "UTC")))
            if query.end is not None:
                lazy = lazy.filter(pl.col("timestamp").cast(pl.Datetime("us", "UTC")) < pl.lit(query.end, dtype=pl.Datetime("us", "UTC")))
            lazy = lazy.sort("symbol", "timestamp")
            if columns is not None:
                lazy = lazy.select(columns)
            return lazy.collect().lazy()

    def read(self, query: DataQuery, *, columns: list[str] | None = None) -> pl.DataFrame:
        return self.scan(query, columns=columns).collect()

    def plan_delete(self, query: DataQuery) -> DeletionPlan:
        """Preview exact physical deletion across all revisions of one identity."""
        from .deletion import plan_delete
        return plan_delete(self, query)

    def plan_delete_processed(self, *, provider: str, pipeline_ids: Iterable[str]) -> DeletionPlan:
        """Preview all dates, tickers and bar sizes for the specified processed pipelines."""
        from .deletion import plan_delete_processed
        return plan_delete_processed(self, provider=provider, pipeline_ids=pipeline_ids)

    def delete(self, plan: DeletionPlan, *, confirm: str) -> DeletionReport:
        """Execute a confirmed preview without modifying another data layer."""
        from .deletion import execute_delete
        return execute_delete(self, plan, confirm=confirm)

    def deletion_status(self, operation_id: str) -> DeletionReport:
        from .deletion import get_deletion_report
        return get_deletion_report(self, operation_id)

    def list_deletions(self, *, pending_only: bool = False) -> list[DeletionReport]:
        from .deletion import list_deletions
        return list_deletions(self, pending_only=pending_only)

    def recover(self) -> list[str]:
        """Finish confirmed deletions, then quarantine unrelated abandoned writes."""
        from .deletion import resume_deletions
        moved = []
        with self._session() as connection:
            moved.extend(f"deletion:{key}" for key in resume_deletions(self, connection))
            known = {row[0] for row in connection.execute("SELECT relative_path FROM datasets").fetchall()}
            for folder in ("raw", "processed", "staging"):
                base = contained_path(self.data_dir, folder)
                for source in sorted(base.rglob("*.parquet")):
                    relative = source.relative_to(self.data_dir)
                    contained_path(self.data_dir, relative)
                    if str(relative) in known:
                        continue
                    destination = contained_path(self.data_dir, Path("quarantine") / uuid4().hex / relative)
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    source.rename(destination)
                    moved.append(str(destination.relative_to(self.data_dir)))
        return moved

    def audit(self) -> list[str]:
        """Verify all cataloged revisions, returning IDs that passed integrity checks."""
        with self._session(create=False) as connection:
            if connection is None:
                return []
            items = catalog.select(connection, DataQuery(include_history=True))
            items += catalog.select(connection, DataQuery(layer="processed", include_history=True))
            for item in items:
                self._read_verified(item)
            return [item.dataset_id for item in items]

    # Initial raw-store API remains available.
    get_raw = get_metadata
    read_raw = read_dataset

    def list_raw(self) -> list[StoredDataset]:
        return self.list_datasets(DataQuery())


RawDataStore = LocalDataStore


def _identity(request: DataRequest) -> tuple[str, str, str, str]:
    return request.dataset, request.provider, request.symbol, request.timeframe


def _bounds(frame: pl.DataFrame) -> tuple[datetime, datetime]:
    return frame["timestamp"].min(), frame["timestamp"].max()


def _validate_batch(request: DataRequest, frame: pl.DataFrame) -> pl.DataFrame:
    if not isinstance(request, DataRequest):
        raise RequestDataMismatchError("A validated DataRequest is required.")
    frame = validate_ohlcv(frame)
    if frame["symbol"].unique().to_list() != [request.symbol]:
        raise RequestDataMismatchError("Data must contain exactly the request's symbol.")
    first, last = _bounds(frame)
    if first < request.start or last >= request.end:
        raise RequestDataMismatchError("Data falls outside the request's [start, end) bounds.")
    if not request.timeframe.endswith(("m", "h")):
        if frame.select((pl.col("timestamp") != pl.col("timestamp").dt.truncate("1d")).any()).item():
            raise RequestDataMismatchError(
                "Daily and longer bars require session-date labels at midnight UTC."
            )
    return frame


def _checksum(path: Path) -> str:
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def _publish(staged: Path, final: Path) -> None:
    try:
        os.link(staged, final)
    except FileExistsError as error:
        raise DataAlreadyExistsError(f"Refusing to replace existing file: {final}") from error


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
