"""Catalog is the source of truth for published immutable files.

Callers hold the store lock for the lifetime of each connection.
"""

from contextlib import contextmanager
from pathlib import Path

import duckdb

from ..exceptions import DataIntegrityError, DatasetNotFoundError
from ..models import DataQuery
from .models import StoredDataset
from .recipes import decode, encode, recipe_session


@contextmanager
def connect(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    new_catalog = not path.exists()
    connection = duckdb.connect(str(path))
    try:
        connection.execute("SET TimeZone='UTC'")
        if new_catalog:
            # Publish the schema atomically. Never repair an existing catalog by
            # creating empty replacement tables: its data may still be on disk.
            connection.execute("BEGIN TRANSACTION")
            connection.execute("CREATE TABLE catalog_version(version INTEGER)")
            connection.execute("INSERT INTO catalog_version VALUES (2)")
            connection.execute('''CREATE TABLE datasets (
                dataset_id VARCHAR PRIMARY KEY, layer VARCHAR NOT NULL,
                dataset VARCHAR NOT NULL, provider VARCHAR NOT NULL,
                symbol VARCHAR NOT NULL, timeframe VARCHAR NOT NULL,
                first_timestamp TIMESTAMPTZ NOT NULL, last_timestamp TIMESTAMPTZ NOT NULL,
                pipeline_id VARCHAR NOT NULL, active BOOLEAN NOT NULL,
                relative_path VARCHAR UNIQUE NOT NULL, metadata_json VARCHAR NOT NULL
            )''')
            _create_deletion_tables(connection)
            connection.execute("COMMIT")
        else:
            tables = {row[0] for row in connection.execute("SHOW TABLES").fetchall()}
            if not {"catalog_version", "datasets"} <= tables:
                raise DataIntegrityError("Incomplete catalog schema; restore the catalog from backup.")
            versions = connection.execute("SELECT version FROM catalog_version").fetchall()
            if versions not in ([(1,)], [(2,)]):
                raise DataIntegrityError("Unsupported or missing catalog version; refusing to modify it.")
            _validate_schema(connection, "catalog_version", [("version", "INTEGER", False, False)])
            _validate_schema(connection, "datasets", _DATASET_COLUMNS)
            if versions == [(1,)]:
                if set(_DELETION_COLUMNS) & tables:
                    raise DataIntegrityError("Inconsistent catalog migration state; refusing to modify it.")
                connection.execute("BEGIN TRANSACTION")
                try:
                    _create_deletion_tables(connection)
                    connection.execute("UPDATE catalog_version SET version=2")
                    connection.execute("COMMIT")
                except BaseException:
                    connection.execute("ROLLBACK")
                    raise
            else:
                for table, columns in _DELETION_COLUMNS.items():
                    if table not in tables:
                        raise DataIntegrityError(f"Incomplete catalog schema: missing {table}.")
                    _validate_schema(connection, table, columns)
        with recipe_session():
            yield connection
    finally:
        connection.close()


def get(connection, dataset_id: str) -> StoredDataset:
    row = connection.execute(
        "SELECT metadata_json, active, pipeline_id FROM datasets WHERE dataset_id=?", [dataset_id]
    ).fetchone()
    if row is None:
        raise DatasetNotFoundError(f"Dataset {dataset_id!r} was not found.")
    return decode(connection, row[0], active=row[1], pipeline_id=row[2])


def _filters(query: DataQuery):
    conditions = ["layer=?", "dataset=?"]
    values = [query.layer, query.dataset]
    if not query.include_history:
        conditions.append("active=true")
    for name in ("provider", "symbol", "timeframe", "pipeline_id"):
        value = getattr(query, name)
        if value is not None:
            if name == "symbol" and query.provider in (None, "yahoo"):
                # Also handles provider-unspecified discovery without changing
                # the case-sensitive identities of other vendors.
                conditions.append("((provider='yahoo' AND upper(symbol)=?) OR (provider<>'yahoo' AND symbol=?))")
                values.extend([value.upper(), value])
            else:
                conditions.append(f"{name}=?")
                values.append(value)
    if query.start is not None:
        conditions.append("last_timestamp >= ?")
        values.append(query.start)
    if query.end is not None:
        conditions.append("first_timestamp < ?")
        values.append(query.end)
    return conditions, values


def select(connection, query: DataQuery) -> list[StoredDataset]:
    conditions, values = _filters(query)
    rows = connection.execute(
        "SELECT metadata_json, active, pipeline_id FROM datasets WHERE " + " AND ".join(conditions)
        + " ORDER BY symbol, first_timestamp, dataset_id", values,
    ).fetchall()
    with recipe_session():
        return [decode(connection, text, active=active, pipeline_id=pipeline_id)
                for text, active, pipeline_id in rows]


def screen_series(connection, query, symbols, verification):
    """Select just the requested universe for the screen's initial bounds."""
    conditions, values = _filters(query)
    column = "upper(symbol)" if query.provider == "yahoo" else "symbol"
    conditions.append(f"{column} IN (SELECT unnest(?))")
    rows = connection.execute(
        "SELECT dataset_id, metadata_json, active, pipeline_id FROM datasets WHERE "
        + " AND ".join(conditions), [*values, tuple(symbols)],
    ).fetchall()
    verification.begin_batch()
    items = (verification.decode(connection, *row) for row in rows)
    return [item for item in items if item.request.symbol in symbols]


def _snapshot_rows(connection, predicate, values, verification=None):
    # Check the indexing fields before grouping by decoded metadata. A damaged
    # row must not redirect a selection or a parent lookup to another revision.
    rows = connection.execute(
        "SELECT dataset_id, layer, dataset, provider, symbol, timeframe, first_timestamp, "
        "last_timestamp, relative_path, metadata_json, active, pipeline_id FROM datasets WHERE "
        + predicate + " ORDER BY symbol, first_timestamp, dataset_id", values,
    ).fetchall()
    if verification is not None:
        verification.begin_batch()
    items = []
    for key, layer, dataset, provider, symbol, tf, first, last, path, text, active, pipeline_id in rows:
        item = (verification.decode(connection, key, text, active, pipeline_id)
                if verification is not None else decode(connection, text, active=active, pipeline_id=pipeline_id))
        request = item.request
        if provider == "yahoo":
            symbol = symbol.upper()
        if ((key, layer, dataset, provider, symbol, tf, first, last, path) !=
                (item.dataset_id, item.layer, request.dataset, request.provider, request.symbol,
                 request.timeframe, item.first_timestamp, item.last_timestamp, item.relative_path)):
            raise DataIntegrityError(f"Catalog metadata mismatch: {key}")
        items.append(item)
    return items


def _with_parents(connection, selected, verification=None):
    parent_ids = {key for item in selected for key in item.parent_ids}
    parents = {}
    if parent_ids:
        rows = _snapshot_rows(connection, "dataset_id IN (SELECT unnest(?))", [list(parent_ids)], verification)
        parents = {item.dataset_id: item for item in rows}
        missing = parent_ids - parents.keys()
        if missing:
            raise DatasetNotFoundError(f"Dataset {min(missing)!r} was not found.")
    return selected, parents


def snapshot_sources(connection, query: DataQuery, symbols: tuple[str, ...], *, verification=None):
    """Select one batch of normalized symbols and their exact, possibly historical, inputs."""
    conditions, values = _filters(query)
    column = "upper(symbol)" if query.provider == "yahoo" else "symbol"
    conditions.append(f"{column} IN (SELECT unnest(?))")
    values.append(symbols)
    selected = _snapshot_rows(connection, " AND ".join(conditions), values, verification)
    return _with_parents(connection, selected, verification)


def pinned_sources(connection, dataset_ids, *, verification=None):
    """Batch exact IDs, including revisions a later ingestion retired."""
    selected = _snapshot_rows(connection, "dataset_id IN (SELECT unnest(?))", [dataset_ids], verification)
    return _with_parents(connection, selected, verification)


def insert(connection, item: StoredDataset) -> None:
    request = item.request
    connection.execute("INSERT INTO datasets VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", [
        item.dataset_id, item.layer, request.dataset, request.provider,
        request.symbol, request.timeframe, item.first_timestamp, item.last_timestamp,
        item.pipeline_id, item.active, item.relative_path, encode(connection, item),
    ])


_DATASET_COLUMNS = [
    ("dataset_id", "VARCHAR", True, True), ("layer", "VARCHAR", True, False),
    ("dataset", "VARCHAR", True, False), ("provider", "VARCHAR", True, False),
    ("symbol", "VARCHAR", True, False), ("timeframe", "VARCHAR", True, False),
    ("first_timestamp", "TIMESTAMP WITH TIME ZONE", True, False),
    ("last_timestamp", "TIMESTAMP WITH TIME ZONE", True, False),
    ("pipeline_id", "VARCHAR", True, False), ("active", "BOOLEAN", True, False),
    ("relative_path", "VARCHAR", True, False), ("metadata_json", "VARCHAR", True, False),
]
_DELETION_COLUMNS = {
    "deleted_datasets": [
        ("dataset_id", "VARCHAR", True, True), ("operation_id", "VARCHAR", True, False),
        ("deleted_at", "TIMESTAMP WITH TIME ZONE", True, False),
        ("metadata_json", "VARCHAR", True, False),
    ],
    "deletion_operations": [
        ("operation_id", "VARCHAR", True, True), ("status", "VARCHAR", True, False),
        ("payload_json", "VARCHAR", True, False),
    ],
    "deletion_preparations": [
        ("operation_id", "VARCHAR", True, True), ("payload_json", "VARCHAR", True, False),
    ],
}


def _create_deletion_tables(connection):
    connection.execute("""CREATE TABLE deleted_datasets (
        dataset_id VARCHAR PRIMARY KEY, operation_id VARCHAR NOT NULL,
        deleted_at TIMESTAMPTZ NOT NULL, metadata_json VARCHAR NOT NULL
    )""")
    connection.execute("""CREATE TABLE deletion_operations (
        operation_id VARCHAR PRIMARY KEY, status VARCHAR NOT NULL, payload_json VARCHAR NOT NULL
    )""")
    connection.execute("""CREATE TABLE deletion_preparations (
        operation_id VARCHAR PRIMARY KEY, payload_json VARCHAR NOT NULL
    )""")


def _validate_schema(connection, table, expected):
    # Validate before migrating, rather than repairing a damaged source catalog.
    columns = connection.execute(f"PRAGMA table_info('{table}')").fetchall()
    actual = [(row[1], row[2], row[3], row[5]) for row in columns]
    if actual != expected:
        raise DataIntegrityError(f"Malformed catalog schema for {table}; refusing to modify it.")
    if table == "datasets":
        unique_columns = {
            tuple(row[0]) for row in connection.execute(
                "SELECT constraint_column_names FROM duckdb_constraints() "
                "WHERE table_name='datasets' AND schema_name=current_schema() AND constraint_type='UNIQUE'"
            ).fetchall()
        }
        if ("relative_path",) not in unique_columns:
            raise DataIntegrityError("Malformed catalog schema: dataset paths must remain unique.")
