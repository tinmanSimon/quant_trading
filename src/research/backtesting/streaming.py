"""Write account ledgers in bounded groups, keeping standalone engine calls eager."""

from contextlib import contextmanager, ExitStack
from contextvars import ContextVar
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from sys import getsizeof

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from ..errors import ResearchError


_GROUP_ROWS = 2048
_EVIDENCE_LIMIT = 8 << 20
_destination = ContextVar("account_ledger_destination", default=None)


@dataclass
class _Destination:
    directory: Path
    index: int
    stack: ExitStack
    written: set[str] = field(default_factory=set)


@contextmanager
def stream_tables(directory: Path, index: int):
    """Direct the top-level engine's large ledgers to its private staging area."""
    with ExitStack() as stack:
        destination = _Destination(directory, index, stack)
        token = _destination.set(destination)
        try:
            yield destination.written
        finally:
            _destination.reset(token)


def claim_tables():
    # A callback may run its own engine. It needs real frames and must never
    # append to or replace the enclosing account's files.
    destination = _destination.get()
    if destination is not None:
        _destination.set(None)
    return destination


def _update_digest(digest, frame):
    # Row hashes cover values, order and nulls independently of Arrow chunk
    # boundaries. Also check the raw float bits, including signed zeros.
    digest.update(frame.hash_rows().to_numpy().tobytes())
    for column in frame.iter_columns():
        if column.dtype == pl.Float64:
            digest.update(column.to_numpy().tobytes())


class LedgerTable:
    """Collect rows or pre-built factor panels and flush completed groups."""

    def __init__(self, destination, name, schema):
        self.name = name
        self.schema = schema
        self.destination = destination
        self.buffer = []
        self.pending = 0
        self.evidence_bytes = 0
        if destination is not None:
            self.path = destination.directory / f"{destination.index}-{name}.parquet"
            arrow_schema = pl.DataFrame(schema=schema).to_arrow().schema
            writer = pq.ParquetWriter(self.path, arrow_schema, compression="zstd")
            self.writer = destination.stack.enter_context(writer)
            self.digest = sha256()

    def append(self, item):
        count = item.height if isinstance(item, pl.DataFrame) else 1
        if not count:
            return
        self.buffer.append(item)
        self.pending += count
        if self.destination is not None:
            # Long custom histories can make one order far larger than usual.
            if self.name in ("orders", "trades") and "signal_evidence" in self.schema:
                self.evidence_bytes += getsizeof(item.get("signal_evidence"))
            if self.pending >= _GROUP_ROWS or self.evidence_bytes >= _EVIDENCE_LIMIT:
                self._flush()

    def _frame(self):
        if self.buffer and isinstance(self.buffer[0], pl.DataFrame):
            return pl.concat(self.buffer)
        return pl.DataFrame(self.buffer, schema=self.schema)

    def _flush(self):
        if isinstance(self.buffer[0], pl.DataFrame):
            # A single factor panel may span multiple row groups.
            for group in self._frame().iter_slices(_GROUP_ROWS):
                _update_digest(self.digest, group)
                self.writer.write_table(group.to_arrow(), row_group_size=_GROUP_ROWS)
        else:
            # Build streamed rows directly in the writer's schema. This avoids
            # converting every timestamp and long evidence string twice.
            table = pa.Table.from_pylist(self.buffer, schema=self.writer.schema)
            _update_digest(self.digest, pl.from_arrow(table))
            self.writer.write_table(table, row_group_size=_GROUP_ROWS)
        self.buffer.clear()
        self.pending = 0
        self.evidence_bytes = 0

    def finish(self):
        if self.destination is None:
            return self._frame()
        if self.pending:
            self._flush()
        self.writer.close()
        # Verify the same round trip as eagerly saved tables, without loading
        # the whole history or retaining an in-memory copy during validation.
        actual = sha256()
        with pq.ParquetFile(self.path) as reader:
            for index in range(reader.num_row_groups):
                group = pl.from_arrow(reader.read_row_group(index, use_threads=False))
                if group.schema != self.schema:
                    raise ResearchError(f"{self.name} schema changed during Parquet round trip.")
                _update_digest(actual, group)
        if actual.digest() != self.digest.digest():
            raise ResearchError(f"{self.name} changed during Parquet round trip.")
        self.destination.written.add(self.name)
        return pl.DataFrame(schema=self.schema)
