"""Write account ledgers in bounded groups, keeping standalone engine calls eager."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import lru_cache
from hashlib import sha256
from operator import itemgetter
from pathlib import Path
from sys import getsizeof

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from ..errors import ResearchError
from ..profiling import measure


_GROUP_ROWS = 2048
_EVIDENCE_LIMIT = 8 << 20
_READ_BYTES = 8 << 20
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_TIMESTAMP = pa.timestamp("us", tz="UTC")
_destination = ContextVar("account_ledger_destination", default=None)


@dataclass
class _Destination:
    directory: Path
    index: int
    stack: ExitStack
    written: set[str] = field(default_factory=set)
    pool: ThreadPoolExecutor | None = None
    pending: Future | None = None

    def drain(self):
        if self.pending is not None:
            task, self.pending = self.pending, None
            task.result()

    def write(self, writer, table):
        # One immutable Arrow group in flight across the entire account.
        # Apply backpressure before queuing the next group. Short ledgers
        # and partial tails avoid thread startup and scheduling overhead.
        self.drain()
        if table.num_rows < 1024:
            writer.write_table(table, row_group_size=_GROUP_ROWS)
            return
        if self.pool is None:
            self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="parquet")
        self.pending = self.pool.submit(writer.write_table, table, row_group_size=_GROUP_ROWS)


@contextmanager
def stream_tables(directory: Path, index: int):
    """Direct the top-level engine's large ledgers to its private staging area."""
    with ExitStack() as stack:
        destination = _Destination(directory, index, stack)
        token = _destination.set(destination)
        try:
            yield destination.written
            destination.drain()
        finally:
            _destination.reset(token)
            # Even a failed or cancelled simulation must not close a writer
            # while the background thread still owns it.
            if destination.pool is not None:
                destination.pool.shutdown(wait=True)


def claim_tables():
    # A callback may run its own engine. It needs real frames and must never
    # append to or replace the enclosing account's files.
    destination = _destination.get()
    if destination is not None:
        _destination.set(None)
    return destination


@lru_cache(maxsize=8192)
def _microseconds(stamp):
    # One exchange instant can occur in thousands of rows. Convert it once
    # with integer arithmetic, even before 1970 or far beyond 2038.
    delta = stamp - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _records(rows, schema, *, sparse=False):
    # Dense trades and completed positions have all schema fields. Compact
    # orders can omit whole groups of optional values, which must stay null.
    names = schema.names
    columns = None
    if not sparse and len(names) > 1:
        try:
            columns = list(zip(*map(itemgetter(*names), rows)))
        except KeyError:
            pass  # Some ordinary rows omit optional fields too.
    if columns is None:
        columns = [[row.get(k) for row in rows] for k in names]
    for i, field in enumerate(schema):
        if field.type == _TIMESTAMP:
            # Local wall times on either side of a DST fold can compare
            # equal. Only cache unambiguous UTC keys, leaving others to Arrow.
            columns[i] = [_microseconds(t) if type(t) is datetime and t.tzinfo is UTC else t
                          for t in columns[i]]
    return pa.Table.from_arrays(columns, schema=schema)


class _Digest:
    """Compare logical columns even when read batches and row groups differ."""

    def __init__(self, schema):
        self.rows = 0
        self.values = sha256()
        self.floats = {name: sha256() for name, dtype in schema.items() if dtype == pl.Float64}

    def update(self, frame):
        self.rows += frame.height
        # Row hashes cover order, values and null positions. Also preserve
        # the individual float bits, including signed zeros and NaN payloads.
        self.values.update(frame.hash_rows().to_numpy())
        for name, digest in self.floats.items():
            digest.update(frame[name].to_numpy())

    def result(self):
        return self.rows, self.values.digest(), tuple(d.digest() for d in self.floats.values())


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
            self.arrow_schema = pl.DataFrame(schema=schema).to_arrow().schema
            writer = pq.ParquetWriter(self.path, self.arrow_schema, compression="zstd")
            self.writer = destination.stack.enter_context(writer)
            self.digest = _Digest(schema)
            self.read_groups = 4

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
            elif self.name == "entry_decisions":
                self.evidence_bytes += getsizeof(item["policy_reason"]) + getsizeof(item.get("alpha_values"))
            if self.pending >= _GROUP_ROWS or self.evidence_bytes >= _EVIDENCE_LIMIT:
                self._flush()

    def _frame(self):
        if self.buffer and isinstance(self.buffer[0], pl.DataFrame):
            return pl.concat(self.buffer)
        return pl.DataFrame(self.buffer, schema=self.schema)

    def _flush(self):
        with measure("write_ledger"):
            self._write_group()

    def _arrow_table(self, schema):
        return _records(self.buffer, schema)

    def _write_group(self):
        if isinstance(self.buffer[0], pl.DataFrame):
            # A single factor panel may span multiple row groups.
            self.read_groups = 1
            for group in self._frame().iter_slices(_GROUP_ROWS):
                self.digest.update(group)
                self.writer.write_table(group.to_arrow(), row_group_size=_GROUP_ROWS)
        else:
            # Build streamed rows directly in the writer's schema. This avoids
            # converting every timestamp and long evidence string twice.
            table = self._arrow_table(self.arrow_schema)
            # Size verification by the largest expanded group. Evidence can
            # force early flushes, so verify those groups one at a time.
            if self.evidence_bytes >= _EVIDENCE_LIMIT:
                self.read_groups = 1
            else:
                self.read_groups = max(1, min(self.read_groups, _READ_BYTES // max(1, table.nbytes)))
            self.destination.write(self.writer, table)
            self.digest.update(pl.from_arrow(table))
        self.buffer.clear()
        self.pending = 0
        self.evidence_bytes = 0

    def finish(self):
        if self.destination is None:
            return self._frame()
        if self.pending:
            self._flush()
        with measure("write_ledger"):
            self.destination.drain()
            self.writer.close()
        with measure("verify_ledger"):
            self._verify()
        self.destination.written.add(self.name)
        return pl.DataFrame(schema=self.schema)

    def _verify(self):
        # Verify the same round trip as eagerly saved tables, without loading
        # the whole history or retaining an in-memory copy during validation.
        actual = _Digest(self.schema)
        with pq.ParquetFile(self.path) as reader:
            if reader.schema_arrow != self.arrow_schema:
                raise ResearchError(f"{self.name} schema changed during Parquet round trip.")
            if reader.metadata.num_rows != self.digest.rows:
                raise ResearchError(f"{self.name} row count changed during Parquet round trip.")
            if self.read_groups > 1:
                batches = reader.iter_batches(batch_size=self.read_groups * _GROUP_ROWS, use_threads=False)
            else:
                batches = (reader.read_row_group(i, use_threads=False) for i in range(reader.num_row_groups))
            for batch in batches:
                group = pl.from_arrow(batch)
                if group.schema != self.schema:
                    raise ResearchError(f"{self.name} schema changed during Parquet round trip.")
                actual.update(group)
        if actual.result() != self.digest.result():
            raise ResearchError(f"{self.name} changed during Parquet round trip.")


class OrderLedger(LedgerTable):
    """Keep one copy of the cash and clock fields per run of capacity rejections.

    The buffer interleaves ordinary orders and shared rows in execution order.
    Expand only when building the Arrow columns, before digesting or saving.
    """

    _varying = ("symbol", "side", "direction", "price", "price_exact")

    def __init__(self, destination, schema):
        super().__init__(destination, "orders", schema)
        self._runs = {}

    def append_capacity(self, common, symbol, direction, price, price_exact):
        # A flush can split a single open. Identity keeps even numerically
        # equal cash balances with different decimal scales separate.
        if not self.buffer or self.buffer[-1] is not common:
            self._runs[len(self.buffer)] = []
            self.buffer.append(common)
        side = "sell" if direction == "short" else "buy"
        self._runs[len(self.buffer) - 1].append((symbol, side, direction, price, price_exact))
        self.pending += 1
        if self.destination is not None and self.pending >= _GROUP_ROWS:
            self._flush()

    def extend_capacity(self, common, quotes):
        """Append one open in bulk while retaining the standard row-group boundaries."""
        offset = 0
        while offset < len(quotes):
            size = len(quotes) - offset
            if self.destination is not None:
                size = min(size, _GROUP_ROWS - self.pending)
            self._runs[len(self.buffer)] = quotes[offset:offset + size]
            self.buffer.append(common)
            self.pending += size
            offset += size
            if self.destination is not None and self.pending >= _GROUP_ROWS:
                self._flush()

    def _frame(self):
        if not self._runs:
            return super()._frame()
        return pl.from_arrow(self._arrow_table(pl.DataFrame(schema=self.schema).to_arrow().schema))

    def _arrow_table(self, schema):
        if not self._runs:
            return super()._arrow_table(schema)
        indices, quotes = [], []
        for i, row in enumerate(self.buffer):
            run = self._runs.get(i)
            if run is None:
                indices.append(i)
                quotes.append(tuple(row[k] for k in self._varying))
            else:
                indices.extend([i] * len(run))
                quotes.extend(run)
        shared = pa.schema([f for f in schema if f.name not in self._varying])
        rows = _records(self.buffer, shared, sparse=True).take(pa.array(indices, type=pa.int32()))
        columns = dict(zip(self._varying, zip(*quotes), strict=True))
        self._runs.clear()
        return pa.Table.from_arrays([columns[k] if k in columns else rows[k] for k in schema.names],
                                    schema=schema)
