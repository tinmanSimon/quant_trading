"""Verify the saved logical rows independently of Parquet group boundaries."""

import polars as pl
from polars.testing import assert_frame_equal
import pyarrow.parquet as pq
import pytest

from research import ResearchError
from research.backtesting import streaming


_ROWS = pl.DataFrame({
    "record_id": range(1, 8),
    "cash": [float(i) for i in range(1, 8)],
    "cash_exact": [f"{i}.000" for i in range(1, 8)],
    "fees": [0.0, None, 0.1, -0.0, float("nan"), 0.2, 0.0],
    "signal_evidence": ["a", "bc", None, "", "x", None, "last"],
})


def _orders(frame):
    ledger = streaming.LedgerTable(streaming.claim_tables(), "orders", frame.schema)
    for row in frame.iter_rows(named=True):
        ledger.append(row)
    return ledger


def _rewrite_before_verification(monkeypatch, change, group_rows=3):
    verify = streaming.LedgerTable._verify

    def rewrite(self):
        with pq.ParquetFile(self.path) as reader:
            frame = pl.from_arrow(reader.read(use_threads=False))
        table = change(frame).to_arrow()
        with pq.ParquetWriter(self.path, table.schema) as writer:
            # A genuinely empty ledger has a schema and no row groups.
            if table.num_rows:
                writer.write_table(table, row_group_size=group_rows)
        verify(self)

    monkeypatch.setattr(streaming.LedgerTable, "_verify", rewrite)


@pytest.mark.parametrize("change", [
    pytest.param(lambda f: f.head(f.height - 1), id="missing-final-row"),
    pytest.param(lambda f: f.vstack(f.tail(1)), id="duplicate-final-row"),
    pytest.param(lambda f: f.reverse(), id="row-order"),
    pytest.param(lambda f: f.with_columns(pl.col("signal_evidence").fill_null("")), id="null-to-empty"),
    pytest.param(lambda f: f.with_columns(pl.col("fees").fill_null(float("nan"))), id="null-to-nan"),
    pytest.param(lambda f: f.with_columns(pl.col("fees").abs()), id="negative-zero-to-positive"),
    pytest.param(lambda f: f.with_columns(pl.col("cash_exact").str.strip_suffix("0")), id="decimal-scale"),
    # Concatenating the UTF-8 bytes alone would miss this change.
    pytest.param(lambda f: f.with_columns(pl.col("signal_evidence").replace({"a": "ab", "bc": "c"})),
                 id="string-boundaries"),
])
def test_changed_rows_never_mark_a_ledger_as_verified(tmp_path, monkeypatch, change):
    monkeypatch.setattr(streaming, "_GROUP_ROWS", 3)
    _rewrite_before_verification(monkeypatch, change)
    with streaming.stream_tables(tmp_path, 0) as written:
        ledger = _orders(_ROWS)
        with pytest.raises(ResearchError, match="changed"):
            ledger.finish()
        assert not written


@pytest.mark.parametrize("size", [0, 7])
@pytest.mark.parametrize("change", [
    pytest.param(lambda f: f.drop("signal_evidence"), id="missing-column"),
    pytest.param(lambda f: f.cast({"record_id": pl.UInt64}), id="same-width-type-change"),
])
def test_changed_schema_rejected_even_without_row_groups(tmp_path, monkeypatch, size, change):
    _rewrite_before_verification(monkeypatch, change)
    with streaming.stream_tables(tmp_path, 0) as written:
        ledger = _orders(_ROWS.head(size))
        with pytest.raises(ResearchError, match="changed"):
            ledger.finish()
        assert not written


@pytest.mark.parametrize("regroup", [False, True])
def test_partial_final_group_and_different_read_boundaries(tmp_path, monkeypatch, regroup):
    monkeypatch.setattr(streaming, "_GROUP_ROWS", 3)
    if regroup:
        _rewrite_before_verification(monkeypatch, lambda f: f, group_rows=2)
    with streaming.stream_tables(tmp_path, 0) as written:
        ledger = _orders(_ROWS)
        assert ledger.pending == 1
        empty = ledger.finish()
        assert empty.is_empty() and empty.schema == _ROWS.schema
        assert written == {"orders"}
    with pq.ParquetFile(ledger.path) as reader:
        sizes = [reader.metadata.row_group(i).num_rows for i in range(reader.num_row_groups)]
        assert sizes == ([2, 2, 2, 1] if regroup else [3, 3, 1])
        actual = pl.from_arrow(reader.read(use_threads=False))
    assert_frame_equal(actual, _ROWS, check_exact=True)
    assert actual["fees"].to_numpy().tobytes() == _ROWS["fees"].to_numpy().tobytes()


def test_time_conversion_preserves_microseconds_and_both_dst_instants(tmp_path):
    from datetime import UTC, datetime
    from zoneinfo import ZoneInfo
    import pyarrow as pa

    local = ZoneInfo("America/New_York")
    stamps = [datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
              datetime(2026, 11, 1, 1, 30, tzinfo=local, fold=0),
              datetime(2026, 11, 1, 1, 30, tzinfo=local, fold=1),
              datetime(2300, 1, 1, 0, 0, 0, 1, tzinfo=UTC), None]
    rows = [{"timestamp": stamp, "value": i} for i, stamp in enumerate(stamps)]
    with streaming.stream_tables(tmp_path, 0):
        ledger = streaming.LedgerTable(streaming.claim_tables(), "orders",
                                       {"timestamp": pl.Datetime("us", "UTC"), "value": pl.Int64})
        for row in rows:
            ledger.append(row)
        ledger.finish()
    expected = pa.Table.from_pylist(rows, schema=ledger.arrow_schema)
    assert pq.read_table(ledger.path).equals(expected)
