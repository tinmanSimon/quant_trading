"""One account owns the writer, including asynchronous errors and teardown."""

from threading import Event, get_ident

import polars as pl
import pyarrow.parquet as pq
import pytest

from research.backtesting import streaming
from research.checkpoints import account_writer


def _group(ledger, start=0):
    for i in range(start, start + streaming._GROUP_ROWS):
        ledger.append({"number": i})


def test_large_groups_overlap_projection_but_never_overlap_each_other(tmp_path, monkeypatch):
    main = get_ident()
    started, release = Event(), Event()
    calls = []
    write = pq.ParquetWriter.write_table

    def blocked(writer, table, **kwargs):
        calls.append((get_ident(), table["number"][0].as_py(), table.num_rows))
        started.set()
        if not release.wait(5):
            raise AssertionError("The simulation waited for a large group immediately.")
        return write(writer, table, **kwargs)

    monkeypatch.setattr(pq.ParquetWriter, "write_table", blocked)
    with streaming.stream_tables(tmp_path, 0) as written:
        destination = streaming.claim_tables()
        orders = streaming.LedgerTable(destination, "orders", {"number": pl.Int64})
        trades = streaming.LedgerTable(destination, "trades", {"number": pl.Int64})
        try:
            _group(orders)
            assert started.wait(5)
            trades.append({"number": -1})
            assert not written and len(calls) == 1
        finally:
            release.set()
        _group(orders, streaming._GROUP_ROWS)
        orders.finish()
        trades.finish()
        assert written == {"orders", "trades"}
    assert calls[0][0] != main and calls[0][0] == calls[1][0]
    assert calls[2] == (main, -1, 1)
    assert pl.read_parquet(orders.path)["number"].to_list() == list(range(2 * streaming._GROUP_ROWS))


@pytest.mark.parametrize("when", ["next", "finish", "scope"])
def test_failed_writer_aborts_staging_even_if_consumer_stops(tmp_path, monkeypatch, when):
    def fail(*args, **kwargs):
        raise OSError("failed queued write")

    monkeypatch.setattr(pq.ParquetWriter, "write_table", fail)
    with pytest.raises(OSError, match="failed queued write"):
        with account_writer(tmp_path, 0, stream=True) as (_, written):
            table = streaming.LedgerTable(streaming.claim_tables(), "orders", {"number": pl.Int64})
            _group(table)
            if when == "next":
                _group(table)
            elif when == "finish":
                table.finish()
    assert not written and not list(tmp_path.iterdir())


def test_cancellation_drains_pending_write_before_writer_close(tmp_path, monkeypatch):
    write, close = pq.ParquetWriter.write_table, pq.ParquetWriter.close
    events = []

    def record_write(writer, table, **kwargs):
        write(writer, table, **kwargs)
        events.append("written")

    def record_close(writer):
        if writer.is_open:
            events.append("closed")
        close(writer)

    monkeypatch.setattr(pq.ParquetWriter, "write_table", record_write)
    monkeypatch.setattr(pq.ParquetWriter, "close", record_close)
    with pytest.raises(KeyboardInterrupt):
        with account_writer(tmp_path, 0, stream=True) as (_, written):
            table = streaming.LedgerTable(streaming.claim_tables(), "orders", {"number": pl.Int64})
            _group(table)
            raise KeyboardInterrupt
    assert events == ["written", "closed"]
    assert not written and not list(tmp_path.iterdir())
