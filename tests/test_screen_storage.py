"""Restart-safe calculation and dashboard records, independent of market execution."""

from contextlib import closing
from datetime import UTC, datetime, timedelta, timezone
import sqlite3
from types import MappingProxyType, SimpleNamespace

import numpy as np
import polars as pl
import pytest

from research.screening.storage import ScreenStore
from research.screening import storage


T0 = datetime(2025, 1, 2, 15, tzinfo=UTC)
T1 = T0 + timedelta(minutes=15)
T2 = T1 + timedelta(minutes=15)


@pytest.fixture
def workspace(tmp_path):
    return SimpleNamespace(runs_dir=tmp_path / "runs",
                           pipeline=SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path / "data")))


def test_binary_round_trip_and_changed_entries_only(workspace):
    frame = pl.DataFrame({"timestamp": [T0, T1], "symbol": ["ABC", "ABC"], "close": [10., None]})
    array = np.arange(20., dtype=np.float64).reshape(4, 5)[:, ::2]
    exact = np.array([0., -0., np.nextafter(1., 2.), np.inf, np.nan, np.nextafter(0., 1.)])
    payload = dict(numbers=(np.float64(3.125), np.int32(2), np.bool_(True)), frame=frame, array=array, exact=exact,
                   flags=np.array([True, False]), tail=np.array([]), data=b"\0\xff",
                   proof=frozenset({(T0, (b"secret", False))}), items=[{"a", "b"}, None],
                   view=MappingProxyType({"timestamp": T1}))
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, payload), "b": (T0, 3)})
    assert store.save({"a": (T0, payload), "b": (T0, 4)})
    assert store.writes == 3 and store.info()["entries"] == 2
    new = ScreenStore(workspace)
    values = new.load_many(["a", "b", "missing"], T0)
    assert new.hits == 2 and new.misses == 1 and new.status == "partial"
    assert values["b"] == 4
    restored = values["a"]
    assert restored["frame"].equals(frame) and restored["frame"].schema == frame.schema
    assert restored["exact"].tobytes() == exact.tobytes()
    assert [type(x) for x in restored["numbers"]] == [np.float64, np.int32, np.bool_]
    for key in ("flags", "tail", "array"):
        np.testing.assert_array_equal(restored[key], payload[key], strict=True)
    for key in ("proof", "items", "view", "numbers", "data"):
        assert restored[key] == payload[key] and type(restored[key]) is type(payload[key])


def test_cached_close_encodings_preserve_distinct_offsets_at_the_same_instant():
    local = T0.astimezone(timezone(timedelta(hours=-5)))
    times = (T0, local, T0, local)
    encoded = storage._encode(times)
    assert [t.isoformat() for t in storage._decode(encoded)] == [t.isoformat() for t in times]


def test_cutoffs_and_scope_keep_future_and_other_runs_hidden(workspace, tmp_path):
    store = ScreenStore(workspace)
    for i, t in enumerate((T0, T1, T2)):
        assert store.save({"ticker": (t, i)})
    assert store.info()["entries"] == 2
    assert store.load("ticker", T0) is None
    assert store.load("ticker", T1 + timedelta(seconds=1)) == 1
    assert store.load("ticker", T2) == 2
    workspace.simulation = SimpleNamespace(run_id="one", start=T0, now=T2)
    pinned = ScreenStore(workspace)
    assert pinned.load("ticker", T2) is None
    assert pinned.save({"ticker": (T1, 11)}) and pinned.save({"ticker": (T2, 12)})
    workspace.simulation.now = T1
    earlier = ScreenStore(workspace)
    assert earlier.load("ticker", T2) == 11
    assert not earlier.save({"ticker": (T2, 10)})
    workspace.simulation.run_id = "two"
    assert ScreenStore(workspace).load("ticker", T2) is None
    del workspace.simulation
    workspace.pipeline.store.data_dir = tmp_path / "alternate"
    assert ScreenStore(workspace).load("ticker", T2) is None


def test_concurrent_tabs_and_clear_invalidate_only_affected_writers(workspace):
    active, dashboard = ScreenStore(workspace), ScreenStore(workspace)
    assert active.save({"ticker": (T0, 1)})
    assert dashboard.save({"dashboard/active": (T0, 2)})
    other = ScreenStore(workspace)
    assert active.save({"ticker": (T0, 8)})
    assert not other.save({"ticker": (T0, 9)}) and other.status == "stale"
    assert other.load("ticker", T0) == 8
    assert other.clear()
    assert not active.save({"ticker": (T1, 10)}) and active.status == "stale"
    assert dashboard.save({"dashboard/active": (T1, 3)})
    resumed = ScreenStore(workspace)
    assert resumed.load_many(["ticker", "dashboard/active"], T1) == {"dashboard/active": 3}
    assert resumed.save({"ticker": (T1, 11)})
    assert resumed.remove("dashboard/active")
    assert not dashboard.save({"dashboard/active": (T2, 4)})
    assert ScreenStore(workspace).load("dashboard/active", T0) is None
    assert resumed.load("ticker", T1) == 11
    assert ScreenStore(workspace).clear("dashboard") and resumed.save({"ticker": (T2, 12)})
    assert resumed.clear("") and resumed.info()["entries"] == 0


def test_engine_upgrade_invalidates_reads_but_can_clear_obsolete_entries(workspace, monkeypatch):
    previous = ScreenStore(workspace)
    assert previous.save({"a": (T0, 1)})
    monkeypatch.setattr(storage, "_version", lambda: "later")
    current = ScreenStore(workspace)
    assert current.load("a", T1) is None
    assert current.info()["entries"] == 1
    assert current.clear() and previous.info()["entries"] == 0
    assert not previous.save({"a": (T1, 2)})


def test_corrupt_record_and_forged_cutoff_cannot_be_loaded(workspace):
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, "safe"), "b": (T1, "future"), "c": (T0, "ok"), "d": (T0, "wrong")})
    with closing(sqlite3.connect(store.path)) as db, db:
        db.execute("UPDATE entries SET payload = zeroblob(length(payload)) WHERE name='a'")
        db.execute("UPDATE entries SET cutoff = (SELECT cutoff FROM entries WHERE name='a') WHERE name='b'")
        db.execute("UPDATE entries SET name='swapped' WHERE name='d'")
    assert store.load_many(["a", "b", "c", "swapped"], T0) == {"c": "ok"}
    assert store.errors == 3
    assert store.save({"a": (T0, "safe")})
    assert ScreenStore(workspace).load("a", T0) == "safe"


def test_failed_or_interrupted_publication_keeps_previous_batch(workspace):
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, 1), "b": (T0, 2)})
    assert not store.save({"a": (T1, 9), "b": (T1, np.array([None], dtype=object))})
    with closing(sqlite3.connect(store.path)) as db, db:
        db.execute("""CREATE TRIGGER interrupt BEFORE INSERT ON entries WHEN NEW.name='b'
                      BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    assert not store.save({"a": (T1, 9), "b": (T1, 10)})
    assert ScreenStore(workspace).load_many(["a", "b"], T1) == {"a": 1, "b": 2}


def test_storage_budget_and_disabled_mode(workspace):
    workspace.screen_cache_bytes = 0
    store = ScreenStore(workspace)
    assert not store.save({"a": (T0, 1)}) and store.load("a", T1) is None
    assert not store.path.exists()
    workspace.screen_cache_bytes = 150
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, bytes(90)), "b": (T0, bytes(90))})
    assert store.info()["bytes"] <= 150 and store.evictions == 1
    assert store.load("a", T0) is None and store.load("b", T0) == bytes(90)
    assert not store.save({"c": (T0, bytes(200))}) and store.status == "oversized"


def test_unavailable_or_unsafe_storage_is_a_miss(workspace, tmp_path):
    path = ScreenStore(workspace).path
    path.parent.mkdir(parents=True)
    unrelated = tmp_path / "unrelated"
    unrelated.write_bytes(b"untouched")
    path.symlink_to(unrelated)
    store = ScreenStore(workspace)
    assert store.status == "error" and store.load("a", T0) is None
    assert not store.save({"a": (T0, 2)}) and unrelated.read_bytes() == b"untouched"


@pytest.mark.parametrize("damage", ["truncated", "random", "empty"])
def test_damaged_database_is_rebuildable(workspace, damage):
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, 1)})
    broken = {"truncated": store.path.read_bytes()[:512], "random": b"not a database", "empty": b""}[damage]
    store.path.write_bytes(broken)
    replacement = ScreenStore(workspace)
    assert replacement.load("a", T1) is None
    if broken:
        assert store.path.with_suffix(".sqlite.corrupt").read_bytes() == broken
    assert replacement.save({"a": (T1, 2)})
    assert ScreenStore(workspace).load("a", T1) == 2


def test_quarantine_rechecks_file_identity_and_health(workspace):
    store = ScreenStore(workspace)
    assert store.save({"a": (T0, 1)})
    original = storage._file_id(store.path)
    storage._quarantine(store.path, original)
    assert store.load("a", T1) == 1
    assert store.save({"a": (T1, 2)})
    storage._quarantine(store.path, original)
    assert store.load("a", T1) == 2
