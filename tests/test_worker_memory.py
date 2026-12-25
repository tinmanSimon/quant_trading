"""Memory admission tests use virtual bar counts, without allocating price arrays."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from research import worker_memory as wm
from test_mtf_research import _strategy


_GIB = 1 << 30


def _feed(tf, count):
    return SimpleNamespace(bars=dict.fromkeys(range(5000), range(count)),
                           manifest={"timeframe": tf}, additional_feeds={})


def test_large_shared_batch_still_runs_multiple_processes(monkeypatch):
    # 159 million bars and a 4.8 GiB file-backed alpha cache on a machine
    # with 15 GiB available after validation.
    snapshot = _feed("15m", 23_000)
    snapshot.additional_feeds = {"1d": _feed("1d", 1000), "1h": _feed("1h", 6000), "4h": _feed("4h", 1800)}
    layout = SimpleNamespace(accounts=range(144), size=640_522_238)
    monkeypatch.setattr(wm.loky, "cpu_count", lambda *, only_physical_cores: 8)
    monkeypatch.setattr(wm, "_available_memory", lambda: 15 * _GIB)
    ceiling, use_processes = wm.schedule(snapshot, layout, None)
    assert use_processes and 4 <= ceiling < 8
    guard = wm.MemoryGuard(snapshot, 144)
    assert guard.limit(0) == ceiling
    snapshot.bars.clear()
    snapshot.additional_feeds.clear()
    assert guard.limit(0) == ceiling


def test_mapped_snapshot_releases_parent_memory_before_final_admission(monkeypatch):
    snapshot = _feed("15m", 30_000)
    snapshot.frames = {"market": SimpleNamespace(estimated_size=lambda: 8 * _GIB)}
    layout = SimpleNamespace(accounts=range(144))
    monkeypatch.setattr(wm.loky, "cpu_count", lambda *, only_physical_cores: 8)
    monkeypatch.setattr(wm, "_available_memory", lambda: 4 * _GIB)
    count, use_processes = wm.schedule(snapshot, layout, None)
    assert use_processes and count > 1
    guard = wm.MemoryGuard(snapshot, count)
    assert guard.limit(0) == 1
    monkeypatch.setattr(wm, "_available_memory", lambda: 10 * _GIB)
    assert guard.limit(0) == count
    monkeypatch.setattr(wm.loky, "cpu_count", lambda *, only_physical_cores: 1)
    assert wm.schedule(snapshot, layout, None) == (1, True)
    assert wm.schedule(snapshot, layout, 1) == (1, False)


def test_distinct_calendar_prefixes_cost_more_than_repeated_views():
    shared = _feed("15m", 20_000)
    different = _feed("15m", 20_000)
    different.bars = {i: range(17_500 + i) for i in range(5000)}
    assert wm.MemoryGuard(different, 8).private > wm.MemoryGuard(shared, 8).private


def test_auto_rechecks_actual_headroom_after_mapping_without_raising_manual_limit(monkeypatch):
    snapshot = _feed("15m", 23_000)
    monkeypatch.setattr(wm.loky, "cpu_count", lambda *, only_physical_cores: 8)
    monkeypatch.setattr(wm, "_available_memory", lambda: 24 * _GIB)
    assert wm.MemoryGuard(snapshot, 3).mapped_limit(144, auto=True) == 8
    assert wm.MemoryGuard(snapshot, 3).mapped_limit(5, auto=True) == 5
    assert wm.MemoryGuard(snapshot, 3).mapped_limit(144, auto=False) == 3
    monkeypatch.setattr(wm, "_available_memory", lambda: None)
    assert wm.MemoryGuard(snapshot, 3).mapped_limit(144, auto=True) == 3
    monkeypatch.setattr(wm, "_available_memory", lambda: 3 * _GIB)
    assert wm.MemoryGuard(snapshot, 3).mapped_limit(144, auto=True) == 1


def test_throttle_recovers_and_critical_pressure_interrupts(monkeypatch):
    guard = wm.MemoryGuard(_feed("15m", 20_000), 8)
    monkeypatch.setattr(wm, "_available_memory", lambda: 20 * _GIB)
    assert guard.limit(0) == 8
    monkeypatch.setattr(wm, "_available_memory", lambda: guard.reserve - 1)
    assert guard.limit(4) < 4
    assert guard.limit(1) == 1
    monkeypatch.setattr(wm, "_available_memory", lambda: guard.reserve + guard.private)
    assert guard.limit(2) == 3
    monkeypatch.setattr(wm, "_available_memory", lambda: 20 * _GIB)
    assert guard.limit(2) == 8
    monkeypatch.setattr(wm, "_available_memory", lambda: guard.critical - 1)
    for running in (0, 1, 8):
        with pytest.raises(wm.MemoryPressure, match="Free memory"):
            guard.limit(running)


def test_private_series_and_declarative_rank_panels_affect_admission(monkeypatch):
    snapshot = _feed("15m", 20_000)
    snapshot.additional_feeds["1d"] = _feed("1d", 1000)
    plan = SimpleNamespace(worker=_strategy())
    layout = SimpleNamespace(accounts=[{"m": (), "difference": ()}])
    shared = wm.MemoryGuard(snapshot, 8, plans=[plan], layout=layout)
    private = wm.MemoryGuard(snapshot, 8, plans=[plan])
    assert wm.MemoryGuard(snapshot, 8).private < shared.private < private.private
    monkeypatch.setattr(wm, "_available_memory", lambda: 12 * _GIB)
    assert private.limit(0) < shared.limit(0)


def test_linux_memory_uses_tightest_budget_and_clean_reclaimable_pages(monkeypatch):
    files = {
        "/proc/meminfo": "MemAvailable: 8192 kB\nSwapFree: 999999999 kB",
        "/proc/self/cgroup": "0::/slice/process",
        "/sys/fs/cgroup/memory.max": "max",
        "/sys/fs/cgroup/slice/memory.max": "1000",
        "/sys/fs/cgroup/slice/memory.current": "700",
        "/sys/fs/cgroup/slice/memory.stat": "inactive_file 200\nfile_dirty 20\n",
        "/sys/fs/cgroup/slice/process/memory.max": "900",
        "/sys/fs/cgroup/slice/process/memory.current": "100",
    }

    def read(path):
        if str(path) not in files:
            raise FileNotFoundError(path)
        return files[str(path)]

    monkeypatch.setattr(Path, "read_text", read)
    assert wm._available_memory() == 480
    files["/sys/fs/cgroup/slice/process/memory.current"] = "950"
    assert wm._available_memory() == 0
    del files["/proc/self/cgroup"]
    assert wm._available_memory() == 8192 * 1024
    del files["/proc/meminfo"]
    assert wm._available_memory() is None


def test_no_memory_telemetry_conservative_default(monkeypatch):
    monkeypatch.setattr(wm, "_available_memory", lambda: None)
    monkeypatch.setattr(wm.loky, "cpu_count", lambda *, only_physical_cores: 8)
    snapshot, layout = _feed("1d", 12), SimpleNamespace(accounts=range(20))
    assert wm.schedule(snapshot, layout, None) == (4, True)
    assert wm.MemoryGuard(snapshot, 4).limit(0) == 4
