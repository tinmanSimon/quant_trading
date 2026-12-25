"""Memory-aware admission of independent simulations on a shared market snapshot."""

from pathlib import Path

import loky

from .errors import ResearchError
from .signal_cache import EVIDENCE_BYTES
from .strategies import UnifiedStrategy


_MIB = 1 << 20


class MemoryPressure(ResearchError):
    """The pool must stop active accounts to protect the host."""


def _cgroups():
    # A limit can apply to the process's own cgroup or any enclosing slice.
    root = Path("/sys/fs/cgroup")
    yield root
    try:
        group = next(line[3:] for line in Path("/proc/self/cgroup").read_text().splitlines()
                     if line.startswith("0::"))
    except (OSError, StopIteration):
        return
    for part in Path(group.lstrip("/")).parts:
        if part == "..":
            break
        root /= part
        yield root


def _available_memory():
    """Use reclaimable physical memory, excluding swap and respecting cgroup v2."""
    try:
        available = next(int(line.split()[1]) * 1024 for line in Path("/proc/meminfo").read_text().splitlines()
                         if line.startswith("MemAvailable:"))
    except (OSError, StopIteration, IndexError, ValueError):
        available = None
    for group in _cgroups():
        try:
            limit = int((group / "memory.max").read_text())
            used = int((group / "memory.current").read_text())
        except (OSError, ValueError):  # Includes an unlimited "max".
            continue
        try:
            # The mapped feeds and alpha cache also count against memory.current.
            # Clean inactive file pages can be reclaimed as private arrays grow.
            values = dict(line.split() for line in (group / "memory.stat").read_text().splitlines())
            dirty = int(values.get("file_dirty", 0)) + int(values.get("file_writeback", 0))
            reclaimable = max(0, int(values["inactive_file"]) - dirty)
        except (OSError, KeyError, ValueError):
            reclaimable = 0
        free = limit - used + min(used, reclaimable)
        available = free if available is None else min(available, free)
    return max(0, available) if available is not None else None


def _working_set(snapshot, plans=(), layout=None):
    """Estimate private bytes for the heaviest account, excluding shared mmap pages."""
    feeds = (snapshot, *snapshot.additional_feeds.values())
    counts = [sum(map(len, feed.bars.values())) for feed in feeds]
    rows = sum(counts)
    # Each distinct start can retain a grid and a view (two pointers per
    # bar). Preflight grids now share the longest int64 close array per feed.
    lengths = [set(map(len, feed.bars.values())) for feed in feeds]
    clock_bytes = sum(16 * sum(sizes) + 8 * max(sizes, default=0) for sizes in lengths)
    # Interpreter, native pools and bounded writers, then per-feed wrappers,
    # position state, calendar references, projections and rule masks.
    base = (256 * _MIB + 4096 * (sum(len(feed.bars) for feed in feeds) + len(snapshot.bars))
            + clock_bytes + 8 * rows)
    extra = 0
    if plans:
        sizes = {feed.manifest["timeframe"]: n for feed, n in zip(feeds, counts, strict=True)}
        for i, plan in enumerate(plans):
            worker = plan.worker
            if not isinstance(worker, UnifiedStrategy):
                # Specialized hooks get per-bar timestamp dictionaries. Legacy
                # bracket engines also materialize rows and two event lists.
                private = sizes[plan.inputs.execution_timeframe] * (768 if plan.inputs.mode == "signals" else 128)
            else:
                shared = layout.accounts[i] if layout is not None else {}
                private = sum(8 * sizes[f["timeframe"]] for f in worker.factors if f["id"] not in shared)
                if not hasattr(worker, "functions"):
                    if (getattr(worker, "action_evidence", False) and layout is not None
                            and layout.signals.accounts[i]):
                        private += EVIDENCE_BYTES
                    for rule in worker.rules:
                        # Passed and known masks, plus int32 rank and Float64 score.
                        ranked = rule["condition"]["op"] in ("top_n", "percentile")
                        private += sizes[rule["timeframe"]] * (14 if ranked else 2)
            extra = max(extra, private)
    return rows, base + extra


def _capacity(available, private):
    # Keep 40% for the UI, the OS, file buffers and variable callback overhead.
    return max(1, (available * 3 // 5) // private)


def schedule(snapshot, layout, requested):
    """Choose the pool ceiling. MemoryGuard checks actual admissions at runtime."""
    total = len(layout.accounts)
    if requested is not None:
        count = min(requested, total)
        return count, count > 1
    rows, private = _working_set(snapshot)
    if rows * total < 50_000:
        return min(total, 2), False
    # A process pool can release the parent's frames after writing them to IPC.
    # Credit half the projected savings here and recheck actual headroom before
    # starting even one process. A large grid benefits from mmap on one core too.
    mapped = sum(frame.estimated_size() for feed in (snapshot, *snapshot.additional_feeds.values())
                 for frame in getattr(feed, "frames", {}).values())
    available = _available_memory()
    capacity = _capacity(available + mapped // 2, private) if available is not None else 4
    count = min(total, loky.cpu_count(only_physical_cores=True), capacity)
    return count, count > 1 or mapped >= 1024 * _MIB


class MemoryGuard:
    """Throttle before launching more work. In-flight accounts normally finish."""

    def __init__(self, snapshot, count, *, plans=(), layout=None, native=False):
        self.ceiling = count
        _, self.private = _working_set(snapshot, plans, layout)
        if native:
            # Private input copies (64 MiB), order and capacity vectors
            # plus their replay copies (128 MiB), and bounded market quotes.
            self.private += 240 * _MIB
        self.critical = max(128 * _MIB, min(1024 * _MIB, self.private // 2))
        self.reserve = 2 * self.critical

    def mapped_limit(self, pending, *, auto):
        """Size the pool against actual free RAM after releasing preflight data."""
        if auto:
            # The initial estimate credits only half the frame bytes. Revisit
            # it once we can measure the savings, keeping the original limit
            # if memory telemetry is unavailable.
            available = _available_memory()
            if available is not None:
                self.ceiling = min(pending, loky.cpu_count(only_physical_cores=True),
                                   _capacity(available, self.private))
        return self.limit(0)

    def limit(self, running):
        available = _available_memory()
        if available is None:
            return self.ceiling
        if available < (self.critical if running else self.reserve):
            raise MemoryPressure(
                f"Stopped the backtest with {available // _MIB:,} MiB of memory available. "
                "Free memory or reduce the strategy worker count before resuming."
            )
        if not running:
            return min(self.ceiling, _capacity(available, self.private))
        # Available RAM already excludes resident private allocations of the
        # running accounts. Only budget for additional workers against it.
        if available < self.reserve:
            return max(1, running - 1)
        extra = _capacity(available - self.reserve, self.private) if available >= self.reserve + self.private else 0
        return min(self.ceiling, running + extra)
