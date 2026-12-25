"""Schedule independent accounts and return only durable completion notices."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from queue import Empty, SimpleQueue
from tempfile import TemporaryDirectory
from threading import Event, Lock
from time import monotonic

import cloudpickle
import loky
from loky.backend.context import get_context

from .alpha_cache import AlphaLayout, BatchAlphas
from .checkpoints import account_writer, completed_accounts, finish_account
from .errors import ResearchError
from .multi_timeframe import strategy_snapshot
from .progress import report_progress
from .worker_memory import MemoryGuard, MemoryPressure, schedule as _schedule


def _account(index, label, work, plan, snapshot, simulate, options, alphas, notify):
    view = strategy_snapshot(snapshot, plan.inputs)
    reader = alphas.account(index)
    if plan.inputs.mode != "signals":
        options = dict(options, allocation_mode="per_entry")
    with account_writer(work, index, stream=plan.inputs.mode != "custom") as (directory, written):
        result, details = simulate(plan, view, **options, progress=notify,
                                   alpha_cache=reader if reader.blocks or reader.signals else None)
    for key in ("timeframe", "lookback", "lookbacks", "pipeline_id", "pipeline_ids",
                "alignment", "first_execution_open", "effective_starts", "entry_windows"):
        if key in view.manifest:
            details[key] = view.manifest[key]
    result.metadata["strategy_label"] = details["strategy_label"] = label
    # The worker owns its output. Never send a large ledger through a pipe
    # or retain it on a completed Future in the dashboard process.
    finish_account(directory, index, written, result, details, reader.hits, reader.misses,
                   signal_hits=reader.signals.hits if reader.signals else 0,
                   signal_misses=reader.signals.misses if reader.signals else 0)


# Only set inside a child. Each pool belongs to exactly one backtest.
_worker = None


def _initialize(directory, layout, locks, events):
    from .batch_snapshot import load_snapshot
    global _worker
    _worker = (load_snapshot(directory), BatchAlphas(layout, locks, directory / "alphas"), events)


def _process(index, label, work, payload):
    snapshot, alphas, events = _worker
    plan, simulate, options = cloudpickle.loads(payload)
    last = 0.0

    def notify(event):
        nonlocal last
        now = monotonic()
        if now - last >= 0.2:
            events.put((index, event))
            last = now

    _account(index, label, work, plan, snapshot, simulate, options, alphas, notify if events is not None else None)


def _collect(labels, count, submit, progress, events, ready, guard, stats):
    """Only submit work for free slots. Reconsider the limit during each account."""
    total = len(labels)
    latest = [None] * total
    running = {}
    pending = [i for i in reversed(range(total)) if i not in ready]
    completed = len(ready)

    def update():
        if progress is None:
            return
        while True:
            try:
                index, event = events.get_nowait()
            except Empty:
                break
            latest[index] = event
        descriptions = []
        for i in running.values():
            event = latest[i]
            detail = ""
            if event is not None:
                detail = f" · {event.stage}"
                if event.current_date is not None:
                    detail += f" · {event.current_date:%Y-%m-%d}"
                if event.total:
                    detail += f" {event.completed / event.total:.0%}"
            descriptions.append(labels[i] + detail)
        report_progress(progress, "parallel", completed=completed, total=total,
                        unit="strategies", strategy="  |  ".join(descriptions), reused=len(ready))

    while completed < total:
        limit = min(count, guard.limit(len(running)))
        if limit < count:
            stats["minimum_workers"] = min(limit, stats.get("minimum_workers", count))
        while pending and len(running) < limit:
            index = pending.pop()
            running[submit(index)] = index
        update()
        done, _ = wait(running, timeout=0.25, return_when=FIRST_COMPLETED)
        for future in done:
            index = running.pop(future)
            try:
                future.result()
            except Exception as exc:
                raise ResearchError(f"{labels[index]} failed. {exc}") from exc
            completed += 1
    update()


def _local(labels, plans, snapshot, simulate, options, progress, layout, count, stats, work, ready, guard):
    events, stopped = SimpleQueue(), Event()
    path = None
    if layout.size * 8 > 128 << 20:
        path = work / ".writing-alphas"
        layout.allocate(path)
    alphas = BatchAlphas(layout, [Lock() for _ in range(layout.lock_count)], path)

    def run(index):
        last = 0.0

        def notify(event):
            nonlocal last
            if stopped.is_set():
                raise ResearchError("Batch stopped.")
            now = monotonic()
            if progress is not None and now - last >= 0.2:
                events.put((index, event))
                last = now

        _account(index, labels[index], work, plans[index], snapshot, simulate, options, alphas, notify)

    try:
        with ThreadPoolExecutor(max_workers=count, thread_name_prefix="backtest") as pool:
            try:
                _collect(labels, count, lambda i: pool.submit(run, i), progress, events, ready, guard, stats)
            finally:
                stopped.set()
    finally:
        if path is not None:
            path.unlink(missing_ok=True)


def _pool(labels, work, payloads, directory, layout, progress, count, ready, guard, stats):
    context = get_context("loky")
    env = {k: "1" for k in ("POLARS_MAX_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS",
                            "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS", "VECLIB_MAXIMUM_THREADS")}
    locks = [context.Lock() for _ in range(layout.lock_count)] if layout.size else []
    events = context.Queue() if progress is not None else None
    pool = loky.ProcessPoolExecutor(max_workers=count, context=context, env=env,
                                    initializer=_initialize, initargs=(directory, layout, locks, events))
    success = False
    try:
        _collect(labels, count, lambda i: pool.submit(_process, i, labels[i], work, payloads[i]),
                 progress, events, ready, guard, stats)
        success = True
    finally:
        pool.shutdown(wait=True, kill_workers=not success)
        if events is not None:
            events.close()
            events.join_thread()


def run_accounts(labels, plans, snapshot, simulate, options, progress, *, workers, share_alphas, work,
                 share_signals=True):
    ready = completed_accounts(work, len(plans))
    layout = AlphaLayout.build(plans, snapshot, share_alphas, share_signals=share_signals)
    count, processes = _schedule(snapshot, layout, workers)
    count = min(count, len(plans) - len(ready))
    stats = dict(workers=count, share_alphas=share_alphas, shared_alphas=layout.shared,
                 alpha_hits=0, alpha_misses=0)
    if layout.signals.shared:
        stats.update(shared_signals=layout.signals.shared, signal_cache_bytes=layout.signals.size,
                     signal_hits=0, signal_misses=0)
    if ready:
        stats["resumed"] = len(ready)
        report_progress(progress, "parallel", completed=len(ready), total=len(plans),
                        unit="strategies", reused=len(ready))
        if not count:
            return dict(stats, backend="checkpoints")
    if processes:
        try:
            payloads = {i: cloudpickle.dumps((plan, simulate, options))
                        for i, plan in enumerate(plans) if i not in ready}
        except Exception as exc:
            if workers is not None:
                raise ResearchError(f"Cannot send strategy to another process. Use workers=1. {exc}") from exc
            processes = False
            count = min(2, count)
            stats["fallback"] = "One or more strategy objects could not be serialized."
    guard = MemoryGuard(snapshot, count, plans=plans, layout=layout,
                        native=options.get("execution_engine") != "python"
                        and options.get("allocation_mode") == "holding_slots")
    if not processes:
        count = stats["workers"] = min(count, guard.limit(0))
        stats["backend"] = "threads" if count > 1 else "sequential"
        _local(labels, plans, snapshot, simulate, options, progress, layout, count, stats, work, ready, guard)
        return stats

    from .batch_snapshot import dump_snapshot
    stats["backend"] = "processes"
    with TemporaryDirectory(prefix=".writing-market-", dir=work) as tmp:
        directory = Path(tmp)
        try:
            dump_snapshot(snapshot, directory)
        except OSError as exc:
            raise ResearchError(f"Cannot prepare shared market data in {directory.parent}. "
                                f"Check temporary space or use workers=1. {exc}") from exc
        # The private preflight is consumed here. Only the manifest is needed
        # for publishing. Workers map the same read-only Arrow buffers.
        for feed in (snapshot, *snapshot.additional_feeds.values()):
            for arrays in (feed.frames, feed.bars, feed.availability, feed.observed, feed.entry_readiness):
                arrays.clear()
        layout.allocate(directory / "alphas")
        count = stats["workers"] = guard.mapped_limit(len(payloads), auto=workers is None)
        while True:
            try:
                _pool(labels, work, payloads, directory, layout, progress, count, ready, guard, stats)
                break
            except MemoryPressure:
                # The old processes have exited. All committed accounts are
                # recoverable, including any that finished during shutdown.
                if count == 1:
                    raise
                ready = completed_accounts(work, len(labels))
                if len(ready) == len(labels):
                    break
                count = min(max(1, count // 2), len(labels) - len(ready))
                stats["minimum_workers"] = count
                stats["memory_restarts"] = stats.get("memory_restarts", 0) + 1
    return stats
