"""Lazy, batch-local sharing of immutable numeric series across strategy accounts."""

from collections import Counter
from dataclasses import dataclass
import json
import os
from threading import local

import numpy as np

from .errors import ResearchError
from .factors import FactorRegistry
from .multi_timeframe import _plan_key
from .signal_cache import SIGNAL_LOCKS, SharedSignals, SignalLayout
from .strategies import UnifiedStrategy


def _keys(plan, snapshot, identities):
    """Only share identical calculations on the exact same slice of one pinned feed."""
    worker = plan.worker
    if not isinstance(worker, UnifiedStrategy):
        return {}
    windows = snapshot.plans[_plan_key(plan.inputs)].windows
    registry = worker.factor_registry
    keys = {}
    for factor in worker.factors:
        alias = factor["id"]
        tf = factor["timeframe"]
        spec = worker.factor_specs[alias]
        # A custom registry can override load() even for built-in factors.
        implementation = (registry.calculation_identity(spec) if type(registry) is FactorRegistry
                          else id(registry))
        # A derived calculation also depends on the identity behind each input
        # name. Intern keys in this batch to keep shared subgraphs compact.
        inputs = tuple((name, keys[name]) for name in factor.get("depends_on", ()))
        identity = (tf, windows[tf], implementation, type(registry),
                    json.dumps(spec.to_dict(), sort_keys=True), worker.observations[alias], inputs)
        keys[alias] = (tf, identities.setdefault(identity, len(identities)))
    return keys


@dataclass(frozen=True)
class AlphaLayout:
    # Each alias points to a series block. The per-symbol offsets are shared
    # by all blocks on the same timeframe.
    accounts: list[dict]
    offsets: dict
    size: int
    shared: int
    signals: SignalLayout

    @property
    def lock_count(self):
        return 32 + (SIGNAL_LOCKS if self.signals.size else 0)

    @classmethod
    def build(cls, plans, snapshot, enabled, *, share_signals=True):
        identities = {}
        keys = [_keys(p, snapshot, identities) if enabled else {} for p in plans]
        counts = Counter(k for account in keys for k in set(account.values()))
        feeds = {snapshot.manifest["timeframe"]: snapshot, **snapshot.additional_feeds}
        offsets, lengths, blocks = {}, {}, {}
        size = 0
        for key, count in counts.items():
            if count < 2:
                continue
            tf = key[0]
            if tf not in offsets:
                offsets[tf] = {}
                pos = 0
                for rank, (symbol, bars) in enumerate(feeds[tf].bars.items()):
                    offsets[tf][symbol] = (pos, rank)
                    # Reserve one status word and enough space for any
                    # slice of the preflight window, including warm-up.
                    pos += 1 + len(bars)
                lengths[tf] = pos
            blocks[key] = (tf, size, len(blocks))
            size += lengths[tf]
        accounts = [{alias: blocks[k] for alias, k in account.items() if k in blocks} for account in keys]
        signals = SignalLayout.build(plans, feeds, keys, enabled and share_signals)
        return cls(accounts, offsets, size + (signals.size + 7) // 8, len(blocks), signals)

    def allocate(self, path):
        """Reserve disk before mapping so low disk space cannot cause a SIGBUS."""
        if not self.size:
            return
        try:
            with path.open("xb") as file:
                size = self.size * 8
                if hasattr(os, "posix_fallocate"):
                    os.posix_fallocate(file.fileno(), 0, size)
                else:
                    file.truncate(size)
        except OSError as exc:
            raise ResearchError(f"Cannot reserve {self.size * 8:,} bytes for shared indicators "
                                f"in {path.parent.parent}. Check temporary space or disable "
                                f"indicator sharing. {exc}") from exc


class BatchAlphas:
    """One mapping per worker. No frames, account state or callbacks are cached."""

    def __init__(self, layout, locks, path=None):
        self.layout = layout
        self.locks = locks[:32]
        self.signal_locks = locks[32:]
        self.recent = local()
        if path is not None and layout.size:
            self.data = np.asarray(np.memmap(path, dtype=np.float64, mode="r+", shape=(layout.size,)))
        else:
            self.data = np.zeros(layout.size, dtype=np.float64)

    def account(self, index):
        reader = AlphaReader(self, self.layout.accounts[index])
        signals = self.layout.signals
        blocks = signals.accounts[index]
        if blocks != getattr(self.recent, "blocks", None):
            self.recent.blocks = blocks
            self.recent.prepared = None
        if blocks:
            data = self.data.view(np.uint8)[-signals.size:]
            reader.signals = SharedSignals(blocks, data, self.signal_locks, self.recent)
        return reader


class AlphaReader:
    def __init__(self, batch, blocks):
        self.batch = batch
        self.blocks = blocks
        self.signals = None
        self.hits = self.misses = 0

    def values(self, symbol, alias, height, compute):
        block = self.blocks.get(alias)
        if block is None:
            return compute()
        tf, start, number = block
        offset, rank = self.batch.layout.offsets[tf][symbol]
        pos = start + offset
        data = self.batch.data
        # All workers use the same lock for a given series. Publish the
        # length last, only after the whole computation (including gaps)
        # succeeds. Nothing outside this run can address these slots.
        lock = self.batch.locks[(rank + number) % len(self.batch.locks)]
        with lock:
            values = data[pos + 1:pos + 1 + height]
            if data[pos] == 0:
                values[:] = compute()
                data[pos] = height
                self.misses += 1
            else:
                if data[pos] != height:
                    raise RuntimeError("Shared alpha history length changed within a batch.")
                self.hits += 1
            values.setflags(write=False)
            return values
