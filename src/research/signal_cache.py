"""Batch-local sharing of completed, account-independent rule evaluations."""

from collections import Counter
from dataclasses import dataclass
import json
from sys import getsizeof

import numpy as np

from .multi_timeframe import _plan_key
from .strategies.unified import UnifiedStrategy, entry_rules


# A very wide grid can have thousands of slightly different rules. Prefer
# frequently reused ones, computing any overflow privately as before.
_MAX_BYTES = 512 << 20
EVIDENCE_BYTES = 64 << 20
SIGNAL_LOCKS = 16


def _keys(plan, alphas, identities):
    strategy = plan.worker
    if (not isinstance(strategy, UnifiedStrategy) or strategy.mode != "signals"
            or hasattr(strategy, "functions")):
        return {}
    # All accounts share the same validated universe. The plan pins the exact
    # slice, effective starts, clocks and joint readiness after gaps. A filter
    # used by an entry can have stricter readiness than an exit-only filter.
    view = type(strategy), _plan_key(strategy)
    screening = entry_rules(strategy)
    keys = {}
    for rule in strategy.ordered_rules:
        name, tf = rule["name"], rule["timeframe"]
        condition = rule["condition"]
        ranked = condition["op"] in ("top_n", "percentile")
        key = (view, tf, rule["role"], name in screening, rule["match"],
               json.dumps(condition, sort_keys=True),
               tuple((alias, alphas[alias]) for alias in strategy.rule_inputs[name]),
               tuple(keys[parent] for parent in rule["depends_on"]))
        keys[name] = (tf, ranked, identities.setdefault(key, len(identities)))
    return keys


@dataclass(frozen=True)
class SignalLayout:
    accounts: list[dict]
    shared: int
    size: int

    @classmethod
    def build(cls, plans, feeds, alpha_keys, enabled):
        identities = {}
        keys = [_keys(p, a, identities) if enabled else {} for p, a in zip(plans, alpha_keys, strict=True)]
        counts = Counter(k for account in keys for k in set(account.values()))
        lengths, blocks = {}, {}
        size = 0
        for key, count in counts.most_common():
            if count < 2:
                break
            tf, ranked, _ = key
            if (tf, ranked) not in lengths:
                # One commit byte per rule. Per symbol, keep the input-presence
                # flag, two bitmaps, and only for ranks, int32 + float64 arrays.
                lengths[tf, ranked] = 1 + sum(
                    1 + 2 * ((len(bars) + 7) // 8) + (12 * len(bars) if ranked else 0)
                    for bars in feeds[tf].bars.values())
            n = lengths[tf, ranked]
            if size + n <= _MAX_BYTES:
                blocks[key] = (size, n, len(blocks))
                size += n
        accounts = [{name: blocks[k] for name, k in account.items() if k in blocks} for account in keys]
        return cls(accounts, len(blocks), size)


class BatchSignals(dict):
    """Prepared ticker signals and their packed entry grid for one worker."""

    grid = None
    native_grid = None
    evidence = None
    evidence_bytes = 0

    def explain(self, source, index, role):
        # A price decision can authorize several accounts' orders, even if
        # some are rejected. Only the immutable market evidence is common.
        # Bound the cache and keep its first entries. Evicting oldest first
        # would give no hits when replaying a large grid chronologically.
        if self.evidence is None:
            return source.explain(index, role=role)
        key = id(source), index, role
        saved = self.evidence.get(key)
        if saved is not None:
            return saved
        saved = source.explain(index, role=role)
        size = getsizeof(saved) + 224  # tuple, integer keys and hash table
        if self.evidence_bytes + size <= EVIDENCE_BYTES:
            self.evidence[key] = saved
            self.evidence_bytes += size
        return saved


class SharedSignals:
    """One reader per account, on the same anonymous or mapped bytes as alphas."""

    def __init__(self, blocks, data, locks, recent):
        self.blocks, self.data, self.locks = blocks, data, locks
        self.recent = recent
        self.hits = self.misses = 0

    def prepare(self, strategy, build):
        # A parameter grid often changes only exits/position management. Keep
        # one unpacked market graph per worker when *every* block is shared.
        # BatchAlphas invalidates it when any block changes. Rule names, order
        # and the selected failure screen must also match for audit fidelity.
        if len(strategy.rules) != len(self.blocks):
            self.recent.prepared = None
            return build()
        key = strategy.rules, strategy.exit_on_screen_failure, strategy.enable_shorts
        if self.recent.prepared is not None and self.recent.key == key:
            self.hits += len(self.blocks)
            # Start retaining audit strings only once this worker actually
            # sees the same graph again. Single-use graphs cost no extra RAM.
            if self.recent.prepared.evidence is None:
                self.recent.prepared.evidence = {}
            return self.recent.prepared
        self.recent.prepared = None
        self.recent.key = key
        self.recent.prepared = BatchSignals(build())
        return self.recent.prepared

    def evaluate(self, name, symbols, calculate, restore):
        """Publish the complete cross-section atomically, including rank ties.

        A calculation may take an alpha lock, so the two pools of locks must
        be disjoint. Prerequisite rules are already complete at this point.
        """
        start, length, number = self.blocks[name]
        block = self.data[start:start + length]
        with self.locks[number % len(self.locks)]:
            if not block[0]:
                rows = calculate()
                cursor = 1
                for row in rows.values():
                    block[cursor] = bool(row.inputs)
                    cursor += 1
                    parts = [np.packbits(row.known), np.packbits(row.passed)]
                    if row.ranks is not None:
                        parts.extend((row.ranks.view(np.uint8), row.scores.view(np.uint8)))
                    for part in parts:
                        block[cursor:cursor + len(part)] = part
                        cursor += len(part)
                block[0] = 1
                self.misses += 1
                return rows
        # A committed block is immutable. Rebuild only this account's rule
        # references and evidence inputs. Never share a portfolio or callbacks.
        self.hits += 1
        block.setflags(write=False)
        cursor = 1
        rows = {}
        for symbol in symbols:
            row = restore(symbol, bool(block[cursor]))
            cursor += 1
            n = len(row.clock.closes)
            width = (n + 7) // 8
            row.known = np.unpackbits(block[cursor:cursor + width], count=n).view(bool)
            cursor += width
            row.passed = np.unpackbits(block[cursor:cursor + width], count=n).view(bool)
            cursor += width
            if row.rule["condition"]["op"] in ("top_n", "percentile"):
                row.ranks = block[cursor:cursor + 4 * n].view(np.int32)
                cursor += 4 * n
                row.scores = block[cursor:cursor + 8 * n].view(np.float64)
                cursor += 8 * n
            rows[symbol] = row
        return rows
