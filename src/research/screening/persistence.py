"""Translate completed, verified screen histories to optional disk checkpoints.

Restore candidates pass through the same revision and byte checks as live
histories. No calculator, Python callback, registry or processor object
crosses the process boundary.
"""

from datetime import datetime
from hashlib import sha256
import json
from time import perf_counter

import numpy as np

from ..processed import AdjustmentValidation
from .prefix import Prefix
from .stream import AlphaStream


def _reason(stats, reason):
    if reason not in stats["cache_reasons"]:
        stats["cache_reasons"].append(reason)


def open_store(research, stats):
    if not research.screen_cache_bytes:
        stats["cache_status"] = "disabled"
        return None
    from .storage import ScreenStore

    started = perf_counter()
    try:
        return ScreenStore(research)
    finally:
        stats["cache_load_seconds"] += perf_counter() - started


def _namespace(market, slot, key):
    # The graph and list of selected tickers can change independently of
    # a native feed. Each record binds the individual alpha identities.
    root, run_id, start, source = market
    identity = [root, run_id, start.isoformat() if start else None, source, slot, key]
    return "feed:" + sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest() + ":"


def _pack(history, basis, adjustment_digest):
    return dict(basis=basis, adjustment_digest=adjustment_digest, proof=history.proof, prefix=history.digest.export(),
                size=history.size, price=history.price, closes=history.closes,
                observed=history.observed, values=history.values, identities=history.identities,
                stream=history.stream.export_state())


def _unpack(row, end):
    from .incremental import _History

    size, closes, observed = row["size"], row["closes"], row["observed"]
    parts, identities, values = row["prefix"], row["identities"], row["values"]
    if (not row["proof"] or not isinstance(row["proof"], frozenset)
            or not closes or not 0 < len(closes) <= size or closes[-1] > end
            or not all(isinstance(t, datetime) and t.tzinfo for t in closes)
            or any(t >= u for t, u in zip(closes, closes[1:]))
            or not isinstance(observed, np.ndarray) or observed.dtype != np.bool_
            or observed.shape != (len(closes),) or not np.isfinite(row["price"])
            or any(n <= 0 or len(digest) != 32 for n, digest in parts)
            or sum(n for n, _ in parts) != size
            or set(values) != set(identities)
            or any(not isinstance(a, np.ndarray) or a.ndim != 1 or len(a) > len(closes)
                   for a in values.values())):
        raise ValueError("Invalid history coverage")
    stream = AlphaStream.from_state(row["stream"])
    return _History(proof=row["proof"], digest=Prefix(parts), size=size, price=row["price"],
                    stream=stream, closes=closes, observed=observed, values=values,
                    identities=identities, restored=True)


def restore_feed(store, market_key, slot, key, data, end, graph, stats):
    """Offer the newest eligible history for each symbol to live verification."""
    from .incremental import _Checkpoint

    if store is None or end is None:
        return None
    start = perf_counter()
    try:
        tf = graph.timeframe
        prefix = _namespace(market_key, slot, key)
        keys = {prefix + symbol: symbol for symbol in data.symbols}
        cutoff = min(data.as_of, end)
        rows = store.load_many(list(keys), cutoff)
        if store.error:
            _reason(stats, store.error)
        if not rows:
            return None
        candidate = _Checkpoint(key, cutoff)
        for name, row in rows.items():
            try:
                history = _unpack(row, cutoff)
                basis = row["basis"]
                if not isinstance(basis, dict) or not basis.get("price_basis"):
                    raise ValueError("Missing price basis")
                if tf in candidate.bases and candidate.bases[tf] != basis:
                    raise ValueError("Conflicting price basis")
            except (KeyError, ValueError, TypeError, IndexError, AttributeError, OverflowError):
                _reason(stats, "Invalid stored history. Rebuilding the affected feed.")
                continue
            candidate.histories[keys[name], tf] = history
            candidate.bases[tf] = basis
            digest = row.get("adjustment_digest")
            if key[0] and isinstance(digest, bytes) and len(digest) == 32:
                candidate.recipes[key[0]] = AdjustmentValidation(pipeline_id=key[0], adjustment_digest=digest)
        return candidate if candidate.histories else None
    finally:
        stats["cache_load_seconds"] += perf_counter() - start


def publish(store, before, after, stats):
    """Commit only changed histories, in one transaction after successful rules."""
    if store is None:
        return
    start = perf_counter()
    try:
        entries = {}
        for slot, feed in after.feeds.items():
            if not feed.dirty:
                continue
            prefix = _namespace(after.key, slot, feed.key)
            recipe = feed.recipes.get(feed.key[0])
            digest = recipe.timing_digest() if recipe else None
            for symbol, tf in feed.dirty:
                history = feed.histories.get((symbol, tf))
                if history and history.proof:
                    entries[prefix + symbol] = (history.closes[-1], _pack(history, feed.bases[tf], digest))
        if stats["restored_feeds"]:
            stats["cache_status"] = "restored"
        elif entries:
            stats["cache_status"] = "updated" if before else "created"
        if entries and not store.save(entries):
            stats["cache_status"] = store.status
        if store.error:
            _reason(stats, store.error)
        stats["cache_bytes_written"] = store.written_bytes
    finally:
        stats["cache_write_seconds"] += perf_counter() - start
