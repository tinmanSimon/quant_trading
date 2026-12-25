"""Transport a validated batch to worker processes without copying its price arrays.

The caller owns a private temporary directory until all workers have exited.
Only the parent writes the run manifest. Workers need the plan windows and
the inputs to strategy_snapshot(), not the catalog or adjustment recipes.
"""

from pathlib import Path
import pickle

import numpy as np
import polars as pl
import pyarrow as pa

from .datasets import DatasetSnapshot
from .multi_timeframe import _BatchSnapshot


def _worker_manifest(feed):
    source = feed.manifest
    fields = ("timeframe", "start", "end", "lookback", "layer", "research_mode",
              "price_basis", "return_basis", "pipeline_id", "skip_initial_missing_bars",
              "skip_problematic_tickers", "trade_valid_stretches", "fill_isolated_intraday_bars")
    manifest = {k: source[k] for k in fields if k in source}
    if "pipeline_id" in source:
        # _feed_metadata normally copies the auxiliary recipes to the
        # primary manifest. The complete copy stays with the parent.
        manifest["processors"] = None
    if feed.observed:
        # _bounds needs only membership to distinguish an actual partial
        # aggregate from a synthetic leading price in a shorter history.
        manifest["partial_bars"] = dict.fromkeys(source.get("partial_bars", ()))
    elif "synthetic_bars" in source:
        manifest["synthetic_bars"] = source["synthetic_bars"]
    return manifest


def _dump_feed(feed, path):
    # Preflight uses one session calendar and only trims missing prefixes.
    # Keep one grid, even when thousands of tickers have different starts.
    grid = max(feed.bars.values(), key=len)
    sizes = {}
    with path.with_suffix(".arrow").open("xb") as stream:
        schema = next(iter(feed.frames.values())).to_arrow(compat_level=pl.CompatLevel.newest()).schema
        with pa.ipc.new_file(stream, schema) as writer:
            for symbol, frame in feed.frames.items():
                if feed.bars[symbol] != grid[-frame.height:]:
                    raise ValueError(f"{symbol} has an inconsistent batch calendar.")
                # Keep ticker and chunk boundaries intact for custom alphas.
                batches = frame.to_arrow(compat_level=pl.CompatLevel.newest()).to_batches()
                sizes[symbol] = len(batches)
                for batch in batches:
                    writer.write_batch(batch)
    if feed.availability:
        with path.with_suffix(".masks").open("xb") as stream:
            for symbol in sizes:
                stream.write(feed.availability[symbol])
                stream.write(feed.observed[symbol])
    return _worker_manifest(feed), grid, sizes, bool(feed.availability)


def dump_snapshot(snapshot: _BatchSnapshot, directory: Path) -> None:
    """Write the preflight frames once per batch in uncompressed IPC format."""
    root = directory / "market"
    root.mkdir(mode=0o700, parents=True)
    feeds = [snapshot, *snapshot.additional_feeds.values()]
    index = [_dump_feed(feed, root / str(i)) for i, feed in enumerate(feeds)]
    with (root / "index").open("xb") as stream:
        pickle.dump((snapshot.plans, snapshot.effective_starts, index), stream, protocol=5)


def _load_feed(path, manifest, grid, sizes, masked):
    frames, bars, grids, availability, observed = {}, {}, {}, {}, {}
    if masked:
        masks = np.memmap(path.with_suffix(".masks"), dtype=bool, mode="r")
    offset = batch = 0
    # Arrow buffers keep the mapping alive for all Polars views, including
    # slices. No open writer or dataset handle is inherited from the parent.
    with pa.memory_map(str(path.with_suffix(".arrow")), "r") as source:
        reader = pa.ipc.open_file(source)
        for symbol, count in sizes.items():
            chunks = [reader.get_batch(j) for j in range(batch, batch + count)]
            frame = pl.from_arrow(chunks, rechunk=False)
            batch += count
            frames[symbol] = frame
            n = frame.height
            if not 0 < n <= len(grid):
                raise ValueError(f"{symbol} has an inconsistent snapshot length.")
            if n not in grids:
                grids[n] = grid[-n:]
            bars[symbol] = grids[n]
            if masked:
                availability[symbol] = masks[offset:offset + n]
                observed[symbol] = masks[offset + n:offset + 2 * n]
                offset += 2 * n
        if batch != reader.num_record_batches or (masked and offset != masks.size):
            raise ValueError("Inconsistent snapshot batch or mask counts.")
    return dict(frames=frames, bars=bars, availability=availability, observed=observed, manifest=manifest)


def load_snapshot(directory: Path) -> _BatchSnapshot:
    """Map one private, parent-created snapshot per worker. Never load a saved run here."""
    root = directory / "market"
    with (root / "index").open("rb") as stream:
        plans, starts, index = pickle.load(stream)
    primary, *others = [_load_feed(root / str(i), *entry) for i, entry in enumerate(index)]
    additional = {feed["manifest"]["timeframe"]: DatasetSnapshot(**feed, effective_starts=starts)
                  for feed in others}
    return _BatchSnapshot(**primary, effective_starts=starts, additional_feeds=additional, plans=plans)
