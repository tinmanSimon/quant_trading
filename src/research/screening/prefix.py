"""Verify retained rows against a merged or replaced market file."""

from dataclasses import dataclass
from hashlib import sha256

import numpy as np


def _rows(frame, available, observed):
    # Preserve timestamp bits, OHLCV values and both kinds of missingness.
    # NumPy exposes canonical UTC timestamps in their original unit. Viewing
    # the bits directly avoids a Polars expression per one-bar update.
    stamps = frame["timestamp"].to_numpy()
    prices = (frame[name].to_numpy() for name in ("open", "high", "low", "close", "volume"))
    return np.column_stack((stamps.view(np.float64), *prices, available, observed))


@dataclass(frozen=True)
class Prefix:
    """One completed checksum per restored segment and one live accumulator.

    A digest alone cannot resume a running hashlib computation. Close the
    segment on disk and start the next one after restore. A replacement's
    prefix must match every segment at the original row boundaries.
    """

    segments: tuple
    count: int = 0
    current: object = None

    def export(self):
        if not self.count:
            return self.segments
        return (*self.segments, (self.count, self.current.digest()))

    def matches(self, frame, available, observed):
        parts = self.export()
        size = sum(count for count, _ in parts)
        if size > frame.height:
            return False
        rows = _rows(frame.head(size), available[:size], observed[:size])
        i = 0
        for count, digest in parts:
            if sha256(rows[i:i + count]).digest() != digest:
                return False
            i += count
        return True


def extend(previous, frame, available, observed):
    previous = previous or Prefix(())
    digest = previous.current.copy() if previous.current else sha256()
    digest.update(_rows(frame, available, observed))
    return Prefix(previous.segments, previous.count + frame.height, digest)
