"""Lightweight XNYS execution clock for precomputed multi-timeframe signals."""

from collections.abc import Mapping

import numpy as np
import polars as pl

from research.availability import is_bar_suffix
from research.instruments import Instrument, expected_bars
from research.signal_cache import BatchSignals

from .engine import _bound, _execution_frame


class _Rows:
    """Materialize only candidate or held bars, not a dict per input row."""

    __slots__ = ("frame", "_index", "_row", "_opens")

    def __init__(self, frame):
        self.frame = frame
        self._index = self._row = self._opens = None

    def opening_price(self, index):
        """A capacity rejection needs only the canonical Float64 open."""
        if self._opens is None:
            self._opens = self.frame["open"]
        return self._opens.item(index)

    def __getitem__(self, index):
        # A held bar is visited for exits, entries and valuation. Keep only
        # that ticker's latest materialized row, private to this simulation.
        if self._index != index:
            self._row = self.frame.row(index, named=True)
            self._index = index
        return self._row


def _clock(calendar, stamps, daily):
    if isinstance(calendar, Mapping):
        try:
            intervals = [calendar[label] for label in stamps]
        except KeyError as exc:
            raise ValueError(f"Missing calendar times for {exc}.") from None
    else:
        if not daily and any(bar.timestamp != bar.open for bar in calendar):
            raise ValueError("Intraday execution bars must be labeled at their open.")
        intervals = [(bar.open, bar.close) for bar in calendar]
    pairs = [(_bound(a, "bar open"), _bound(b, "bar close")) for a, b in intervals]
    for i, (opened, closed) in enumerate(pairs):
        if opened >= closed or (i and pairs[i - 1][1] > opened):
            raise ValueError("Execution bars must have positive durations and cannot overlap.")
    return pairs


def _flags(signals, height):
    fields = ["long_entry", "short_entry", "exit_long", "exit_short"]
    if hasattr(signals, "screen_exit"):
        fields.append("screen_exit")
    for field in fields:
        values = np.asarray(getattr(signals, field))
        if values.shape != (height,) or values.dtype != np.bool_:
            raise ValueError(f"{field} requires one boolean per execution bar.")
        yield values


class SignalSchedule:
    """Run one clock across all tickers, retaining one bit per possible entry.

    Only symbols with a position or an entry request are visited at each
    calendar event. The number of bars in a frame can vary by ticker due to
    warm-up and effective start. Indices always address that ticker's own frame.
    """

    def __init__(self, frames, strategy, signals, start, end, bar_times, effective_starts):
        # The batch binds these signals to exactly one validated clock, window,
        # warm-up and universe. Row cursors and holding policies stay private.
        if isinstance(signals, BatchSignals) and signals.grid is not None:
            (self.symbols, self.times, self.warmup, self.offsets, self.steps,
             self.previous_close, self.entries) = signals.grid
            self.rows = {s: _Rows(frames[s]) for s in self.symbols}
        else:
            self._prepare_grid(frames, strategy, signals, start, end, bar_times, effective_starts)
            if isinstance(signals, BatchSignals):
                self.entries.setflags(write=False)
                signals.grid = (self.symbols, self.times, self.warmup, self.offsets, self.steps,
                                self.previous_close, self.entries)

        self.max_days = strategy.max_holding_days if strategy.allow_overnight else 1
        self.end_reason = "max_holding_days" if strategy.allow_overnight else "session_close"
        if self.max_days is not None:
            sessions = expected_bars(Instrument("XNYS"), timeframe="1d",
                                     start=start.replace(hour=0, minute=0, second=0, microsecond=0), end=end)
            self.sessions = {bar.open.date(): (i, bar.close) for i, bar in enumerate(sessions)}

    def _prepare_grid(self, frames, strategy, signals, start, end, bar_times, effective_starts):
        dynamic = hasattr(signals, "decide")
        if not frames or (not dynamic and set(frames) != set(signals)) or bar_times is None or not frames.keys() <= bar_times.keys():
            raise ValueError("Provide calendar times and prepared signals for every ticker.")
        self.symbols = sorted(frames)
        self.rows, self.times, self.warmup, self.offsets = {}, {}, {}, {}
        # XNYS preflight allows missing prefixes only. Use views into a
        # single clock so a late IPO doesn't require its own timestamp map.
        longest = max(frames, key=lambda s: frames[s].height)
        grid = bar_times[longest]
        daily = strategy.execution_timeframe == "1d"
        pairs = _clock(grid, frames[longest]["timestamp"], daily)
        checked = {(id(grid), len(pairs))}
        clock = np.asarray(pairs, dtype=object)
        labels = pl.Series([a.replace(hour=0, minute=0, second=0, microsecond=0) if daily else a for a, _ in pairs], dtype=pl.Datetime("us", "UTC"))
        begin = last = labels.search_sorted(end, side="left")
        if not last or pairs[last - 1][1] > end:
            raise ValueError("No complete execution grid in the requested interval.")
        for symbol in self.symbols:
            frame = _execution_frame(frames, symbol)
            if frame.is_empty() or not (frame["symbol"] == symbol).all(ignore_nulls=False):
                raise ValueError("Portfolio frame must contain exactly its keyed ticker.")
            self.rows[symbol] = _Rows(frame)
            calendar = bar_times[symbol]
            stamps = frame["timestamp"].cast(labels.dtype)
            offset = len(pairs) - frame.height
            key = id(calendar), frame.height
            # Suffixes containing the exact bars already checked above need
            # only their frame labels verified. Validate other calendars in full.
            if (offset < 0 or not stamps.equals(labels.slice(offset))
                    or (key not in checked and not is_bar_suffix(grid, calendar, offset)
                        and _clock(calendar, stamps, daily) != pairs[offset:])):
                raise ValueError(f"{symbol} execution timestamps differ from the calendar grid.")
            checked.add(key)
            self.times[symbol] = clock[offset:]
            effective = _bound(effective_starts.get(symbol, start), "effective start")
            if not start <= effective < end:
                raise ValueError("Effective ticker start must lie within the backtest interval.")
            first = stamps.search_sorted(effective.replace(hour=0, minute=0, second=0, microsecond=0) if daily else effective, side="left")
            if first + offset >= last:
                raise ValueError(f"No execution bars for {symbol} in the requested interval.")
            if first < strategy.lookback:
                raise ValueError(f"Backtest requires {strategy.lookback} completed warm-up bars for {symbol}.")
            self.offsets[symbol], self.warmup[symbol] = offset, first
            begin = min(begin, first + offset)

        self.steps = pairs[begin:last]
        self.previous_close = pairs[begin - 1][1]
        if dynamic:
            self.offsets = {s: begin - offset for s, offset in self.offsets.items()}
        else:
            self.entries = np.empty(((len(self.steps) + 7) // 8, len(self.symbols)), dtype=np.uint8)
            mask = np.empty(len(self.steps), dtype=np.bool_)
            for column, symbol in enumerate(self.symbols):
                long, short, *_ = _flags(signals[symbol], len(self.times[symbol]))
                if short.any() and not strategy.enable_shorts:
                    raise ValueError("Short entries require enable_shorts.")
                first = self.warmup[symbol]
                offset = self.offsets[symbol]
                self.offsets[symbol] = begin - offset
                mask.fill(False)
                previous = slice(first - 1, last - offset - 1)
                mask[first + offset - begin:] = long[previous] | short[previous]
                self.entries[:, column] = np.packbits(mask, bitorder="little")
            # Never carry a stale entry over a session boundary. Exit signals
            # remain valid at the next session open for positions held overnight.
            for i in range(begin, last):
                if not daily and pairs[i - 1][1] != pairs[i][0]:
                    bit = i - begin
                    self.entries[bit // 8] &= 255 ^ (1 << (bit % 8))

    def holding_exit(self, position, stamp):
        """Use actual closes (including half days), never a truncated test cutoff."""
        if self.max_days is not None:
            start_index, _ = self.sessions[position["entry_timestamp"].date()]
            index, close = self.sessions[stamp.date()]
            elapsed = index - start_index
            # A rejected close (e.g. zero volume) remains due on the next open.
            if elapsed >= self.max_days or (elapsed == self.max_days - 1 and stamp == close):
                return self.end_reason
        return None

    def __len__(self):
        return 2 * len(self.steps)

    def events(self, positions, decide=None):
        for i, (opened, closed) in enumerate(self.steps):
            names = set(positions)
            if decide is not None:
                # The completed preceding bar is the last information a
                # callback may use. Price and volume of this open are private.
                previous = self.steps[i - 1][1] if i else self.previous_close
                names.update(decide(previous, opened))
            else:
                wanting = np.flatnonzero(self.entries[i // 8] & (1 << (i % 8)))
                names.update(self.symbols[j] for j in wanting)
            yield (opened, 1, "open"), [(s, i + self.offsets[s]) for s in sorted(names)]
            # The ledger may have opened or closed positions during the open.
            yield (closed, 0, "close"), [(s, i + self.offsets[s]) for s in sorted(positions)]

