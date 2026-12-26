"""Validated, worker-local array views and replay of C++ execution decisions."""

import ctypes as ct
from decimal import Decimal
from math import isfinite
from struct import Struct

import numpy as np

from research.errors import ResearchError
from research.profiling import measure
from research.signal_cache import BatchSignals

from . import native_build
from .execution import Fill, SHARE_QUANTUM, ZERO, fee

ENGINE_CHOICES = ("auto", "python", "native")
_MAX_COPY_BYTES = 64 << 20
_MAX_RANK_BYTES = 64 << 20


class _UnsupportedGrid(Exception):
    """The reference loop supports a wider range of input representations."""


def validate_engine(value):
    if value not in ENGINE_CHOICES:
        raise ResearchError("execution_engine must be 'auto', 'python' or 'native'.")


def python_only(engine, diagnostics, reason):
    if engine == "native":
        raise ResearchError(f"Native execution unavailable. {reason}")
    if diagnostics is not None:
        diagnostics["execution_engine_used"] = "python"
        if engine == "auto":
            diagnostics["engine_fallback"] = reason


# Matches engine.cpp. Each column is a contiguous view with an explicit length.
class _Series(ct.Structure):
    _fields_ = [("offset", ct.c_int64), ("length", ct.c_int64)] + [
        (name, ct.c_void_p) for name in (
            "open", "high", "low", "close", "volume", "buy", "sell_short",
            "exit_long", "exit_short", "screen", "ready", "observed")]


class _Config(ct.Structure):
    _fields_ = [(name, ct.c_int32) for name in (
        "symbols", "steps", "slots", "precision", "max_days", "trailing_initial", "retry")
    ] + [(name, ct.c_char_p) for name in (
        "cash", "fixed", "commission", "slippage", "minimum", "stop", "target", "trail")]


class _Result(ct.Structure):
    _fields_ = [(name, ct.c_void_p) for name in ("orders", "ends", "capacity", "owner")]


class _Scores(ct.Structure):
    _fields_ = [("values", ct.c_void_p), ("count", ct.c_int32), ("cursor", ct.c_int32)]


class _Candidate(ct.Structure):
    _fields_ = [("symbol", ct.c_int32), ("index", ct.c_int32), ("score", ct.c_double)]


class _Ranking(ct.Structure):
    """Keep per-account sparse scores and the replay buffer out of the shared grid."""

    _fields_ = [("scores", ct.POINTER(_Scores)), ("candidates", ct.POINTER(_Candidate)),
                ("capacity", ct.c_int32), ("higher", ct.c_int32),
                ("top_n", ct.c_int32), ("max_fills", ct.c_int32)]

    def __init__(self, schedule, ranking, scores):
        super().__init__()
        n = len(schedule.symbols)
        bits = schedule.entries
        tail = len(schedule.steps) % 8
        if tail and (bits[-1] >> tail).any():
            raise ValueError("Invalid padding in packed entry grid.")
        # Count before requesting scores. Cap temporary byte counts on wide,
        # long grids and reserve at most one replay row per raw signal bit.
        counts = np.zeros(n, dtype=np.int64)
        chunk = max(1, (1 << 20) // n)
        for start in range(0, len(bits), chunk):
            counts += np.bitwise_count(bits[start:start + chunk]).sum(axis=0, dtype=np.int64)
        total = int(counts.sum())
        if total * (8 + ct.sizeof(_Candidate)) + n * ct.sizeof(_Scores) > _MAX_RANK_BYTES:
            raise _UnsupportedGrid("The native ranking scores and candidates exceed the memory limit.")
        self.owners = []
        self.scores = (_Scores * n)()
        for j, values in enumerate(scores(schedule)):
            if j >= n:
                raise ValueError("Too many native ranking score vectors.")
            if (not isinstance(values, np.ndarray) or values.dtype != np.float64
                    or values.shape != (counts[j],) or not values.flags.c_contiguous or not values.flags.aligned):
                raise ValueError(f"Invalid native ranking scores for {schedule.symbols[j]}.")
            self.owners.append(values)
            self.scores[j] = _Scores(values.ctypes.data, len(values), 0)
        if len(self.owners) != n:
            raise ValueError("Missing native ranking score vectors.")
        self.rows = (_Candidate * total)()
        self.candidates = self.rows
        self.capacity = total
        self.higher = ranking.prefer == "higher"
        self.top_n = min(n, ranking.top_n or n)
        self.max_fills = min(n, ranking.max_fills or n)


_ORDER = Struct("=iiiiqq")
_ENDS = Struct("=iiii")
_CANDIDATE = Struct("=iid")
_REJECTIONS = ("", "no_reported_volume", "sale_proceeds_cannot_cover_fees",
               "below_minimum_trade_budget", "insufficient_cash")


class _Grid:
    """Keep the views alive, including any compacted non-contiguous columns."""

    def __init__(self, schedule, signals, readiness, observed):
        self.series = (_Series * len(schedule.symbols))()
        self.owners = []
        self.inactive = np.zeros(max(map(len, schedule.times.values())), dtype=np.bool_)
        inactive = self.inactive.ctypes.data
        copied = 0
        self.opens, self.closes = {}, {}
        self.quotes = {} if isinstance(signals, BatchSignals) else None

        def prices(column):
            nonlocal copied
            try:
                return column.to_numpy(allow_copy=False)
            except RuntimeError:
                copied += n * 8
                if copied > _MAX_COPY_BYTES:
                    raise _UnsupportedGrid("The native input views require over 64 MiB of private copies.")
                return column.to_numpy()

        def view(values, dtype):
            nonlocal copied
            if values is None:
                return None
            a = np.asarray(values)
            if a.shape != (n,):
                raise ValueError(f"Expected {n} execution values for {symbol}.")
            if dtype is np.bool_ and not a.strides[0] and not a[0]:
                return inactive
            if a.dtype != dtype or not a.flags.c_contiguous or not a.flags.aligned:
                copied += n * np.dtype(dtype).itemsize
                if copied > _MAX_COPY_BYTES:
                    raise _UnsupportedGrid("The native input views require over 64 MiB of private copies.")
                a = np.require(a, dtype=dtype, requirements=["C", "A"])
            self.owners.append(a)
            return a.ctypes.data

        for j, symbol in enumerate(schedule.symbols):
            frame = schedule.rows[symbol].frame
            n = len(schedule.times[symbol])
            source = signals[symbol]
            if hasattr(source, "exit_reason"):
                raise _UnsupportedGrid("Custom exit decisions require Python execution.")
            columns = [prices(frame[k]) for k in ("open", "high", "low", "close", "volume")]
            self.opens[symbol], self.closes[symbol] = columns[0], columns[3]
            flags = (source.long_entry, source.short_entry, source.exit_long, source.exit_short,
                     getattr(source, "screen_exit", None), readiness[symbol] if readiness else None,
                     observed[symbol] if observed else None)
            self.series[j] = _Series(schedule.offsets[symbol], n,
                                     *(view(a, np.float64) for a in columns),
                                     *(view(a, np.bool_) for a in flags))


def _clock(schedule):
    times = np.empty((len(schedule.steps), 3), dtype=np.int32)
    previous = None
    for step, (opened, closed) in enumerate(schedule.steps):
        if opened.date() != closed.date():
            return None
        if schedule.max_days is None:
            session, last = opened.date().toordinal(), False
        else:
            if opened.date() not in schedule.sessions:
                return None
            session, end = schedule.sessions[opened.date()]
            last = closed == end
        times[step] = session, last, previous == opened
        previous = closed
    return times


class Plan:
    """A sparse order stream. Copy before releasing the C++ owner, including on errors."""

    def __init__(self, result, schedule, grid, ranked=None):
        self.schedule, self.grid = schedule, grid
        self.reasons = (None, None, "stop_loss", "trailing_stop", "take_profit",
                        schedule.end_reason, "screen_failure", "signal")
        self.ends = ct.string_at(result.ends, len(schedule.steps) * _ENDS.size)
        _, _, orders, end = _ENDS.unpack_from(self.ends, -_ENDS.size)
        self.orders = memoryview(ct.string_at(result.orders, orders * _ORDER.size)) if orders else memoryview(b"")
        # The ranked buffer is Python-owned. Keep only its view, so all input
        # score columns can be released before replaying the account.
        self.ranked = memoryview(ranked).cast("B") if ranked is not None else None
        self.blocked = memoryview(ct.string_at(result.capacity, end * 4)
                                  if ranked is None and end else b"").cast("i")

    def events(self):
        symbols = self.schedule.symbols
        previous = blocked = 0
        for step, (opened, entries, closed, end) in enumerate(_ENDS.iter_unpack(self.ends)):
            self.step = step
            start, finish = self.schedule.steps[step]
            self.exits = _ORDER.iter_unpack(self.orders[previous * _ORDER.size:opened * _ORDER.size])
            self.capacity = self.blocked[blocked:end]
            if self.ranked is not None:
                self._candidates = self.ranked[blocked * _CANDIDATE.size:end * _CANDIDATE.size]
            items = [(symbols[j], i, action < 0, reject, requested, filled)
                     for j, i, action, reject, requested, filled in
                     _ORDER.iter_unpack(self.orders[opened * _ORDER.size:entries * _ORDER.size])]
            yield (start, 1, "open"), items
            self.exits = _ORDER.iter_unpack(self.orders[entries * _ORDER.size:closed * _ORDER.size])
            yield (finish, 0, "close"), ()
            previous, blocked = closed, end

    def ranked_candidates(self):
        """Include non-attempted choices and missing scores even on a full account."""
        symbols = self.schedule.symbols
        for j, index, score in _CANDIDATE.iter_unpack(self._candidates):
            yield symbols[j], abs(index), "short" if index < 0 else "long", score if isfinite(score) else None

    def triggers(self, positions, phase):
        for j, i, action, rejection, _, _ in self.exits:
            symbol = self.schedule.symbols[j]
            position = positions[symbol]
            reason = self.reasons[abs(action)]
            if phase == "open":
                threshold = Decimal(str(self.grid.opens[symbol].item(i)))
            elif abs(action) in (2, 3, 4):
                threshold = Decimal(position["win_price_exact" if action == 4 else "stop_price_exact"])
            else:
                threshold = Decimal(str(self.grid.closes[symbol].item(i)))
            yield (symbol, i, position, threshold, reason,
                   "inconclusive" if action < 0 else None, _REJECTIONS[rejection])

    def capacity_orders(self):
        symbols, offsets = self.schedule.symbols, self.schedule.offsets
        for signed in self.capacity:
            symbol = symbols[abs(signed) - 1]
            yield symbol, self.step + offsets[symbol], "short" if signed < 0 else "long"

    def quotes(self):
        # Only the market quote can repeat across accounts. Cash, ordering,
        # eligibility, and the set of rejected orders are always private.
        cache = self.grid.quotes
        symbols, offsets = self.schedule.symbols, self.schedule.offsets
        base = self.step * len(symbols)
        for signed in self.capacity:
            key = base + abs(signed)
            if signed < 0:
                key = -key
            quote = cache.get(key) if cache is not None else None
            if quote is None:
                symbol = symbols[abs(signed) - 1]
                opened = self.grid.opens[symbol].item(self.step + offsets[symbol])
                quote = (symbol, "sell" if signed < 0 else "buy", "short" if signed < 0 else "long",
                         opened, str(Decimal(str(opened))))
                if cache is not None and len(cache) < 150_000:
                    cache[key] = quote
            yield quote


def entry_fill(item, cash, budget, opened, settings, price_factor, fixed_fee):
    """Project native share units onto the reference ledger's Decimal scales."""
    _, _, short, rejection, requested, actual = item
    if settings.fractional_shares:
        if requested or short:
            requested *= SHARE_QUANTUM
        if actual or (short and rejection != 1):
            actual *= SHARE_QUANTUM
    price = opened * price_factor if short or requested else opened
    fees = ZERO
    remaining = budget
    if actual or (short and rejection != 1):
        notional = actual * price
        if actual:
            fees = fixed_fee if fixed_fee is not None else fee(notional, settings)
        remaining = budget - (actual * opened if short else notional) - fees
    # Even a rejected order can extend the cash exponent via a repeating budget.
    cash = cash - (budget - remaining)
    status = "rejected" if not actual else "filled" if actual == requested else "reduced"
    reason = (_REJECTIONS[rejection] or "insufficient_cash" if not actual else
              "affordability_limit" if status == "reduced" else "")
    return Fill("sell" if short else "buy", requested, actual, price, fees, cash,
                -actual if short else actual, status, reason)


def prepare(engine, diagnostics, schedule, signals, settings, allocation, slots, stop, target, trail,
            trailing_initial, readiness, observed, *, ranking=None, scores=None):
    def fallback(reason):
        return python_only(engine, diagnostics, reason)

    if engine == "python":
        return fallback(None)
    if schedule is None or hasattr(signals, "decide") or allocation != "holding_slots":
        return fallback("Native execution requires prepared signals and holding_slots allocation.")
    if max(slots, schedule.max_days or 0, len(schedule.symbols), len(schedule.steps),
           max(map(len, schedule.times.values()))) >= 2**31 or ct.sizeof(ct.c_int) != 4:
        return fallback("The account exceeds native indexing limits.")
    library = native_build.load_library()
    if library is None:
        return fallback(native_build.load_error())
    if not hasattr(library, "qt_run") or not hasattr(library, "qt_free"):
        return fallback("The native library is missing its execution functions.")
    if ranking is not None and not hasattr(library, "qt_run_ranked"):
        return fallback("The native library does not support ranked entries.")
    with measure("native_inputs"):
        clock = _clock(schedule)
        if clock is None:
            return fallback("Execution bars must use a supported session clock.")
        grid = signals.native_grid if isinstance(signals, BatchSignals) else None
        if grid is None:
            try:
                grid = _Grid(schedule, signals, readiness, observed)
            except _UnsupportedGrid as error:
                return fallback(str(error))
            if isinstance(signals, BatchSignals):
                signals.native_grid = grid
        bits = schedule.entries
        if (bits.dtype != np.uint8 or not bits.flags.c_contiguous
                or bits.shape != ((len(clock) + 7) // 8, len(schedule.symbols))):
            raise ValueError("Invalid packed entry grid.")
        rank = None
        if ranking is not None:
            try:
                rank = _Ranking(schedule, ranking, scores)
            except _UnsupportedGrid as error:
                return fallback(str(error))
            except MemoryError:
                return fallback("Insufficient memory for native ranking scores and candidates.")
        values = (settings.initial_cash, settings.commission_fixed, settings.commission_bps / 10000,
                  settings.slippage_bps / 10000, settings.minimum_trade_budget, stop, target, trail)
        config = _Config(len(schedule.symbols), len(clock), slots, 8 if settings.fractional_shares else 0,
                         schedule.max_days or 0, trailing_initial, bool(readiness),
                         *(None if v is None else str(v).encode("ascii") for v in values))
    with measure("native_execution"):
        run = library.qt_run if rank is None else library.qt_run_ranked
        signature = [ct.POINTER(_Config), ct.POINTER(_Series), ct.c_void_p, ct.c_void_p, ct.POINTER(_Result)]
        if rank is not None:
            signature.append(ct.POINTER(_Ranking))
        run.argtypes = signature
        run.restype = ct.c_int
        library.qt_free.argtypes = [ct.c_void_p]
        library.qt_free.restype = None
        result = _Result()
        try:
            args = (ct.byref(config), grid.series, clock.ctypes.data, bits.ctypes.data, ct.byref(result))
            status = run(*args) if rank is None else run(*args, ct.byref(rank))
            if status == 1:
                return fallback("The account exceeds native numeric or event limits.")
            if status == 2:
                return fallback("Insufficient memory for the native order stream.")
            if status == 4:
                raise ValueError("Long and short entry signals cannot both be true on one bar.")
            if status:
                raise ResearchError("Unexpected native execution failure.")
            plan = Plan(result, schedule, grid, rank.rows if rank is not None else None)
        finally:
            if result.owner:
                library.qt_free(result.owner)
        if diagnostics is not None:
            diagnostics["execution_engine_used"] = "native"
        return plan
