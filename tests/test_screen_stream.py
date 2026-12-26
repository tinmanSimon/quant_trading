"""Parity of incremental alphas with the full-series V1 calculator."""

import numpy as np
import polars as pl
import pytest

from research import Alpha, AlphaLibrary, ScreenLibrary
from research.factors import FactorRegistry, FactorSpec
from research.factors.registry import WindowWork
from research.screening.library import ScreenCatalog
from research.screening.stream import AlphaStream
from research.strategies.rules import FactorCalculator


def _calculator(alphas):
    screens = ScreenLibrary()
    screen = screens.create("test")
    screen.filter(Alpha(next(iter(alphas.definitions))) > 0)
    screen.show(*alphas.definitions)
    catalog = ScreenCatalog("alphas.py", "screens.py", alphas, screens, {})
    return FactorCalculator(catalog.resolve("test"))


def _frame(n):
    rng = np.random.default_rng(42)
    prices = rng.uniform(1, 200, n)
    return pl.DataFrame({
        "timestamp": np.arange(n).astype("datetime64[D]"), "symbol": "A",
        "open": prices * rng.uniform(.9, 1.1, n), "high": prices * 1.2, "low": prices * .8,
        "close": prices, "volume": rng.uniform(0., 1e5, n),
    })


def test_short_updates_keep_the_same_timestamp_bits_as_the_full_prefix():
    from research.screening.prefix import _rows

    frame = _frame(3).with_columns(pl.col("timestamp").cast(pl.Datetime("ms", "UTC")))
    available = np.array([True, False, True])
    observed = np.array([False, False, True])
    stamps = frame["timestamp"].to_physical().to_numpy().view(np.float64)
    prices = (frame[key].to_numpy() for key in ("open", "high", "low", "close", "volume"))
    expected = np.column_stack((stamps, *prices, available, observed))
    for sl in (slice(0, 1), slice(1, 3)):
        assert _rows(frame[sl], available[sl], observed[sl]).tobytes() == expected[sl].tobytes()


@pytest.mark.parametrize("period", [2, 7, 14, 20, 60])
def test_every_builtin_matches_v1_exactly_across_gaps_and_uneven_steps(period):
    library = AlphaLibrary()
    for definition in library.registry.definitions():
        name = definition.name
        size = 1 if name in {"open", "high", "low", "close", "volume"} else period
        library.add(name, name, "1d", size)
    calculator = _calculator(library)
    stream = AlphaStream(calculator, "1d")
    bars = _frame(541)
    available = np.ones(bars.height, bool)
    available[[0, 3, 5, 114, 115, 222, 351, 352, 353, 540]] = False
    ends = [0, 1, 2, 5, 9, 75, 96, 114, 115, 124, 219, 220, 247, 301, 352, 431, 539, 540, 541]
    chunks = [stream.advance(bars[i:j], available[i:j]) for i, j in zip(ends, ends[1:])]
    assert not stream.fallbacks
    for alias in library.definitions:
        full = calculator.values(bars, alias, available, {})
        np.testing.assert_array_equal(np.concatenate([c[alias] for c in chunks]), full, err_msg=alias)


def test_incremental_scalar_dependencies_calculate_each_ready_window_once():
    bars = _frame(30)
    calls = []
    library = AlphaLibrary()
    library.add("mean", "sma", "1d", 3)

    @library.custom("diff", "1d", 2, depends_on=["mean"])
    def diff(bars, inputs):
        calls.append(("diff", bars["timestamp"][-1]))
        return inputs["mean"][-1] - inputs["mean"][0]

    @library.custom("sum", "1d", 4, depends_on=["diff"])
    def recent(bars, inputs):
        calls.append(("sum", bars["timestamp"][-1]))
        return inputs["diff"].sum()

    calculator = _calculator(library)
    stream = AlphaStream(calculator, "1d")
    pieces = [stream.advance(bars[:20], None)]
    pieces.extend(stream.advance(bars[i:i+1], None) for i in range(20, len(bars)))
    assert not stream.fallbacks and stream._tail.height == 3
    assert len(set(calls)) == len(calls) == (30 - 3) + (30 - 6)
    values = {}
    for alias in library.definitions:
        inputs = {k: values[k] for k in calculator.dependencies.get(alias, ())}
        values[alias] = calculator.values(bars, alias, None, inputs)
        np.testing.assert_array_equal(np.concatenate([c[alias] for c in pieces]), values[alias])


def test_fragmented_prices_have_identical_reductions_on_replay_and_append():
    # A filtered daily feed had chunks of 5, 5, 5, 8. The final window
    # consisted of 2 + 8 rows in a full scan and 10 contiguous rows on append.
    steps = np.arange(23)
    close = 80 + steps * .015 + np.sin(steps / 3)
    bars = pl.DataFrame({"high": close + 1.6 + np.cos(steps / 3) * .2,
                         "low": close - 1., "close": close})
    fragmented = pl.concat([bars[:5], bars[5:10], bars[10:15], bars[15:]], rechunk=False)
    assert fragmented.n_chunks() == 4
    library = AlphaLibrary()

    @library.custom("range", "1d", 10)
    def relative_range(bars):
        return ((bars["high"] - bars["low"]) / bars["close"]).mean()

    expected = np.array([relative_range(bars.slice(i, 10)) for i in range(14)])
    reference = _calculator(library).values(fragmented, "range", None, {})
    assert reference[9:].tobytes() == expected.tobytes()
    calc = FactorCalculator(_calculator(library).strategy, window_work=WindowWork(adaptive=True))
    stream = AlphaStream(calc, "1d")
    first = stream.advance(fragmented.head(22), None)["range"]
    last = stream.advance(fragmented.tail(1), None)["range"]
    assert np.concatenate([first[9:], last]).tobytes() == expected.tobytes()
    assert (calc.window_work.batched, calc.window_work.individual) == (13, 1)


def test_short_advances_share_history_but_isolate_individual_callback_windows():
    bars = _frame(33)
    available = np.ones(bars.height, bool)
    available[21] = False
    library = AlphaLibrary()
    library.add("price", "close", "1d")

    @library.custom("higher", "1d", 3, depends_on=["price"])
    def higher(window, inputs):
        closes = window.drop_in_place("close")
        assert len(closes) == 3
        return None if closes[-1] < 60 else np.bool_(closes[-1] > inputs["price"][0])

    @library.custom("spread", "1d", 6, depends_on=["price"])
    def spread(window, inputs):
        assert window.height == 6
        return window["close"][-1] - inputs["price"][0]

    reference = _calculator(library)
    work = WindowWork(adaptive=True)
    stream = AlphaStream(FactorCalculator(reference.strategy, window_work=work), "1d")
    bounds = [0, 18, 19, 21, 23, 24, 26, 28, 29, 31, 33]
    chunks = [stream.advance(bars[i:j], available[i:j]) for i, j in zip(bounds, bounds[1:])]
    prices = reference.values(bars, "price", available, {})
    for alias in ("higher", "spread"):
        expected = reference.values(bars, alias, available, {"price": prices})
        actual = np.concatenate([chunk[alias] for chunk in chunks])
        np.testing.assert_array_equal(actual, expected)
    assert work.individual == (21 - 2) + (21 - 5) + (11 - 2) + (11 - 5)


def test_execution_metadata_distinguishes_history_from_batch_support():
    library = AlphaLibrary()
    library.add("price", "close", "1d")
    library.add("smooth", "sma", "1d", 5)

    @library.custom("mean", "1d", 3, depends_on=["price"])
    def mean(bars, inputs):
        return inputs["price"].mean()

    @library.custom("complex", "1d", 3)
    def complex_window(bars):
        return max(bars["close"].to_list())

    @library.series("run", "1d", warmup=1)
    def total(bars):
        return bars["volume"].cum_sum()

    info = _calculator(library).execution
    assert info["price"].kind == "native" and info["smooth"].kind == "stateful"
    assert info["mean"].kind == "window" and info["mean"].dependencies == ("price",)
    assert info["mean"].batch_from > 1
    assert info["complex"].kind == "window" and info["complex"].batch_from is None
    assert info["run"].kind == "series" and info["run"].batch_from is None


def test_registry_override_cannot_be_replaced_by_a_native_accumulator():
    class Override(FactorRegistry):
        def load(self, spec):
            return super().load(FactorSpec("sma", 5))

    library = AlphaLibrary()
    library.registry = Override()
    library.add("custom_average", "sma", "1d", 10)
    calc = _calculator(library)
    assert calc.execution["custom_average"].kind == "series"
    bars = _frame(30)
    stream = AlphaStream(calc, "1d")
    first = stream.advance(bars[:20], None)["custom_average"]
    last = stream.advance(bars[20:], None)["custom_average"]
    assert stream.fallbacks == {"custom_average"}
    full = calc.values(bars, "custom_average", None, {})
    np.testing.assert_array_equal(np.concatenate([first, last]), full)


def test_registry_fallback_only_replays_opaque_factor_and_resets_after_gap():
    bars = _frame(21)
    calls = []
    library = AlphaLibrary()

    class Accumulated:
        def __init__(self, spec):
            self.spec = spec

        def calculate(self, bars):
            calls.append(("opaque", len(bars)))
            return bars["close"].cum_sum()

    class Bounded(Accumulated):
        window_bounded = True

        def calculate(self, bars):
            calls.append(("bounded", len(bars)))
            return bars["close"].diff()

    library.registry.register("opaque", "1", Accumulated)
    library.registry.register("bounded", "1", Bounded)
    library.add("running", "opaque", "1d", 1)
    library.add("change", "bounded", "1d", 2)
    stream = AlphaStream(_calculator(library), "1d")
    stream.advance(bars[:18], None)
    assert not stream.fallbacks
    checkpoint = stream.fork()
    next_bar = checkpoint.advance(bars[18:19], None)
    assert next_bar["running"][0] == bars["close"].cum_sum()[18]
    assert next_bar["change"][0] == bars["close"].diff()[18]
    assert checkpoint.fallbacks == {"running"}
    assert calls == [("opaque", 18), ("bounded", 18), ("opaque", 19), ("bounded", 2)]
    restarted = stream.fork()
    out = restarted.advance(bars[18:], np.array([False, True, True]))
    assert calls[-2:] == [("opaque", 2), ("bounded", 2)]
    assert not restarted.fallbacks
    assert out["running"][-1] == bars["close"][-2] + bars["close"][-1]
    assert stream._tail.height == 18


def test_forks_can_advance_independently_and_recover_after_a_callback_error():
    bars = _frame(25)
    library = AlphaLibrary()
    library.add("price", "wilder_rsi", "1d", 5)
    library.add("mean", "sma", "1d", 4)

    @library.custom("check", "1d", 1, depends_on=["price"])
    def check(bars, inputs):
        if bars["close"][-1] == 1010.:
            raise RuntimeError("invalid input")
        return inputs["price"][-1]

    calc = _calculator(library)
    stream = AlphaStream(calc, "1d")
    stream.advance(bars[:20], None)
    other = stream.fork(calc)
    with pytest.raises(ValueError, match="invalid input"):
        other.advance(bars[20:21].with_columns(close=pl.lit(1010.)), None)
    split = [other.advance(bars[20:21], None), other.advance(bars[21:], None)]
    whole = stream.advance(bars[20:], None)
    for alias, values in whole.items():
        np.testing.assert_array_equal(np.concatenate([chunk[alias] for chunk in split]), values)
    assert AlphaStream(calc, "15m").advance(bars, None) == {}


def test_full_series_fallback_uses_only_last_ready_stretch_and_cached_upstream():
    library = AlphaLibrary()
    seen, lengths = [], []

    @library.custom("valid", "1d", 1)
    def valid(bars):
        value = bars["close"][-1]
        seen.append(value)
        return value if value != 99 else None

    @library.series("total", "1d", warmup=2, depends_on=["valid"])
    def total(bars, inputs):
        lengths.append(len(bars))
        return inputs["valid"].cum_sum()

    @library.custom("recent", "1d", 2, depends_on=["total"])
    def recent(bars, inputs):
        return inputs["total"].sum()

    prices = [1., 2., 3., 4., 99., 6., 7., 8., 9., 10., 11., 12.]
    bars = _frame(len(prices)).with_columns(close=pl.Series(prices))
    available = np.ones(len(prices), bool)
    available[8] = False
    stream = AlphaStream(_calculator(library), "1d")
    a = stream.advance(bars[:7], available[:7])
    assert lengths == [4, 2]
    b = stream.advance(bars[7:8], available[7:8])
    assert stream.fallbacks == {"total"} and lengths[-1] == 3
    c = stream.advance(bars[8:], available[8:])
    assert not stream.fallbacks and lengths == [4, 2, 3, 3]
    assert seen == prices[:8] + prices[9:]
    np.testing.assert_array_equal(np.concatenate([part["recent"] for part in (a, b, c)]),
                                  [np.nan, np.nan, 9, 16, np.nan, np.nan, np.nan, 34,
                                   np.nan, np.nan, np.nan, 54])
