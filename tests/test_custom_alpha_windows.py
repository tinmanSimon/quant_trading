"""Verify custom alpha boundaries at the same clocks used by strategy rules."""

import numpy as np
import polars as pl
import pytest

from research import Alpha, AlphaLibrary, Strategy, load_files
from research.factors import FactorSpec
from research.strategies.rules import FactorStore, prepare_signals
from test_rule_availability import feed


def _worker(library, name):
    strategy = Strategy("test", timeframe="15m")
    strategy.buy_when(Alpha(name) > 0)
    return strategy.compile(library.definitions, library.registry)


@pytest.mark.parametrize("lookback", [1, 3, 5])
def test_window_matches_slices_and_ignores_both_older_and_future_prices(lookback):
    library = AlphaLibrary()

    @library.custom("distance", "15m", lookback=lookback)
    def distance(bars):
        close = bars["close"]
        return close[-1] - close.mean()

    worker = _worker(library, "distance")

    def evaluate(prices):
        data = feed({"A": prices})
        frame = data.frames["A"]
        expected = np.full(len(prices), np.nan)
        for end in range(lookback, len(prices) + 1):
            expected[end - 1] = distance(frame.slice(end - lookback, lookback))
        values = FactorStore(worker, {"15m": data}).factor("A", "distance").values
        np.testing.assert_array_equal(values, expected)
        signals = prepare_signals(worker, {"15m": data})["A"]
        np.testing.assert_array_equal(signals.long_entry, expected > 0)
        return values

    prices = [10, 12, 8, 15, 11, 16, 13, 17]
    original = evaluate(prices)
    np.testing.assert_array_equal(evaluate(prices + [1e18, 2])[:len(prices)], original)
    np.testing.assert_array_equal(evaluate([1e18] + prices[1:])[lookback:], original[lookback:])


def test_arbitrary_python_sees_only_exact_aligned_windows_once_per_ready_bar():
    library = AlphaLibrary()
    seen = []

    @library.custom("close", "15m", lookback=2)
    def previous(bars):
        return bars["close"][0]

    @library.custom("streak", "15m", lookback=3, depends_on=["close"])
    def streak(bars, inputs):
        current, previous = bars["close"].to_list(), inputs["close"].to_list()
        seen.append((current, previous))
        count = 0
        for price, prior in zip(reversed(current), reversed(previous), strict=True):
            if price <= prior:
                break
            count += 1
        return count

    worker = _worker(library, "streak")
    assert worker.lookbacks == {"15m": 4}
    data = feed({"A": [1, 3, 2, 4, 5, 6, 1]})
    values = FactorStore(worker, {"15m": data}).factor("A", "streak").values
    np.testing.assert_array_equal(values, [np.nan, np.nan, np.nan, 1, 2, 3, 0])
    assert seen == [
        ([3, 2, 4], [1, 3, 2]), ([2, 4, 5], [3, 2, 4]),
        ([4, 5, 6], [2, 4, 5]), ([5, 6, 1], [4, 5, 6]),
    ]


def test_series_warmup_and_downstream_window_restart_at_bad_inputs_and_gaps():
    library = AlphaLibrary()

    @library.custom("valid", "15m", lookback=1)
    def valid(bars):
        price = bars["close"][-1]
        return np.inf if price == 99 else price

    @library.series("total", "15m", warmup=2, depends_on=["valid"])
    def total(bars, inputs):
        return inputs["valid"].cum_sum()

    @library.custom("recent", "15m", lookback=2, depends_on=["total"])
    def recent(bars, inputs):
        return inputs["total"].sum()

    worker = _worker(library, "recent")
    assert worker.lookbacks == {"15m": 3}
    data = feed({"A": [1, 2, 3, 4, 99, 5, 6, 7, 100, 8, 9, 10]}, gaps=[8])
    store = FactorStore(worker, {"15m": data})
    na = np.nan
    np.testing.assert_array_equal(store.factor("A", "total").values,
                                  [na, 3, 6, 10, na, na, 11, 18, na, na, 17, 27])
    np.testing.assert_array_equal(store.factor("A", "recent").values,
                                  [na, na, 9, 16, na, na, na, 29, na, na, na, 44])


def test_old_vectorized_decorator_points_to_explicit_series_api():
    library = AlphaLibrary()
    with pytest.raises(ValueError, match="series"):
        library.custom("old", "15m", 2, vectorized=True)(lambda bars: bars["close"].cum_sum())
    assert not library.definitions


@pytest.mark.parametrize("size", [0, -1, True, 1.5, None])
def test_invalid_history_fails_before_registering_an_alpha(size):
    library = AlphaLibrary()
    with pytest.raises(ValueError, match="lookback"):
        library.custom("price", "15m", lookback=size)
    with pytest.raises(ValueError, match="warmup"):
        library.series("price", "15m", warmup=size)
    assert not library.definitions


def test_example_alphas_are_batched_and_match_their_previous_calculations():
    catalog = load_files("examples/alphas.py", "examples/strategies.py")

    def example(name):
        config = catalog.alphas[name]
        calculation = catalog.registry.load(FactorSpec(config["name"], config["lookback"]))
        assert calculation.plan is not None
        return calculation

    close = np.random.default_rng(42).uniform(3, 150, 100)
    bars = pl.DataFrame({"high": close + 2, "low": close - 1, "close": close})
    ranges = example("mean_range").calculate(bars)
    expected = []
    for window in (bars.slice(i, 10) for i in range(len(bars) - 9)):
        expected.append(((window["high"] - window["low"]) / window["close"]).mean())
    assert ranges.head(9).null_count() == 9
    assert ranges.slice(9).to_numpy().tobytes() == np.array(expected).tobytes()

    fast, slow = bars["high"], bars["low"]
    spread = example("sma_spread_15m").calculate(
        bars, inputs={"sma_15m_10": fast, "sma_15m_20": slow})
    assert spread.to_numpy().tobytes() == (fast / slow - 1).to_numpy().tobytes()


@pytest.mark.parametrize("kind", ["window", "series"])
def test_result_shape_must_match_the_selected_api(kind):
    library = AlphaLibrary()
    if kind == "window":
        library.custom("bad", "15m", lookback=2)(lambda bars: bars["close"])
    else:
        library.series("bad", "15m", warmup=2)(lambda bars: bars["close"].head(1))
    data = feed({"A": [1, 2, 3]})
    store = FactorStore(_worker(library, "bad"), {"15m": data})
    with pytest.raises(ValueError, match="bad"):
        store.factor("A", "bad")
