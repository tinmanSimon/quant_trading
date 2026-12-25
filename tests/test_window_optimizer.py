"""Batching must preserve each independent Polars window, down to Float64 bits."""

import numpy as np
import polars as pl
import pytest

from research.factors import FactorRegistry, FactorSpec, registry, windows


def _mean(bars):
    return bars["close"].mean()


def _maximum(bars):
    return bars["close"].max()


def _minimum(bars):
    return bars["close"].min()


def _variance(bars):
    return bars["close"].var()


def _deviation(bars):
    return bars["close"].std()


def _median(bars):
    return bars["close"].median()


def _sum(bars):
    return bars["close"].sum()


def _range(bars):
    return ((bars["high"] - bars["low"]) / bars["high"]).mean()


def _relative(bars, inputs):
    """Keep inputs with raw column names separate from the bars."""
    fast = inputs["close"]
    slow = inputs["slow"]
    return fast[-1] / slow[0] - 1 + 2 * bars["close"][-2]


@pytest.mark.parametrize("n", [7, 23])
@pytest.mark.parametrize("fn", [_mean, _maximum, _minimum, _variance, _deviation, _median, _sum, _range, _relative])
def test_batched_result_matches_independent_windows_across_chunk_boundaries(monkeypatch, fn, n):
    rng = np.random.default_rng(744)
    prices = rng.normal(size=205)
    prices[41:44] = [1e18, 3.5, -1e18]
    prices[91:115] = -0.0
    frame = pl.DataFrame({"close": prices, "high": rng.uniform(2, 4, len(prices)), "low": prices})
    inputs = {"close": frame["high"] * 3, "slow": frame["high"]} if fn is _relative else {}
    expected = []
    for i in range(len(prices) - n + 1):
        bars = frame.slice(i, n)
        sliced = {k: v.slice(i, n) for k, v in inputs.items()}
        expected.append(fn(bars, sliced) if inputs else fn(bars))

    plan = windows.window_plan(fn)
    assert plan is not None
    for limit in (1024, 4096):
        monkeypatch.setattr(windows, "_BATCH_VALUES", limit)
        result = windows.batch_windows(plan, frame, inputs, n, "test")
        assert result is not None and result.name == "test"
        assert result.dtype == pl.Float64 and result.head(n - 1).null_count() == n - 1
        assert result.slice(n - 1).to_numpy().tobytes() == np.asarray(expected).tobytes()


def _calculation(callback):
    factors = FactorRegistry()
    factors.register_window("test", "1", callback)
    return factors.load(FactorSpec("test", 2))


def test_registry_batches_supported_prices_and_falls_back_on_nulls(monkeypatch):
    batched = []

    def observe(*args, **kwargs):
        result = windows.batch_windows(*args, **kwargs)
        batched.append(result is not None)
        return result

    monkeypatch.setattr(registry, "batch_windows", observe)
    calculation = _calculation(_mean)
    complete = pl.DataFrame({"close": [2., 4., 8.]})
    incomplete = pl.DataFrame({"close": [2., None, 8.]})
    assert calculation.calculate(complete).to_list() == [None, 3., 6.]
    assert calculation.calculate(incomplete).to_list() == [None, 2., 8.]
    assert batched == [True, False]


def test_registering_windows_never_probes_the_callback():
    seen = []

    def observe(bars):
        seen.append(bars["close"].to_list())
        return bars["close"].mean()

    calculation = _calculation(observe)
    assert not seen
    assert calculation.calculate(pl.DataFrame({"close": [2., 4., 8.]})).to_list() == [None, 3., 6.]
    assert seen == [[2., 4.], [4., 8.]]


def test_changed_source_cannot_replace_the_live_calculation(monkeypatch):
    def live(bars):
        return bars["close"].mean()

    monkeypatch.setattr(windows.inspect, "getsource", lambda fn: 'def live(bars): return bars["close"].max()')
    assert windows.window_plan(live) is None
    calculation = _calculation(live)
    assert calculation.calculate(pl.DataFrame({"close": [2., 4.]})).to_list() == [None, 3.]


def test_changed_index_type_cannot_turn_an_invalid_callback_into_a_valid_one(monkeypatch):
    def live(bars):
        return bars["close"][1.0]

    monkeypatch.setattr(windows.inspect, "getsource", lambda fn: 'def live(bars): return bars["close"][1]')
    assert windows.window_plan(live) is None
    with pytest.raises(TypeError):
        _calculation(live).calculate(pl.DataFrame({"close": [2., 4.]}))


def test_optimization_cannot_bypass_a_required_callback_argument():
    def requires_inputs(bars, inputs):
        return bars["close"].mean()

    with pytest.raises(TypeError, match="inputs"):
        _calculation(requires_inputs).calculate(pl.DataFrame({"close": [2., 4.]}))


def _ratio(bars):
    return bars["close"][-1] / bars["close"][0]


def _out_of_bounds(bars):
    return bars["close"][2]


@pytest.mark.parametrize(("callback", "error"), [(_ratio, ZeroDivisionError), (_out_of_bounds, IndexError)])
def test_failed_batch_uses_python_window_error(callback, error):
    frame = pl.DataFrame({"close": [3., 0., 4.]})
    plan = windows.window_plan(callback)
    assert plan is not None
    assert windows.batch_windows(plan, frame, None, 2, "test") is None
    with pytest.raises(error):
        _calculation(callback).calculate(frame)
