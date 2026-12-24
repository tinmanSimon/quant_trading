"""One validation per native clock with independent strategy warm-ups."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import numpy as np
import pytest

from research import Research, ResearchError, UnifiedStrategy
from research import multi_timeframe as mtf
from test_mtf_research import _at, _feed, _strategy


def _snapshot(app, strategies, symbols=("A",), **kwargs):
    inputs = mtf.combined_inputs(strategies)
    options = dict(start=_at(11), end=_at(13), calendar="XNYS", as_of=None, layer="raw",
                   pipeline_id=None, provider="massive", research_mode="strict",
                   skip_initial_missing_bars=False, skip_problematic_tickers=False, trading_period="regular")
    return app._snapshot(symbols, inputs, **{**options, **kwargs})


def _single(tf, n):
    return UnifiedStrategy(execution_timeframe=tf,
                           factors=[dict(id="mean", name="sma", lookback=n)],
                           rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="mean", value=0))])


def _equals(actual, standalone):
    assert actual.effective_starts == standalone.effective_starts
    assert actual.manifest.get("entry_windows") == standalone.manifest.get("entry_windows")
    for key in ("first_execution_open", "lookbacks", "alignment", "timeframe", "start", "end"):
        assert actual.manifest[key] == standalone.manifest[key]
    assert actual.additional_feeds.keys() == standalone.additional_feeds.keys()
    for symbol in standalone.frames:
        assert actual.frames[symbol].equals(standalone.frames[symbol])
        assert actual.bars[symbol] == standalone.bars[symbol]
        if standalone.entry_readiness:
            np.testing.assert_array_equal(actual.entry_readiness[symbol], standalone.entry_readiness[symbol])
        for tf, feed in standalone.additional_feeds.items():
            assert actual.additional_feeds[tf].frames[symbol].equals(feed.frames[symbol])
            assert actual.additional_feeds[tf].bars[symbol] == feed.bars[symbol]


@pytest.mark.parametrize("stretches", [False, True])
def test_shared_feed_serves_execution_and_frozen_daily_screen_once(tmp_path, monkeypatch, stretches):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for tf in ("15m", "1d"):
        _feed(app, "A", tf)
    screen = _strategy()
    daily = _single("1d", 2)
    portfolio = UnifiedStrategy(execution_timeframe="15m", mode="portfolio", factors=screen.factors,
                                weights=[dict(factor="m")])
    strategies = [daily, screen, portfolio, _single("15m", 12)]
    expected = [_snapshot(app, [s], trade_valid_stretches=stretches) for s in strategies]
    validate, calls = mtf.prepare_snapshot, []

    def spy(*args, **kwargs):
        calls.append((kwargs["timeframe"], kwargs["lookback"]))
        return validate(*args, **kwargs)

    monkeypatch.setattr(mtf, "prepare_snapshot", spy)
    shared = _snapshot(app, strategies, trade_valid_stretches=stretches)
    assert shared.manifest["timeframe"] == "15m"
    assert shared.manifest["lookbacks"] == {"15m": 12, "1d": 2}
    assert "entry_windows" not in shared.manifest
    assert not shared.entry_readiness
    for s, single in zip(strategies, expected, strict=True):
        _equals(mtf.strategy_snapshot(shared, s), single)
    # Friday is the first requested daily observation for Monday's screen.
    # Only one more preceding close is needed by either daily calculation.
    assert calls == [("15m", 12), ("1d", 1)]


def test_each_variant_rebuilds_its_own_history_after_gap_and_late_start(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _feed(app, "A", "15m", omit=[_at(11, 15), _at(11, 15, 15)])
    _feed(app, "B", "15m", first=11)
    strategies = [_single("15m", 2), _single("15m", 6)]
    options = dict(symbols=["A", "B"], trade_valid_stretches=True)
    shared = _snapshot(app, strategies, **options)
    fast, slow = [mtf.strategy_snapshot(shared, s) for s in strategies]
    _equals(fast, _snapshot(app, strategies[:1], **options))
    _equals(slow, _snapshot(app, strategies[1:], **options))
    assert fast.effective_starts["B"] == _at(11, 14)
    assert slow.effective_starts["B"] == _at(11, 15)
    assert fast.manifest["entry_windows"]["A"] > slow.manifest["entry_windows"]["A"]
    assert np.shares_memory(fast.availability["A"], shared.availability["A"])
    assert np.shares_memory(fast.frames["A"]["close"].to_numpy(), shared.frames["A"]["close"].to_numpy())


@pytest.mark.parametrize("stretches", [False, True])
def test_synthetic_gap_cannot_start_a_shorter_history(tmp_path, stretches):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _feed(app, "A", "15m", omit=[_at(8, 20, 30)])
    _feed(app, "B", "15m")
    short, long = _single("15m", 2), _single("15m", 4)
    options = dict(symbols=["A", "B"], fill_isolated_intraday_bars=True,
                   trade_valid_stretches=stretches, skip_initial_missing_bars=True)
    shared = _snapshot(app, [short, long], **options)
    short_view = mtf.strategy_snapshot(shared, short)
    long_view = mtf.strategy_snapshot(shared, long)
    _equals(short_view, _snapshot(app, [short], **options))
    _equals(long_view, _snapshot(app, [long], **options))
    assert short_view.effective_starts == {"A": _at(11, 13, 45), "B": _at(11, 13, 30)}
    assert long_view.effective_starts["A"] == _at(11, 13, 30)


def test_each_variant_gets_its_own_non_nested_history(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for tf in ("5m", "1h", "90m"):
        _feed(app, "A", tf)
    nested = UnifiedStrategy(execution_timeframe="5m", factors=[], rules=[
        dict(name="slow", role="filter", timeframe="90m", condition=dict(op="always")),
        dict(name="mid", role="filter", timeframe="1h", condition=dict(op="always"), depends_on=["slow"]),
        dict(name="buy", role="entry", condition=dict(op="always"), depends_on=["mid"]),
    ])
    direct = UnifiedStrategy(execution_timeframe="5m", factors=[dict(id="p", name="sma", timeframe="90m", lookback=2)],
                             rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="p", value=0))])
    options = dict(start=_at(11, 18, 5), end=_at(11, 18, 20))
    shared = _snapshot(app, [nested, direct], **options)
    assert shared.additional_feeds["90m"].bars["A"][0].timestamp == _at(11, 15)
    for strategy in [nested, direct]:
        _equals(mtf.strategy_snapshot(shared, strategy), _snapshot(app, [strategy], **options))


def test_shorter_daily_feed_can_exclude_ticker_from_every_strategy(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for s in ("A", "B"):
        _feed(app, s, "15m")
        _feed(app, s, "1d", first=7 if s == "A" else 11)
    # The daily strategy has enough data for B. Monday's close and Tuesday's
    # close can never satisfy a two-day frozen screen in this trading window.
    strategies = [_single("1d", 1), _strategy()]
    shared = _snapshot(app, strategies, symbols=["A", "B"], skip_initial_missing_bars=True)
    assert shared.manifest["tickers"] == ["A"]
    assert shared.manifest["skipped_tickers"].keys() == {"B"}
    for strategy in strategies:
        assert mtf.strategy_snapshot(shared, strategy).frames.keys() == {"A"}
    with pytest.raises(ResearchError, match="No tickers"):
        _snapshot(app, strategies, symbols=["B"], skip_initial_missing_bars=True)


def test_concurrent_variants_share_one_read_only_view_with_bounded_eviction(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _feed(app, "A", "15m")
    first, second = _single("15m", 2), _single("15m", 2)
    other = _single("15m", 5)
    shared = _snapshot(app, [first, second, other], trade_valid_stretches=True)
    gate = Barrier(2, timeout=5)

    def prepare(strategy):
        gate.wait()
        return mtf.strategy_snapshot(shared, strategy)

    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(prepare, [first, second])
    assert a is b
    for array in (a.availability["A"], a.observed["A"], a.entry_readiness["A"]):
        assert not array.flags.writeable
    later = mtf.strategy_snapshot(shared, other)
    assert later.frames["A"].height == a.frames["A"].height + 3
    assert mtf.strategy_snapshot(shared, first) is not a
    assert mtf.strategy_snapshot(shared, first).frames["A"].equals(a.frames["A"])
