"""Signal ledgers must use the information available at each individual close."""

from base64 import b64decode
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

from data_pipeline import DataRequest
from research import FactorRegistry, Research, ResearchError, UnifiedStrategy
from research.availability import gap_record
from research.instruments import ExpectedBar
from research.runs import comparison_identity
from research.strategies.rules import FactorStore
from backtest_helpers import EveryBar
from test_file_definitions import catalog
from test_mtf_portfolio import MONDAY, STEP, bars
from test_mtf_research import _at, _feed, _query


TIMES = [MONDAY + i * STEP for i in range(13)]


@pytest.mark.parametrize("period", [1, 2, 10, 50])
def test_builtin_columns_and_sma_match_separate_gap_resets(period):
    class ReferenceRegistry(FactorRegistry):
        """Use the ordinary factory and a new calculator on every stretch."""

    rng = np.random.default_rng(42)
    stamps = [MONDAY + i * STEP for i in range(400)]
    available = rng.random(len(stamps)) > .08
    available[200:280] = True
    available[[0, 199, 280, -1]] = False
    observed = available.copy()
    observed[253] = False  # A confirmed isolated fill can contribute to the mean.
    prices = np.where(available, rng.uniform(.001, 1000, len(stamps)), 1e100)
    frame = bars(stamps, "A", prices=prices.tolist())
    feed = SimpleNamespace(frames={"A": frame}, availability={"A": available}, observed={"A": observed},
                           bars={"A": tuple(ExpectedBar(t, t, t + STEP) for t in stamps)})
    factors = [dict(id=field, name=field) for field in ("open", "high", "low", "close", "volume")]
    factors.append(dict(id="mean", name="sma", lookback=period))

    def store(registry):
        strategy = UnifiedStrategy(execution_timeframe="15m", factors=factors, factor_registry=registry,
                                   rules=[dict(name="buy", role="entry", condition=dict(op="always"))])
        return FactorStore(strategy, {"15m": feed})

    baseline, optimized = store(ReferenceRegistry()), store(FactorRegistry())
    for spec in factors:
        expected = baseline.factor("A", spec["id"]).values
        actual = optimized.factor("A", spec["id"]).values
        assert np.isnan(actual[~available]).all()
        assert np.isfinite(actual[253])
        np.testing.assert_array_equal(actual, expected)
        assert actual[np.isfinite(actual)].tobytes() == expected[np.isfinite(expected)].tobytes()


def _insert(app, symbol, *, gaps=(), prices=None, high=None, first=0):
    data = bars(TIMES, symbol, prices=prices, high=high)
    data = data.filter(~pl.int_range(pl.len()).is_in(gaps)).slice(first)
    app.pipeline.ingest_frame(DataRequest(symbol, TIMES[first], TIMES[-1] + STEP, timeframe="15m"), data)


def _strategy(**options):
    return UnifiedStrategy(
        execution_timeframe="15m",
        factors=[dict(id="mean", name="sma", lookback=3), dict(id="price", name="close")],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="mean", value=0)),
               dict(name="sell", role="exit", condition=dict(op="gt", factor="price", value=105))],
        **options,
    )


def _options(strategy, *symbols):
    return dict(tickers=list(symbols or ("A",)), strategies=[strategy], start=TIMES[3], end=TIMES[-1] + STEP,
                timeframe="15m", trade_valid_stretches=True)


@pytest.mark.parametrize("file", [True, False])
def test_rejected_sell_keeps_original_decision_and_waits_for_real_open(tmp_path, file):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=[4, 5], prices=[100] * 3 + [110] * 3 + [80] * 7)
    if file:
        strategy = catalog(tmp_path, """
            alphas = AlphaLibrary()
            alphas.add("mean", "sma", "15m", 3)
            alphas.add("price", "close", "15m")
        """, """
            strategies = StrategyLibrary()
            s = strategies.create("test", "Retry", "15m")
            @s.buy(alphas=["mean"])
            def buy(ctx):
                return ctx.alpha("mean") > 0
            @s.sell(alphas=["price"])
            def sell(ctx):
                return ctx.alpha("price") > 105
        """).resolve("test")
    else:
        strategy = _strategy()
    options = _options(strategy)
    assert not app.preflight(**dict(options, trade_valid_stretches=False)).ok
    assert app.preflight(**options).ok
    run = app.backtest(**options, allocation_mode="holding_slots", initial_available_holdings=1)
    result, = app.load_run(run.run_id).results
    assert result.orders.select("timestamp", "side", "status").rows() == [
        (TIMES[3], "buy", "filled"), (TIMES[4], "sell", "rejected"),
        (TIMES[6], "sell", "filled"), (TIMES[9], "buy", "filled"),
    ]
    failed, retried = result.orders.filter(pl.col("side") == "sell").to_dicts()
    assert failed["reason"] == "no_reported_volume" and failed["fees"] == 0
    assert retried["price"] == 80
    assert retried["decision_bar_timestamp"] == failed["decision_bar_timestamp"] == TIMES[3]
    assert retried["decision_timestamp"] == failed["decision_timestamp"] == TIMES[4]
    assert retried["signal_evidence"] == failed["signal_evidence"]
    assert result.equity["stale_position_count"].to_list() == [0, 0, 1, 1] + [0] * 7
    assert result.equity["available_holdings"].to_list()[:5] == [1, 0, 0, 0, 1]
    assert run.manifest["stale_positions"] == {}
    assert run.manifest["entry_windows"] == {"A": 5}
    assert comparison_identity(run.manifest) != comparison_identity(dict(run.manifest, trade_valid_stretches=False))
    assert comparison_identity(run.manifest) != comparison_identity(dict(run.manifest, unavailable_bars={}))


def test_gap_through_protective_order_overrides_pending_signal(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=[4, 5], prices=[100] * 3 + [110] * 3 + [80] * 7)
    result, = app.backtest(**_options(_strategy(stop_loss=0.1))).results
    assert result.trades.row(1, named=True)["exit_reason"] == "stop_loss"
    assert result.trades["price"][1] == 80
    assert result.trades["timestamp"][1] == TIMES[6]


def test_held_ticker_cannot_release_capital_or_slot_after_final_quote(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=range(5, 13))
    _insert(app, "B", first=3)
    run = app.backtest(**_options(_strategy(), "A", "B"), allocation_mode="holding_slots", initial_available_holdings=1)
    result, = app.load_run(run.run_id).results
    assert result.trades.select("symbol", "side").rows() == [("A", "buy")]
    assert result.orders.filter(pl.col("symbol") == "B")["reason"].unique().to_list() == ["no_available_holdings"]
    assert result.equity["equity"].unique().to_list() == [10_000]
    assert result.equity["cash"][-1] == 0
    assert run.manifest["stale_positions"] == {
        "A": dict(age_bars=8, last_close_time=TIMES[5].isoformat(), market_value=10000, price=100)
    }
    assert any(w["code"] == "stale_valuation" for w in run.manifest["warnings"])


def test_stale_short_retains_margin_and_reports_signed_exposure(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=range(5, 13))
    short = UnifiedStrategy(
        enable_shorts=True, factors=[],
        rules=[dict(name="enter", role="short_entry", condition=dict(op="always"))],
    )
    run = app.backtest(**_options(short))
    result, = run.results
    assert result.trades["side"].to_list() == ["sell"]
    assert result.equity.select("cash", "reserved_margin", "short_proceeds", "equity").row(-1) == (
        0, 10000, 10000, 10000,
    )
    assert run.manifest["stale_positions"]["A"]["market_value"] == -10000


def test_mandatory_exit_survives_missing_close_and_next_session_open(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _feed(app, "A", "15m", omit=[_at(11, 19, 45), _at(12, 13, 30)])
    result, = app.backtest(**dict(_options(_strategy(allow_overnight=False)), provider="massive",
                                  start=_at(11), end=_at(13))).results
    assert result.trades.select("side", "timestamp", "price", "exit_reason").rows()[:3] == [
        ("buy", _at(11, 13, 45), 100, None),
        ("sell", _at(12, 13, 45), 90, "session_close"),
        ("buy", _at(12, 14, 30), 90, None),
    ]


@pytest.mark.parametrize("gaps", [[], [3], [3, 4], list(range(3, 13))])
def test_no_future_gap_or_execution_volume_in_prior_ranks_or_cash_budget(tmp_path, gaps):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=gaps)
    _insert(app, "B", prices=[110] * len(TIMES))
    strategy = UnifiedStrategy(
        factors=[dict(id="mean", name="sma", lookback=3)],
        rules=[dict(name="rank", role="filter", condition=dict(op="top_n", weights=[dict(factor="mean")], value=1)),
               dict(name="buy", role="entry", depends_on=["rank"], condition=dict(op="always"))],
    )
    run = app.backtest(**_options(strategy, "A", "B"), fill_isolated_intraday_bars=True)
    order = run.results[0].orders.row(0, named=True)
    assert order["symbol"] == "B" and order["entry_budget"] == 5000
    assert order["timestamp"] == TIMES[3]
    assert run.manifest["entry_windows"]["A"] == {0: 10, 1: 8, 2: 5, 10: 0}[len(gaps)]


def test_free_cash_divisor_excludes_inactive_names_and_respects_late_starts(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=[3, 4])
    _insert(app, "B", first=1)
    _insert(app, "C", first=2)
    result, = app.backtest(**_options(_strategy(), "A", "B", "C")).results
    # A's otherwise valid order cannot fill. At B's first open, A is
    # suspended and C hasn't had its three closes. B gets the entire budget.
    assert result.orders.select("symbol", "timestamp", "reason", "entry_budget").rows()[:2] == [
        ("A", TIMES[3], "no_reported_volume", 10_000), ("B", TIMES[4], "", 10_000)]
    assert result.trades["symbol"].to_list() == ["B"]


@pytest.mark.parametrize("vectorized", [True, False])
def test_bracket_hooks_restart_at_gap_and_preserve_protection(tmp_path, vectorized):
    class FirstWindow(EveryBar):
        lookback = 3

        def entry_signal(self, history):
            assert not vectorized and min(history["volume"]) > 0
            return len(history) == self.lookback

        def prepare_entry_signals(self, history):
            assert min(history["volume"]) > 0
            if vectorized:
                return pl.Series([i == self.lookback - 1 for i in range(len(history))])

    app = Research(tmp_path / "data", tmp_path / "runs")
    _insert(app, "A", gaps=[4, 5], prices=[100] * 6 + [80] * 7)
    result, = app.backtest(**_options(FirstWindow())).results
    assert result.trades.select("timestamp", "side", "price").rows() == [
        (TIMES[3], "buy", 100), (TIMES[6], "sell", 80), (TIMES[9], "buy", 80),
    ]


def test_intraday_gap_preserves_daily_rank_and_missing_daily_screen_is_unknown(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for s in ("A", "B"):
        _feed(app, s, "15m", omit=[_at(11, 13, 30)] if s == "A" else [])
        _feed(app, s, "1d", omit=[_at(11)] if s == "A" else [])
    query = _query("A", "B", exit_on_screen_failure="leaders")
    run = app.backtest(**query, trade_valid_stretches=True)
    assert run.manifest["additional_feeds"]["1d"]["unavailable_bars"] == {"A": [_at(11).isoformat()]}
    assert run.manifest["entry_windows"] == {"A": 23, "B": 50}
    # Monday's winner recovers after two fresh closes. Missing Monday
    # daily data prevents Tuesday's screen exit. The 15m sell still works.
    assert run.results[0].trades.select("symbol", "side", "timestamp", "exit_reason").rows() == [
        ("A", "buy", _at(11, 14, 15), None),
        ("A", "sell", _at(12, 13, 45), "signal"), ("B", "buy", _at(12, 13, 45), None),
    ]


def test_large_gap_manifest_bitsets_round_trip():
    active = np.ones(137, bool)
    active[1:67] = False
    observed = active.copy()
    observed[68:135] = False
    feed = SimpleNamespace(availability={"A": active}, observed={"A": observed},
                           bars={"A": [SimpleNamespace(timestamp=TIMES[0])]})
    for key, raw in (("unavailable_bars", ~active), ("synthetic_bars", active & ~observed)):
        record = gap_record(feed, "A", key, [None] * int(raw.sum()))
        data = np.frombuffer(b64decode(record["packed_bits_big_endian_base64"]), dtype=np.uint8)
        assert np.array_equal(np.unpackbits(data, count=record["slots"]), raw)
        assert record["count"] == raw.sum()
        assert record["first_label"] == TIMES[0].isoformat()


def test_option_requires_a_boolean(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    with pytest.raises(ResearchError, match="trade_valid_stretches must be a boolean"):
        app.preflight(**dict(_options(_strategy()), trade_valid_stretches="false"))
