"""Completed-bar programmable trading through the real local snapshot and ledger."""

import json
from datetime import datetime, timedelta, UTC
from types import SimpleNamespace

import polars as pl
import pytest

from research import Research
from research.cli import main
from test_file_definitions import catalog
from test_mtf_research import _at, _feed, _files, _query

ALPHAS = """
alphas = AlphaLibrary()
alphas.add("m", "momentum", "1d", 1)
alphas.add("daily", "close", "1d")
alphas.add("p", "close", "15m")
alphas.add("fast", "close", "5m")
alphas.add("slow", "sma", "1d", 999)
@alphas.custom("mean", timeframe="15m", lookback=2)
def mean(bars):
    assert len(bars) == 2
    return bars["close"].mean()
"""

SCREEN = """
strategy = Strategy("test", "Two clocks", "15m")
@strategy.filter(timeframe="1d", alphas=["m", "daily"])
def leaders(ctx):
    assert ctx.timestamp.hour in (20, 21)
    assert ctx.history("A", "m", 1)[0] == ctx.universe["A"]["m"]
    scores = {s: a["m"] + 0.00001 * a["daily"] for s, a in ctx.universe.items()}
    return sorted(scores, key=scores.get, reverse=True)[:1]

@strategy.buy(alphas=["p", "daily"], requires=[leaders], history={"p": 2})
def buy(ctx):
    assert ctx.position is None and ctx.equity > 0
    assert len(ctx.history("p", 2)) == 2
    assert ctx.alpha("p", offset=1) == ctx.history("p", 2)[0]
    if ctx.timestamp.day == 11:
        assert ctx.ticker == "A" and ctx.alpha("daily") == 110
    return ctx.alpha("p") > 0 and ctx.cash > 0

@strategy.sell(alphas=["mean", "p"])
def sell(ctx):
    assert ctx.position is ctx.positions[ctx.ticker]
    assert ctx.position.entry_price == 100
    assert ctx.position.quantity > 0
    if ctx.position.unrealized_return < -0.05:
        assert ctx.position.holding_sessions == 2
        return ctx.alpha("p") < ctx.alpha("mean")
    return False
"""


@pytest.fixture
def sample(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for s in ("A", "B"):
        for tf in ("1d", "15m"):
            _feed(app, s, tf)
    return app


def run(app, strategy, **kwargs):
    query = _query("B", "A")
    query.update(strategies=[strategy], **kwargs)
    return app.backtest(**query)


def test_combined_screen_and_live_positions_match_native_strategy(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, SCREEN).resolve("test")
    assert strategy.lookbacks == {"1d": 2, "15m": 2}
    source = _files(tmp_path / "data")
    result = run(sample, strategy)
    restored = sample.load_run(result.run_id)
    assert sample.list_runs()[0]["strategy_names"] == ["test"]
    assert restored.comparison["strategy"].to_list() == ["test"]
    assert restored.manifest["strategy_files"]["strategy_id"] == "test"
    assert restored.manifest["strategy_files"]["fingerprints"] == strategy.config["fingerprints"]
    trades = restored.results[0].trades
    assert trades.select("symbol", "position_action", "timestamp").rows() == [
        ("A", "entry", _at(11, 13, 45)), ("A", "exit", _at(12, 13, 45)), ("B", "entry", _at(12, 13, 45))]
    old = sample.backtest(**_query("B", "A")).results[0]
    assert trades.drop("signal_evidence").equals(old.trades.drop("signal_evidence"))
    assert restored.results[0].equity.equals(old.equity)
    entry, exit_order, later = map(json.loads, trades["signal_evidence"])
    assert entry["leaders"]["closed_at"] == _at(8, 21).isoformat()
    assert entry["buy"]["factors"]["daily"]["closed_at"] == _at(8, 21).isoformat()
    assert entry["buy"]["factors"]["p"]["history"] == [100, 100]
    assert exit_order["sell"]["factors"]["mean"]["value"] == 95
    assert later["leaders"]["closed_at"] == _at(11, 20).isoformat()
    assert _files(tmp_path / "data") == source
    # Saved artifacts do not execute Python or depend on the files remaining.
    (tmp_path / "examples/strategies.py").write_text("raise RuntimeError('must not execute')")
    assert sample.load_run(result.run_id).results[0].trades.equals(trades)


def test_creator_requires_daily_leader_and_either_local_filter_only_for_buys(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, """
        strategies = StrategyLibrary()

        @strategies.creator
        def screened(s):
            @s.filter(timeframe="1d", alphas=["m"], required_for="buy")
            def leaders(ctx):
                return ctx.top_n("m", 1)

        s = screened("test", "Shared", "15m")
        @s.filter()
        def hourly_a(ctx):
            return ["A"] if ctx.timestamp.minute == 0 else []

        @s.filter()
        def always_b(ctx):
            return ["B"]

        @s.buy(requires=[hourly_a, always_b], match="any")
        def buy(ctx):
            assert ctx.ticker == ("A" if ctx.timestamp.day == 11 else "B")
            return True

        @s.sell()
        def sell(ctx):
            return ctx.position.holding_sessions >= 2
    """).resolve("test")
    trades = run(sample, strategy).results[0].trades
    assert trades.select("symbol", "position_action", "timestamp").rows() == [
        ("A", "entry", _at(11, 14)), ("A", "exit", _at(12, 13, 45)), ("B", "entry", _at(12, 13, 45))]
    first, exit_order, second = map(json.loads, trades["signal_evidence"])
    assert first["leaders"]["passed"] and second["leaders"]["passed"]
    assert "leaders" not in exit_order


def test_vector_screen_chain_and_native_offsets_on_three_clocks(sample, tmp_path):
    for ticker in ("A", "B"):
        _feed(sample, ticker, "5m")
    strategy = catalog(tmp_path, ALPHAS, """
        import polars as pl
        strategy = Strategy("test", "Three clocks", "5m")
        @strategy.filter(timeframe="1d", alphas=["m"])
        def gainers(ctx):
            return ctx.top_n("m", 1)
        @strategy.filter(timeframe="15m", alphas=["p"], requires=[gainers], vectorized=True)
        def confirm(ctx):
            assert ctx.frame.height == 1
            return ctx.frame.filter(pl.col("p") > 99)["ticker"]
        @strategy.buy(alphas=["daily", "p", "fast"], requires=[confirm], history={"daily":2, "fast":3})
        def entry(ctx):
            assert ctx.history("daily", 2) == (100,110)
            return ctx.alpha("fast") >= ctx.alpha("p") and ctx.alpha("daily", 1) == 100
    """).resolve("test")
    assert strategy.lookbacks == {"1d": 2, "15m": 1, "5m": 3}
    result = run(sample, strategy, end=_at(12)).results[0]
    assert result.trades["timestamp"].to_list() == [_at(11, 13, 45)]
    audit = json.loads(result.trades["signal_evidence"][0])
    assert audit["confirm"]["closed_at"] == _at(11, 13, 45).isoformat()
    assert audit["gainers"]["closed_at"] == _at(8, 21).isoformat()


def test_daily_screen_in_scheduled_portfolio(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, """
        strategy = Strategy("test", "Target", "15m", mode="portfolio")
        @strategy.filter(timeframe="1d", alphas=["m"])
        def first(ctx):
            return ctx.top_n("m", 1)
        strategy.allocation(weights=[dict(factor="m")], selection=first,
                            cash_reserve=0, max_position_weight=1, max_turnover=2)
    """).resolve("test")
    result = run(sample, strategy).results[0]
    assert result.trades.select("symbol", "side", "timestamp").rows() == [
        ("A", "buy", _at(11, 13, 30)), ("A", "sell", _at(12, 13, 30)), ("B", "buy", _at(12, 13, 30))]
    assert result.factor_values.filter(pl.col("__selected"))["symbol"].to_list() == ["A", "B"]


def test_screen_exit_precedes_next_open_and_records_actual_close(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, SCREEN.replace(
        'strategy = Strategy("test", "Two clocks", "15m")',
        'strategy = Strategy("test", "Two clocks", "15m", exit_on_screen_failure="leaders")')
    ).resolve("test")
    trades = run(sample, strategy).results[0].trades
    exit = trades.filter(pl.col("position_action") == "exit").row(0, named=True)
    assert exit["timestamp"] == _at(12, 13, 30)
    assert exit["decision_timestamp"] == _at(11, 20)
    assert exit["exit_reason"] == "screen_failure"
    assert not json.loads(exit["signal_evidence"])["leaders"]["passed"]


def test_short_and_cover_rules_share_the_previous_close_snapshot(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, """
        strategy = Strategy("test", "Short", "15m", enable_shorts=True)
        @strategy.short(alphas=["p"])
        def enter(ctx):
            return ctx.timestamp.day == 11 and ctx.ticker == "A"
        @strategy.cover(alphas=["p"])
        def cover(ctx):
            assert ctx.position.direction == "short"
            return ctx.position.unrealized_return > 0
    """).resolve("test")
    trades = run(sample, strategy).results[0].trades
    assert trades.select("direction","position_action","timestamp").rows() == [
        ("short", "entry", _at(11, 13, 45)), ("short", "exit", _at(12, 13, 45))]


@pytest.mark.parametrize("expression,error", [
    ('ctx.alpha("p", -1)', "nonnegative"),
    ('ctx.history("p", 2)', "declared history"),
    ('ctx.alpha("not_used")', "Undeclared"),
    ('ctx.positions.clear()', "clear"),
    ('1', "True or False"),
])
def test_bad_callbacks_cannot_publish_partial_runs(sample, tmp_path, expression, error):
    strategy = catalog(tmp_path, ALPHAS, f"""
        strategy = Strategy("test", "Bad callback", "15m")
        @strategy.buy(alphas=["p"])
        def enter(ctx):
            return {expression}
    """).resolve("test")
    with pytest.raises(ValueError, match=error):
        run(sample, strategy)
    assert not sample.list_runs()


@pytest.mark.parametrize("returned", ['["A", "A"]', '["INVALID"]', 'True', '"A"'])
def test_invalid_filter_members(sample, tmp_path, returned):
    strategy = catalog(tmp_path, ALPHAS, f"""
        strategy = Strategy("test", "Bad filter", "15m")
        @strategy.filter(alphas=["p"])
        def selected(ctx):
            return {returned}
        @strategy.buy(requires=[selected])
        def buy(ctx):
            return True
    """).resolve("test")
    with pytest.raises(ValueError, match="duplicate tickers|ineligible tickers|collection"):
        run(sample, strategy)


def test_file_cli_without_explicit_timeframe(sample, tmp_path, monkeypatch):
    folder = tmp_path / "private_strategies"
    for subfolder, name, source in [("alphas", "a", "from research import AlphaLibrary\n" + ALPHAS),
                                   ("strategies", "s", "from research import Strategy\n" + SCREEN)]:
        path = folder / subfolder / f"{name}.py"
        path.parent.mkdir(parents=True)
        path.write_text(source)
    monkeypatch.setattr("research.strategies.loader.project_root", lambda: tmp_path)
    argv = ["--data-dir", str(tmp_path / "data"), "--runs-dir", str(tmp_path / "runs"),
            "backtest", "--provider", "massive", "--tickers", "A", "B", "--start", "2024-03-11",
            "--end", "2024-03-13", "--alpha-file", "private_strategies/alphas/a.py",
            "--strategy-file", "private_strategies/strategies/s.py", "--strategy-id", "test"]
    assert main(argv) == 0
    assert len(sample.list_runs()) == 1
    assert main(argv[:-2]) == 1
    assert main([*argv, "--timeframe", "5m"]) == 1
    assert len(sample.list_runs()) == 1


@pytest.mark.parametrize("final_volume", [25, 100])
def test_shared_daily_filter_runs_once_and_screen_exit_retries(tmp_path, final_volume):
    from research.backtesting.portfolio import run_portfolio_backtest
    from research.instruments import ExpectedBar
    from research.strategies.rules import prepare_signals
    from test_mtf_portfolio import WEEKEND, STEP, MONDAY, FRIDAY, bars

    strategy = catalog(tmp_path, """
        alphas = AlphaLibrary()
        alphas.add("vol", "volume", "1d")
    """, """
        strategy = Strategy("test", "Retry", "15m", exit_on_screen_failure="liquidity")
        checked = []
        @strategy.filter(timeframe="1d", alphas=["vol"])
        def liquidity(ctx):
            checked.append(ctx.timestamp)
            return [ticker for ticker, row in ctx.universe.items() if row["vol"] > 50]
        @strategy.buy(requires=[liquidity])
        def buy(ctx):
            return True
        @strategy.sell(requires=[liquidity])
        def sell(ctx):
            return False
    """).resolve("test").worker
    labels = [datetime(2024, 6, d, tzinfo=UTC) for d in (6, 7)]
    daily = SimpleNamespace(
        bars={"A": tuple(ExpectedBar(t, t + timedelta(hours=13.5), t + timedelta(hours=20)) for t in labels)},
        frames={"A": bars(labels, "A", volume=[100, final_volume])})
    execution = SimpleNamespace(
        bars={"A": tuple(ExpectedBar(t, t, t + STEP) for t in WEEKEND)},
        frames={"A": bars(WEEKEND, "A", volume=[100, 100, 100, 0, 100])},
        effective_starts={"A": WEEKEND[1]})
    runtime = prepare_signals(strategy, {"1d": daily, "15m": execution})
    result = run_portfolio_backtest(execution.frames, strategy, signals=runtime, start=WEEKEND[1],
                                    end=WEEKEND[-1] + STEP, bar_times=execution.bars)
    assert strategy.functions["liquidity"].__globals__["checked"] == [t + timedelta(hours=20) for t in labels]
    if final_volume > 50:
        assert result.trades.height == 1
        return
    assert result.orders["status"].to_list() == ["filled", "rejected", "filled"]
    row = result.trades.row(-1, named=True)
    assert row["exit_reason"] == "screen_failure"
    assert row["timestamp"] == MONDAY + STEP
    assert row["decision_timestamp"] == FRIDAY + 3 * STEP
    assert list(json.loads(row["signal_evidence"])) == ["liquidity"]


def test_late_intraday_start_does_not_change_frozen_daily_membership(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for ticker in ("A", "B"):
        _feed(app, ticker, "1d")
        _feed(app, ticker, "15m", first=11 if ticker == "A" else 7)
    strategy = catalog(tmp_path, ALPHAS, """
        strategy = Strategy("test", "Delayed IPO", "15m")
        @strategy.filter(timeframe="1d", alphas=["m"])
        def leaders(ctx):
            return ctx.top_n("m", 1)
        @strategy.buy(alphas=["mean"], requires=[leaders])
        def buy(ctx):
            return True
    """).resolve("test")
    r = run(app, strategy, skip_initial_missing_bars=True)
    assert r.manifest["effective_starts"]["A"] == _at(11, 14).isoformat()
    assert r.results[0].trades.select("symbol", "timestamp").rows() == [("B", _at(11, 13, 45))]


def test_future_prices_cannot_change_past_decisions_or_account_context(tmp_path):
    from research.backtesting.portfolio import run_portfolio_backtest
    from research.instruments import ExpectedBar
    from research.strategies.rules import prepare_signals
    from test_mtf_portfolio import WEEKEND, STEP, bars

    strategy = catalog(tmp_path, ALPHAS, """
        strategy = Strategy("test", "Prefix", "15m")
        @strategy.buy(alphas=["p", "mean"])
        def signal(ctx):
            assert ctx.equity == ctx.cash
            return ctx.alpha("p") > ctx.alpha("mean")
        @strategy.sell(alphas=["p", "mean"], history=2)
        def exit(ctx):
            return ctx.position.unrealized_return < 0 or ctx.cross_below("p", "mean")
    """).resolve("test").worker
    stamps = [WEEKEND[0] - STEP * (6 - i) for i in range(7)]
    clock = tuple(ExpectedBar(t, t, t + STEP) for t in stamps)
    results = []
    for last in (90, 150):
        execution = SimpleNamespace(
            bars={"A": clock}, effective_starts={"A": stamps[3]},
            frames={"A": bars(stamps, "A", prices=[90, 95, 98, 100, 103, last, last])})
        signals = prepare_signals(strategy, {"15m": execution})
        results.append(run_portfolio_backtest(
            execution.frames, strategy, signals=signals, start=stamps[3],
            end=stamps[-1] + STEP, bar_times=execution.bars))
    before, after = results
    assert before.trades.height == 2 and after.trades.height == 1
    assert before.orders.head(1).equals(after.orders)
    assert before.equity.head(3).equals(after.equity.head(3))


def test_documented_python_files_resolve_together(tmp_path):
    from pathlib import Path
    from research import load_files

    guide = (Path(__file__).parents[1] / "docs/factor_backtesting.md").read_text()

    def example(heading):
        return guide.split(heading + "\n", 1)[1].split("```python\n", 1)[1].split("```", 1)[0]

    alphas = example("## Define the calculations")
    rules = "\n".join(example(heading) for heading in (
        "## Combine several alphas in one screen", "### Share filters across strategies", "## Portfolio strategies"))
    for kind, source in [("alphas", alphas), ("strategies", rules)]:
        path = tmp_path / "private_strategies" / kind / "local.py"
        path.parent.mkdir(parents=True)
        path.write_text(source)
    lib = load_files("private_strategies/alphas/local.py", "private_strategies/strategies/local.py",
                     project_dir=tmp_path)
    assert lib.resolve("leaders").lookbacks == {"1d": 21, "15m": 21}
    assert lib.resolve("cross").rules[-1]["depends_on"] == ["leaders"]
    assert lib.resolve("rise").rules[-1]["depends_on"] == ["leaders", "low_risk"]
    assert lib.resolve("balanced").lookbacks == {"1d": 21, "15m": 1}
