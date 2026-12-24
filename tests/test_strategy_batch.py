"""One market-data preflight and independent, concurrent strategy accounts."""

from threading import Barrier, get_ident
from unittest.mock import patch

import pytest

from research import Research, ResearchError, UnifiedStrategy, multi_timeframe
from research.backtesting import ExecutionSettings, engine
from research.cli import main
from research.strategies import loader
from test_file_definitions import catalog
from test_mtf_research import _at, _feed, _strategy
from test_strategy_snapshots import _single


@pytest.fixture
def app(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    for symbol in ("A", "B"):
        _feed(app, symbol, "1d")
        _feed(app, symbol, "15m", omit=[_at(11, 15), _at(11, 15, 15)] if symbol == "A" else [])
    return app


def _options():
    return dict(tickers=["A", "B"], provider="massive", start=_at(11), end=_at(13),
                settings=ExecutionSettings(initial_cash=1000, commission_fixed=1, fractional_shares=True),
                trade_valid_stretches=True, fill_isolated_intraday_bars=True)


def test_one_snapshot_mixed_accounts_match_standalone_and_reload(app):
    screen = _strategy()
    target = UnifiedStrategy(execution_timeframe="15m", mode="portfolio", factors=screen.factors,
                             weights=[dict(factor="m")], portfolio={"max_position_weight": 1})
    strategies = [_single("1d", 2), screen, target, _single("15m", 6)]
    options = _options()
    with patch.object(multi_timeframe, "prepare_snapshot", wraps=multi_timeframe.prepare_snapshot) as prepare:
        query = {key: value for key, value in options.items() if key != "settings"}
        assert app.preflight(**query, strategies=strategies).ok
        assert prepare.call_count == 2
    with (patch.object(multi_timeframe, "prepare_snapshot", wraps=multi_timeframe.prepare_snapshot) as prepare,
          patch.object(app.pipeline, "read_dataset", wraps=app.pipeline.read_dataset) as read,
          patch.object(engine, "validate_ohlcv", side_effect=AssertionError("revalidating prepared data"))):
        batch = app.backtest(**options, strategies=strategies, allocation_mode="holding_slots",
                             initial_available_holdings=2)
        assert [c.kwargs["timeframe"] for c in prepare.call_args_list] == ["15m", "1d"]
        assert read.call_count == len({c.args[0] for c in read.call_args_list}) == 4
    saved = app.load_run(batch.run_id)
    assert batch.comparison.equals(saved.comparison)
    assert len(saved.manifest["strategy_runs"]) == 4
    assert len(app.list_runs()) == 1
    assert saved.comparison["total_pnl"].to_list() == sorted(saved.comparison["total_pnl"], reverse=True)
    for strategy, result, detail in zip(strategies, saved.results, saved.manifest["strategy_runs"], strict=True):
        assert "sources" not in detail and "additional_feeds" not in detail
        standalone = app.backtest(**options, strategies=[strategy], initial_available_holdings=2,
                                  allocation_mode="per_entry" if strategy.mode == "portfolio" else "holding_slots")
        for table in ("equity", "orders", "trades", "open_positions", "positions", "targets", "factor_values"):
            assert getattr(result, table).equals(getattr(standalone.results[0], table))
        for key in ("entry_windows", "stale_positions", "effective_starts", "lookbacks", "mode", "timeframe"):
            assert detail[key] == standalone.manifest[key]
    assert app.compare_runs([saved.run_id, batch.run_id]).height == 8


def test_parallel_simulations_serve_progress_on_calling_thread_and_save_in_selection_order(app, monkeypatch):
    original = app._simulate
    caller = get_ident()
    overlap = Barrier(2, timeout=10)
    workers, events = set(), []

    def simulate(*args, **kwargs):
        workers.add(get_ident())
        overlap.wait()
        return original(*args, **kwargs)

    def notify(event):
        assert get_ident() == caller
        events.append(event)

    monkeypatch.setattr(app, "_simulate", simulate)
    batch = app.backtest(**_options(), progress=notify, strategies=[_single("1d", 1), _single("15m", 2)])
    assert len(workers) == 2 and caller not in workers
    assert [r.strategy_spec["config"]["execution_timeframe"] for r in batch.results] == ["1d", "15m"]
    assert events[0].stage == "validation"
    assert [e.stage for e in events[-2:]] == ["saving", "complete"]
    assert any(e.stage == "parallel" and e.completed == e.total == 2 for e in events)


def test_variant_failure_never_publishes_partial_batch(app, tmp_path):
    bad = catalog(tmp_path, "alphas = AlphaLibrary()", """
        strategy = Strategy("broken_variant", "Broken", "1d")
        @strategy.buy()
        def buy(ctx):
            raise ValueError("rule failed")
    """).resolve("broken_variant")
    with pytest.raises(ResearchError, match="broken_variant.*rule failed"):
        app.backtest(**_options(), strategies=[_single("1d", 1), bad])
    assert not app.list_runs()


def test_same_file_callbacks_cannot_share_module_state(app, tmp_path):
    library = catalog(tmp_path, "alphas = AlphaLibrary()", """
        strategies = StrategyLibrary()
        attempts = 0
        for key in ("first", "second"):
            variant = strategies.create(key, key, "1d")
            @variant.buy()
            def enter(ctx):
                global attempts
                attempts += 1
                return attempts == 1
    """)
    strategies = [library.resolve(key) for key in library.strategies]
    for _ in range(2):
        run = app.backtest(**_options(), strategies=strategies)
        first, second = run.results
        assert first.trades.height == 1 and first.trades.equals(second.trades)
        assert run.comparison["rank"].to_list() == [1, 1]
    assert len(app.list_runs()) == 2


def test_cli_runs_all_from_specified_files_with_shared_library(app, monkeypatch, tmp_path):
    monkeypatch.setattr(loader, "project_root", lambda: tmp_path)
    root = tmp_path / "private_strategies"
    for folder in ("alphas", "strategies"):
        (root / folder).mkdir(parents=True)
    alpha = "private_strategies/alphas/prices.py"
    (tmp_path / alpha).write_text("from research import AlphaLibrary\nalphas = AlphaLibrary()\n")
    files = []
    for name in ("left", "right"):
        path = f"private_strategies/strategies/{name}.py"
        files.append(path)
        (tmp_path / path).write_text(f"""from research import Strategy
strategy = Strategy("same", "Example", "1d")
@strategy.buy()
def enter(ctx):
    return {name == "left"}
""")
    argv = ["--data-dir", str(tmp_path / "data"), "--runs-dir", str(tmp_path / "runs"),
            "backtest", "--provider", "massive", "--tickers", "A", "B",
            "--start", "2024-03-11", "--end", "2024-03-13", "--alpha-file", alpha,
            "--strategy-file", files[0], "--strategy-file", files[1]]
    assert main([*argv, "--all-strategies"]) == 0
    summary, = app.list_runs()
    assert len(set(summary["strategy_names"])) == 2
    run = app.load_run(summary["run_id"])
    assert [r["strategy_files"]["strategy_file"] for r in run.manifest["strategy_runs"]] == files
    assert run.results[0].trades.height and run.results[1].trades.is_empty()
    assert main([*argv, "--strategy-id", "same", "--strategy-id", "same"]) == 0
    assert len(app.list_runs()) == 2
