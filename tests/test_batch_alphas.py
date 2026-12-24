"""Numerical parity, isolation and actual process overlap for comparison runs."""

from dataclasses import fields
import os
from threading import Lock, get_ident
from types import SimpleNamespace

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from research import ResearchError, UnifiedStrategy, batch, load_files, worker_memory
from research.factors import FactorRegistry
from test_file_definitions import catalog
from test_strategy_batch import app, _options
from test_strategy_snapshots import _single


def _identical(reference, actual):
    assert reference.manifest["strategy_runs"] == actual.manifest["strategy_runs"]
    assert_frame_equal(reference.comparison, actual.comparison, check_exact=True)
    for left, right in zip(reference.results, actual.results, strict=True):
        for field in fields(left):
            a, b = getattr(left, field.name), getattr(right, field.name)
            if isinstance(a, pl.DataFrame):
                assert_frame_equal(a, b, check_exact=True)
                for col, dtype in a.schema.items():
                    if dtype == pl.Float64:
                        assert a[col].to_numpy().tobytes() == b[col].to_numpy().tobytes()
            else:
                assert a == b, field.name


def test_parallel_custom_and_builtin_alphas_compute_once_across_gaps(app, tmp_path):
    library = catalog(tmp_path, f"""
        from pathlib import Path
        alphas = AlphaLibrary()
        alphas.add("strength", "rsi", "15m", 3)
        alphas.add("vol", "average_volume", "15m", 2)

        @alphas.custom("floor", "15m", 2)
        def floor(bars):
            return bars["low"].min()

        @alphas.custom("ceiling", "15m", 2, vectorized=True)
        def ceiling(bars):
            with Path({str(tmp_path / "calls")!r}).open("a") as log:
                print(bars["symbol"][0], bars.height, file=log)
            return bars["high"].rolling_max(2)
    """, f"""
        import os, time
        from pathlib import Path
        strategies = StrategyLibrary()
        started = False
        for key in ("first", "second", "third"):
            strategy = strategies.create(key, key, "15m")
            @strategy.buy(alphas=["strength", "vol", "floor", "ceiling"])
            def buy(ctx):
                global started
                if not started and os.getpid() != {os.getpid()}:
                    root = Path({str(tmp_path)!r})
                    (root / ("pid-" + str(os.getpid()))).touch()
                    until = time.monotonic() + 15
                    while len(list(root.glob("pid-*"))) < 2:
                        if time.monotonic() > until:
                            raise AssertionError("Workers did not overlap")
                        time.sleep(.01)
                    started = True
                return (ctx.alpha("strength") <= 100 and ctx.alpha("vol") > 0
                        and ctx.alpha("floor") <= ctx.alpha("ceiling"))
    """)
    options = dict(_options(), strategies=[library.resolve(k) for k in library.strategies])
    reference = app.backtest(**options, workers=1, share_alphas=False)
    assert reference.results[0].trades.height
    log = tmp_path / "calls"
    uncached = log.read_text().splitlines()
    log.write_text("")
    events, caller = [], get_ident()

    def progress(event):
        assert get_ident() == caller
        events.append(event)

    run = app.backtest(**options, workers=2, progress=progress)
    assert len(list(tmp_path.glob("pid-*"))) == 2
    assert any(e.stage == "parallel" and e.completed == 3 for e in events)
    assert sorted(log.read_text().splitlines() * 3) == sorted(uncached)
    assert len(uncached) == 9  # Two valid stretches for A and one for B per account.
    assert run.manifest["batch_execution"] == dict(backend="processes", workers=2, share_alphas=True,
                                                  shared_alphas=4, alpha_hits=16, alpha_misses=8)
    _identical(reference, app.load_run(run.run_id))


def test_all_builtin_series_and_different_periods_match_uncached_portfolio(app):
    factors = []
    for definition in FactorRegistry().definitions():
        name = definition.name
        n = 1 if name in {"open", "high", "low", "close", "volume"} else 3
        factors.append(dict(id=f"input_{name}", name=name, lookback=n))
    factors.append(dict(id="longer", name="sma", lookback=5))
    strategy = UnifiedStrategy(
        execution_timeframe="15m", mode="portfolio", factors=factors,
        weights=[dict(factor=f["id"]) for f in factors],
    )
    options = dict(_options(), strategies=[strategy, strategy])
    reference = app.backtest(**options, workers=1, share_alphas=False)
    run = app.backtest(**options, workers=2)
    _identical(reference, run)
    assert run.results[0].factor_values.height
    stats = run.manifest["batch_execution"]
    assert stats["shared_alphas"] == len(factors)
    assert stats["alpha_hits"] == stats["alpha_misses"] == 2 * len(factors)


def test_aliases_share_between_signals_and_portfolio_but_registries_are_isolated(app):
    calls = []

    def make_registry(sign):
        registry = FactorRegistry()
        registry.register_window("test", "1", lambda bars: calls.append(sign) or sign * bars["close"][-1])
        return registry

    def strategy(registry, alias, mode="signals"):
        factor = dict(id=alias, name="test", lookback=2)
        options = (dict(weights=[dict(factor=alias)]) if mode == "portfolio" else
                   dict(rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor=alias, value=0))]))
        return UnifiedStrategy(execution_timeframe="15m", factor_registry=registry, factors=[factor],
                               mode=mode, **options)

    shared = make_registry(1)
    strategies = [strategy(shared, "first"), strategy(make_registry(-1), "first"),
                  strategy(shared, "different", "portfolio")]
    reference = app.backtest(**_options(), strategies=strategies, workers=1, share_alphas=False)
    total = calls.count(1)
    for _ in range(2):
        calls.clear()
        run = app.backtest(**_options(), strategies=strategies, workers=1)
        _identical(reference, run)
        assert calls.count(1) == calls.count(-1) == total // 2 > 0
        assert run.manifest["batch_execution"]["alpha_hits"] == 2
        assert run.results[0].trades.height and not run.results[1].trades.height


def test_same_custom_alpha_library_across_files_and_different_warmups(app, tmp_path):
    strategies = """
        strategies = StrategyLibrary()
        for key, n in (("normal", 1), ("long", 3)):
            variant = strategies.create(key, key, "15m")
            @variant.buy(alphas=["change"], history=n)
            def buy(ctx):
                return ctx.alpha("change") == 0
    """
    (tmp_path / "examples").mkdir()
    (tmp_path / "examples/helpers.py").write_text(
        'def change(bars):\n    return bars["close"][-1] - bars["close"][0]\n')
    library = catalog(tmp_path, """
        from .helpers import change
        alphas = AlphaLibrary()
        alphas.custom("change", "15m", 2)(change)
    """, strategies)
    generated = tmp_path / "examples/generated_strategies.py"
    generated.write_text((tmp_path / "examples/strategies.py").read_text().replace("normal", "other"))
    other = load_files("examples/alphas.py", "examples/generated_strategies.py", project_dir=tmp_path)
    variants = [library.resolve("normal"), other.resolve("other"), library.resolve("long")]
    reference = app.backtest(**_options(), strategies=variants, workers=1, share_alphas=False)
    run = app.backtest(**_options(), strategies=variants, workers=2)
    _identical(reference, run)
    assert run.manifest["batch_execution"]["alpha_hits"] == 2
    assert run.manifest["batch_execution"]["alpha_misses"] == 2


def test_registry_subclass_can_override_builtins(app):
    class SignedRegistry(FactorRegistry):
        def __init__(self, sign):
            super().__init__()
            self.sign = sign

        def load(self, spec):
            original = super().load(spec)
            return SimpleNamespace(calculate=lambda frame: self.sign * original.calculate(frame))

    def strategy(sign):
        return UnifiedStrategy(execution_timeframe="15m", factor_registry=SignedRegistry(sign),
                               factors=[dict(id="value", name="close")],
                               rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="value", value=0))])

    run = app.backtest(**_options(), strategies=[strategy(1), strategy(-1)])
    assert run.manifest["batch_execution"]["shared_alphas"] == 0
    assert run.results[0].trades.height and not run.results[1].trades.height


def test_auto_respects_memory_cpu_and_explicit_limit(monkeypatch):
    monkeypatch.setattr(batch.loky, "cpu_count", lambda *, only_physical_cores: 8)
    snapshot = SimpleNamespace(bars={"A": range(100_000)}, additional_feeds={})
    layout = SimpleNamespace(accounts=range(48), size=1_000_000)
    monkeypatch.setattr(worker_memory, "_available_memory", lambda: 10 << 30)
    assert batch._schedule(snapshot, layout, None) == (8, True)
    monkeypatch.setattr(worker_memory, "_available_memory", lambda: 1 << 30)
    assert batch._schedule(snapshot, layout, None) == (2, True)
    assert batch._schedule(snapshot, layout, 4) == (4, True)
    assert batch._schedule(snapshot, layout, 1) == (1, False)
    assert batch._schedule(snapshot, layout, 100) == (48, True)


def test_nontransferable_callback_falls_back_only_in_auto(app, monkeypatch):
    lock = Lock()

    def callback(frame):
        with lock:
            return frame["close"][-1]

    registry = FactorRegistry()
    registry.register_window("test", "1", callback)
    strategy = UnifiedStrategy(execution_timeframe="15m", factor_registry=registry,
                               factors=[dict(id="value", name="test", lookback=2)],
                               rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="value", value=0))])
    monkeypatch.setattr(batch, "_schedule", lambda *args: (2, True))
    with pytest.raises(ResearchError, match="workers=1"):
        app.backtest(**_options(), strategies=[strategy, strategy], workers=2)
    assert not app.list_runs()
    run = app.backtest(**_options(), strategies=[strategy, strategy])
    assert run.manifest["batch_execution"]["backend"] == "threads"
    assert run.manifest["batch_execution"]["fallback"]
    assert run.results[0].trades.height and run.results[0].trades.equals(run.results[1].trades)


def test_worker_failure_never_publishes_partial_run(app, tmp_path, monkeypatch):
    import tempfile
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    bad = catalog(tmp_path, "alphas = AlphaLibrary()", """
        strategy = Strategy("broken_variant", "Broken", "1d")
        @strategy.buy()
        def buy(ctx):
            raise ValueError("rule failed")
    """).resolve("broken_variant")
    with pytest.raises(ResearchError, match="broken_variant.*rule failed"):
        app.backtest(**_options(), strategies=[_single("1d", 1), bad], workers=2, progress=lambda e: None)
    assert not app.list_runs()
    assert not list(tmp_path.glob("quant-batch-*"))


@pytest.mark.parametrize("options", [dict(workers=n) for n in (False, 0, -1, 1.5)] + [dict(share_alphas=1)])
def test_invalid_execution_options_rejected_before_preflight(app, options):
    with pytest.raises(ResearchError, match=next(iter(options))):
        app.backtest(**_options(), strategies=[], **options)
