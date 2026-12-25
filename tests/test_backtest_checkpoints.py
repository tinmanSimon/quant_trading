"""Integration checks for interruption, safe reuse and bounded parallel retries."""

import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from research import Research, ResearchError, batch
from research.checkpoints import workspace
from research.worker_memory import MemoryPressure
from test_batch_alphas import _identical
from test_file_definitions import catalog
from test_strategy_batch import app, _options
from test_strategy_snapshots import _single


def _variants():
    return [_single("15m", n) for n in (2, 3, 5)]


def _interrupt(app, strategies, completed, **options):
    simulate = app._simulate
    calls = []

    def interrupted(*args, **kwargs):
        if len(calls) == completed:
            raise RuntimeError("interrupted account")
        calls.append(True)
        return simulate(*args, **kwargs)

    with patch.object(app, "_simulate", interrupted), pytest.raises(ResearchError, match="interrupted account"):
        app.backtest(**_options(), strategies=strategies, workers=1, **options)


def test_partial_results_invisible_restart_in_another_process_pool(app, tmp_path):
    strategies = _variants()
    _interrupt(app, strategies, 1)
    assert app.list_runs() == []
    partial, = app.runs_dir.glob(".backtest-*")
    assert (partial / "account-0/0-orders.parquet").is_file()
    assert not (partial / "account-1").exists()
    # Simulate an interrupted write beyond the last committed checkpoint.
    (partial / ".writing-interrupted").mkdir()
    (partial / ".writing-interrupted/1-orders.parquet").write_bytes(b"partial")
    reopened = Research(tmp_path / "data", tmp_path / "runs")
    progress = []
    actual = reopened.backtest(**_options(), strategies=_variants(), workers=2, progress=progress.append)
    stats = actual.manifest["batch_execution"]
    assert actual.manifest["snapshot_cache"]["feeds"]["15m"]["status"] == "hit"
    assert stats["resumed"] == 1 and stats["workers"] == 2 and stats["backend"] == "processes"
    assert any(e.stage == "parallel" and e.reused == 1 and e.completed == 1 for e in progress)
    assert not partial.exists()
    assert len(app.list_runs()) == 1
    reference = app.backtest(**_options(), strategies=strategies, workers=1, resume=False)
    _identical(reference, actual)
    _identical(reference, app.load_run(actual.run_id))


def test_fresh_interpreter_can_resume_after_ungraceful_stop(app, tmp_path):
    # Terminate only the disposable child process, without running finally
    # blocks. A fresh interpreter has a new hash seed and import namespaces.
    library = catalog(tmp_path, "alphas = AlphaLibrary()", """
        strategies = StrategyLibrary()
        for key in ("first", "second"):
            strategy = strategies.create(key, key, "15m")
            @strategy.buy()
            def buy(ctx):
                return True
    """)
    child = """
import os
from pathlib import Path
from research import Research, load_files
from test_strategy_batch import _options
app = Research(Path("data"), Path("runs"))
library = load_files("examples/alphas.py", "examples/strategies.py", project_dir=Path.cwd())
simulate = app._simulate
def exit_on_second(plan, *args, **kwargs):
    if plan.spec["config"]["strategy_id"] == "second":
        os._exit(79)
    return simulate(plan, *args, **kwargs)
app._simulate = exit_on_second
app.backtest(**_options(), strategies=[library.resolve(k) for k in library.strategies], workers=1)
"""
    project = Path(__file__).resolve().parents[1]
    paths = os.pathsep.join(str(project / path) for path in ("src", "tests"))
    proc = subprocess.run([sys.executable, "-B", "-c", child], cwd=tmp_path, timeout=30,
                          env=dict(os.environ, PYTHONPATH=paths, PYTHONHASHSEED="43"))
    assert proc.returncode == 79
    assert not app.list_runs()
    run = app.backtest(**_options(), strategies=[library.resolve(k) for k in library.strategies], workers=1)
    assert run.manifest["batch_execution"]["resumed"] == 1
    assert run.results[0].trades.equals(run.results[1].trades)


def test_corrupt_checkpoint_recomputes_only_affected_account(app):
    strategies = _variants()
    _interrupt(app, strategies, 2)
    partial, = app.runs_dir.glob(".backtest-*")
    (partial / "account-1/1-trades.parquet").write_bytes(b"broken")
    with patch.object(app, "_simulate", wraps=app._simulate) as simulate:
        run = app.backtest(**_options(), strategies=strategies, workers=1)
    assert simulate.call_count == 2
    assert run.manifest["batch_execution"]["resumed"] == 1
    assert run.results[1].trades.height
    assert not partial.exists()


def test_completed_accounts_survive_failed_publication(app):
    strategies = _variants()

    def interrupt(event):
        if event.stage == "saving":
            raise RuntimeError("interrupted publication")

    with pytest.raises(RuntimeError, match="interrupted publication"):
        app.backtest(**_options(), strategies=strategies, progress=interrupt)
    assert not app.list_runs()
    with patch.object(app, "_simulate", side_effect=AssertionError("resimulated")):
        recovered = app.backtest(**_options(), strategies=strategies)
    assert recovered.manifest["batch_execution"]["resumed"] == 3
    assert len(app.list_runs()) == 1
    assert not list(app.runs_dir.glob(".backtest-*"))


def test_revalidation_is_required_and_changed_inputs_never_reuse_results(app, tmp_path):
    def library(condition):
        source = catalog(tmp_path, "alphas = AlphaLibrary()", f"""
            strategies = StrategyLibrary()
            for key in ("first", "second"):
                variant = strategies.create(key, key, "15m")
                @variant.buy()
                def buy(ctx):
                    return {condition}
        """)
        return [source.resolve(k) for k in source.strategies]

    strategies = library(True)
    _interrupt(app, strategies, 1)
    partial, = app.runs_dir.glob(".backtest-*")
    for changes in (dict(resume=False), dict(initial_available_holdings=2), dict(share_alphas=False)):
        run = app.backtest(**_options(), strategies=strategies, workers=1, **changes)
        assert not run.manifest["batch_execution"].get("resumed")
        assert partial.exists()
    changed = app.backtest(**_options(), strategies=library(False), workers=1)
    assert not changed.manifest["batch_execution"].get("resumed")
    assert not changed.results[0].trades.height
    with patch.object(app, "_snapshot", wraps=app._snapshot) as validate:
        run = app.backtest(**_options(), strategies=library(True), workers=1)
    assert validate.call_count == 1 and run.manifest["batch_execution"]["resumed"] == 1
    assert run.results[0].trades.height and not partial.exists()


def test_fresh_comparison_does_not_leave_checkpoints(app):
    _interrupt(app, _variants(), 1, resume=False)
    assert list(app.runs_dir.iterdir()) == [app.runs_dir / ".market-snapshots"]
    with pytest.raises(ResearchError, match="resume"):
        app.backtest(**_options(), strategies=_variants(), resume="yes")


def test_two_writers_cannot_publish_the_same_checkpoints(tmp_path):
    with workspace(tmp_path, "test") as path:
        marker = path / ".writing-live"
        marker.mkdir()
        with pytest.raises(ResearchError, match="already running"), workspace(tmp_path, "test"):
            pytest.fail("overlapping writers")
        assert marker.is_dir()


def test_memory_pressure_retries_in_smaller_pool_without_duplicate_results(app, monkeypatch):
    sizes = []
    original = batch._pool

    def pool(labels, work, payloads, directory, layout, progress, count, ready, guard, stats):
        sizes.append(count)
        if len(sizes) == 1:
            original(labels, work, payloads, directory, layout, progress, count, {1, 2}, guard, stats)
            assert (Path(work) / "account-0").is_dir()
            raise MemoryPressure("simulated pressure")
        assert ready == {0}
        original(labels, work, payloads, directory, layout, progress, count, ready, guard, stats)

    reference = app.backtest(**_options(), strategies=_variants(), workers=1)
    monkeypatch.setattr(batch, "_pool", pool)
    actual = app.backtest(**_options(), strategies=_variants(), workers=2)
    assert sizes == [2, 1]
    assert actual.manifest["batch_execution"]["memory_restarts"] == 1
    _identical(reference, actual)
