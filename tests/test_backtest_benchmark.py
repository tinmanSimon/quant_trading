"""Reproduce the command-line comparison without vendor data or private files."""

from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
import runpy
from types import SimpleNamespace

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.schemas import OHLCV_SCHEMA
from research import Research
from research.backtesting import BacktestResult, ExecutionSettings
from research.instruments import Instrument, expected_bars
from test_strategy_snapshots import _single


@pytest.fixture(scope="module")
def benchmark():
    return runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "benchmark_backtest.py"))


def test_large_grid_uses_matching_ids_and_risk_variants(tmp_path, benchmark):
    root = tmp_path / "other"
    root.mkdir()
    callbacks = benchmark["grid"](tmp_path, 144, True)
    structured = benchmark["grid"](root, 144, False)
    assert len({s.strategy_id for s in structured}) == 144
    for a, b in zip(callbacks, structured, strict=True):
        assert a.strategy_id == b.strategy_id and a.lookbacks == b.lookbacks
        for field in ("stop_loss", "take_profit", "max_holding_days"):
            assert getattr(a.worker, field) == getattr(b.worker, field)


def _standard_run():
    orders = pl.DataFrame({"status": ["filled", "rejected"], "signal_evidence": ["entry", None]})
    result = BacktestResult(
        symbol="PORTFOLIO", settings=ExecutionSettings(), metrics={}, metadata={"effective_starts": {}},
        strategy_spec={"config": {"strategy_id": "sma", "worker": {"name": "structured_rules"}}},
        orders=orders, trades=orders.head(1), equity=pl.DataFrame({"cash": [0.0]}))
    manifest = dict(report_mode="standard", strategy_runs=[{"entry_windows": {"XYZ": []}}],
                    warnings=[], parent_sources={"XYZ": ["original"]})
    return SimpleNamespace(manifest=manifest, results=[result])


def test_standard_verification_checks_provenance_coverage_evidence_and_signed_zero(benchmark):
    verify = benchmark["verify"]
    reference, candidate = _standard_run(), _standard_run()
    verify(reference, candidate)
    for field in ("parent_sources", "warnings", "unavailable_bars"):
        changed = _standard_run()
        changed.manifest[field] = {"XYZ": "changed"}
        with pytest.raises(ValueError, match=field):
            verify(reference, changed)
    changed = _standard_run()
    changed.manifest["strategy_runs"][0]["entry_windows"] = {}
    with pytest.raises(AssertionError, match="entry_windows"):
        verify(reference, changed)
    candidate.results[0].trades = candidate.results[0].trades.with_columns(
        pl.lit("changed").alias("signal_evidence"))
    with pytest.raises(AssertionError, match="trades"):
        verify(reference, candidate)
    candidate = _standard_run()
    candidate.results[0].equity = pl.DataFrame({"cash": [-0.0]})
    with pytest.raises(AssertionError, match="Float bits"):
        verify(reference, candidate)
    reference.manifest["report_mode"] = "research"
    with pytest.raises(ValueError, match="Insufficient reference"):
        verify(reference, candidate)


def test_alpha_comparison_accepts_only_the_verified_source_change(tmp_path, monkeypatch):
    scripts = Path(__file__).parents[1] / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    compare = runpy.run_path(str(scripts / "benchmark_custom_alphas.py"))["verify_migration"]
    from research.runs import ResearchRun

    def report(source):
        run = _standard_run()
        result = run.results[0]
        result.metrics["total_pnl"] = 0.
        result.strategy_spec.update(name="file_strategy", version="1")
        result.strategy_spec["config"].update(
            alpha_file="examples/alphas.py", label="test",
            fingerprints={"examples/alphas.py": sha256(source.read_bytes()).hexdigest(),
                          "examples/strategies.py": "same"})
        run.manifest["results"] = [{"files": {"equity": {"sha256": "same"}}}]
        return ResearchRun("check", "", (result,), pl.DataFrame(), run.manifest, tmp_path)

    old, new = tmp_path / "old.py", tmp_path / "new.py"
    old.write_text("before")
    new.write_text("after")
    left, right = report(old), report(new)
    compare(left, right, old, new)
    with pytest.raises(ValueError, match="Unexpected alpha source"):
        compare(left, right, old, old)
    right.results[0].strategy_spec["config"]["fingerprints"]["examples/strategies.py"] = "changed"
    with pytest.raises(AssertionError, match="strategy definitions"):
        compare(left, right, old, new)


def test_command_replays_a_local_universe_and_checks_all_report_modes(tmp_path, benchmark, capsys):
    data, runs, output = (tmp_path / name for name in ("data", "runs", "comparisons"))
    app = Research(data, runs)
    first, start, end = [datetime(2024, month, 1, tzinfo=UTC) for month in (1, 4, 5)]
    for timeframe in ("15m", "1d"):
        bars = expected_bars(Instrument("XYZ"), start=first, end=end, timeframe=timeframe)
        rows = []
        for i, bar in enumerate(bars):
            value = (100 + i / 2) if timeframe == "1d" else float(100 + (i % 6))
            rows.append((bar.timestamp, "XYZ", value, value, value, value, 1000.))
        app.pipeline.ingest_frame(DataRequest("XYZ", first, end, timeframe=timeframe),
                                  pl.DataFrame(rows, schema=OHLCV_SCHEMA, orient="row"))
    source = app.backtest(["XYZ"], strategies=[_single("1d", 3)], start=start, end=end)
    args = ["--source-run", source.run_id, "--data-dir", str(data), "--runs-dir", str(runs),
            "--output-dir", str(output), "--workers", "1", "--limit", "1"]
    main = benchmark["main"]
    main([*args, "--case", "callbacks"])
    baseline, = output.glob("*/manifest.json")
    main([*args, "--case", "structured", "--profile", "--check", str(baseline.parent)])
    reference, = set(output.glob("*/manifest.json")) - {baseline}
    for mode in ("research", "unshared"):
        main([*args, "--case", mode, "--check", str(reference.parent)])
    prior = set(output.glob("*/manifest.json"))
    main([*args, "--case", "standard", "--check", str(reference.parent)])
    standard, = set(output.glob("*/manifest.json")) - prior
    text = capsys.readouterr().out
    assert text.count("Verified all 12 accounts") == 4 and "worker_seconds" in text
    main([*args, "--case", "standard", "--no-snapshot-cache", "--execution-engine", "python",
          "--check", str(standard.parent)])
    text = capsys.readouterr().out
    stats, _ = json.JSONDecoder().raw_decode(text[text.index("{"):])
    assert "Verified all 12 accounts" in text
    assert "Matching Parquet checksums 60/60." in text
    assert stats["execution_engine"] == "python"
    assert stats["engines_used"] == {"python": 12}
    assert stats["fallbacks"] == {}
    assert stats["snapshot_cache"]["enabled"] is False
    assert stats["orders"] == stats["rejected"] + stats["fills"]
    assert sum(stats["rejected_by_reason"].values()) == stats["rejected"]
    stages = ("planning_s", "validation_s", "execution_s", "publication_s")
    assert sum(stats[key] for key in stages) == pytest.approx(stats["wall_s"])
    saved = Research(data, output)
    original = saved.load_run(baseline.parent.name)
    candidate = saved.load_run(reference.parent.name)
    assert candidate.results[0].metrics["order_count"] > 0
    with pytest.raises(ValueError, match="Insufficient reference"):
        benchmark["verify"](saved.load_run(standard.parent.name), candidate)
    candidate.results[0].metrics["order_count"] += 1
    with pytest.raises(AssertionError, match="metrics"):
        benchmark["verify"](original, candidate)
    with pytest.raises(SystemExit):
        main([*args, "--limit", "0"])

    prior = set(output.glob("*/manifest.json"))
    main([*args, "--entry-policy", "--case", "structured"])
    managed, = set(output.glob("*/manifest.json")) - prior
    capsys.readouterr()
    for mode in ("standard", "research"):
        main([*args, "--entry-policy", "--case", mode, "--check", str(managed.parent)])
        text = capsys.readouterr().out
        stats, _ = json.JSONDecoder().raw_decode(text[text.index("{"):])
        assert "Verified all 12 accounts" in text
        assert stats["entry_policy"] == "callback"
        assert stats["entry_candidates"] > 0
        assert (stats["entry_decision_bytes"] > 0) == (mode == "standard")

    prior = set(output.glob("*/manifest.json"))
    main([*args, "--rank-entries", "--case", "standard", "--execution-engine", "python"])
    ranked, = set(output.glob("*/manifest.json")) - prior
    capsys.readouterr()
    main([*args, "--rank-entries", "--case", "standard", "--check", str(ranked.parent)])
    text = capsys.readouterr().out
    ranked_stats, _ = json.JSONDecoder().raw_decode(text[text.index("{"):])
    assert "Matching Parquet checksums 72/72." in text
    assert ranked_stats["entry_policy"] == "rank_by_alpha"
    assert ranked_stats["entry_candidates"] == stats["entry_candidates"]
    assert ranked_stats["skipped_entries"] == stats["skipped_entries"]
    with pytest.raises(SystemExit):
        main([*args, "--rank-entries", "--entry-policy"])
