"""Cross-run reuse is permitted only with current, verified market inputs."""

from datetime import UTC, datetime, timedelta
import os
from unittest.mock import patch

import polars as pl
import pytest

from data_pipeline import DataQuery, DataRequest
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Instrument, PreflightError, Research, ResearchError, snapshot_cache
from research.runs import comparison_identity
from test_batch_alphas import _identical
from test_mtf_research import _at, _feed, _strategy
from test_strategy_snapshots import _single


@pytest.fixture
def app(tmp_path):
    return Research(tmp_path / "data", tmp_path / "runs")


def _run(app, **options):
    defaults = dict(tickers=["A"], strategies=[_single("15m", 2)], start=_at(11), end=_at(13),
                    provider="massive", workers=1, report_mode="standard", trade_valid_stretches=True)
    return app.backtest(**(defaults | options))


def _status(run):
    return {tf: entry["status"] for tf, entry in run.manifest["snapshot_cache"]["feeds"].items()}


def test_reopen_mixed_feeds_preserves_masks_order_effective_starts_and_ledgers(app):
    for tf in ("15m", "1d"):
        _feed(app, "A", tf, omit=[_at(11, 15), _at(11, 15, 15)])
        _feed(app, "Z", tf, first=11 if tf == "15m" else 7, omit=[_at(12, 14)])
    options = dict(tickers=["Z", "MISSING", "A"], fill_isolated_intraday_bars=True,
                   strategies=[_strategy(), _single("15m", 4)])
    first = _run(app, **options)
    assert _status(first) == {"15m": "built", "1d": "built"}
    assert first.manifest["tickers"] == ["Z", "A"]
    assert first.manifest["synthetic_bars"] and first.manifest["unavailable_bars"]
    second = Research(app.pipeline.store.data_dir, app.runs_dir)
    with patch.object(second.pipeline, "read_dataset", side_effect=AssertionError("unexpected full decode")):
        warm = _run(second, **options)
    assert _status(warm) == {"15m": "hit", "1d": "hit"}
    assert warm.manifest["as_of"] > first.manifest["as_of"]
    assert warm.manifest["skipped_tickers"] == first.manifest["skipped_tickers"]
    assert comparison_identity(first.manifest) == comparison_identity(warm.manifest)
    _identical(first, second.load_run(warm.run_id))
    uncached = _run(app, **options, reuse_snapshot=False)
    assert uncached.manifest["snapshot_cache"] == {"enabled": False, "feeds": {}}
    _identical(uncached, warm)
    # Changing a report or the number of strategies does not change the feed.
    assert _status(_run(app, **options, report_mode="full")) == _status(warm)
    assert len(second.list_runs()) == 4


def test_new_data_for_excluded_ticker_and_active_replacement_invalidate_one_feed(app):
    for tf in ("15m", "1d"):
        _feed(app, "A", tf)
    raw = _feed(app, "B", "15m")
    opts = dict(tickers=["A", "B"], strategies=[_strategy()])
    assert _run(app, **opts).manifest["tickers"] == ["A"]
    assert _status(_run(app, **opts)) == {"15m": "hit", "1d": "hit"}
    _feed(app, "B", "1d")
    included = _run(app, **opts)
    assert included.manifest["tickers"] == ["A", "B"]
    assert _status(included) == {"15m": "hit", "1d": "built"}
    store = app.pipeline.store
    new = store.replace_raw(raw.dataset_id, store.read_dataset(raw.dataset_id), confirm=raw.dataset_id)
    changed = _run(app, **opts)
    assert _status(changed) == {"15m": "built", "1d": "hit"}
    assert changed.manifest["sources"]["B"][0]["dataset_id"] == new.dataset_id


def test_reuse_checks_as_of_eligibility_options_order_calendar_and_code(app, monkeypatch):
    for symbol in ("A", "B"):
        _feed(app, symbol, "15m")
    _run(app, as_of=_at(13))
    repeat = _run(app, as_of=_at(14))
    assert _status(repeat) == {"15m": "hit"}
    assert repeat.manifest["as_of"] == _at(14).isoformat()
    with pytest.raises(PreflightError, match="complete"):
        _run(app, as_of=_at(11))
    for value in (datetime.now(UTC) + timedelta(days=1), datetime(2024, 3, 14)):
        with pytest.raises(ResearchError, match="as_of"):
            _run(app, as_of=value)
    with pytest.raises(ResearchError, match="reuse_snapshot"):
        _run(app, reuse_snapshot=1)
    app.instruments["A"] = Instrument("B")
    with pytest.raises(PreflightError, match="symbol does not match"):
        _run(app)
    app.instruments.clear()
    monkeypatch.setattr(snapshot_cache.xcals, "__version__", "future")
    assert _status(_run(app)) == {"15m": "built"}
    monkeypatch.setattr(snapshot_cache, "_version", lambda: "different implementation")
    assert _status(_run(app)) == {"15m": "built"}
    for opts in (dict(trade_valid_stretches=False), dict(fill_isolated_intraday_bars=True),
                 dict(strategies=[_single("15m", 4)]), dict(end=_at(12)),
                 dict(tickers=["A", "B"]), dict(tickers=["B", "A"])):
        assert _status(_run(app, **opts)) == {"15m": "built"}
        assert _status(_run(app, **opts)) == {"15m": "hit"}


@pytest.mark.parametrize("file", ["prices.arrow", "prices.masks", "manifest.json", "index.json", "index.sha256"])
def test_damage_to_disposable_snapshot_causes_safe_rebuild(app, file):
    _feed(app, "A", "15m")
    first = _run(app)
    folder = app.runs_dir / ".market-snapshots" / "15m"
    artifact = folder / file
    artifact.write_bytes(b"damaged")
    rebuilt = _run(app)
    assert _status(rebuilt) == {"15m": "built"}
    assert _status(_run(app)) == {"15m": "hit"}
    assert rebuilt.results[0].orders.equals(first.results[0].orders)
    assert not list(folder.parent.glob(".writing-*"))


def test_snapshot_is_optional_and_will_not_follow_redirected_paths(app, tmp_path, monkeypatch):
    _feed(app, "A", "15m")
    _run(app, reuse_snapshot=False)
    root = app.runs_dir / ".market-snapshots"
    assert not root.exists()
    target = tmp_path / "other"
    target.mkdir()
    root.symlink_to(target, target_is_directory=True)
    assert _status(_run(app)) == {"15m": "bypassed"}
    assert not list(target.iterdir())
    root.unlink()
    with patch.object(snapshot_cache, "_dump_feed", side_effect=OSError("disk full")):
        assert _status(_run(app)) == {"15m": "unavailable"}
    assert not list(root.iterdir())
    monkeypatch.setattr(snapshot_cache, "_MAX_FEED_BYTES", 1)
    assert _status(_run(app)) == {"15m": "bypassed"}


def test_skipped_validation_errors_are_retried_on_the_next_run(app):
    _feed(app, "A", "15m")
    _feed(app, "B", "15m")
    read = app.pipeline.read_dataset
    fail_next = True

    def flaky(key):
        nonlocal fail_next
        if fail_next:
            fail_next = False
            raise OSError("transient read failure")
        return read(key)

    opts = dict(tickers=["A", "B"], skip_problematic_tickers=True)
    with patch.object(app.pipeline, "read_dataset", side_effect=flaky):
        partial = _run(app, **opts)
    assert _status(partial) == {"15m": "bypassed"}
    assert partial.manifest["tickers"] == ["B"]
    assert _run(app, **opts).manifest["tickers"] == ["A", "B"]


@pytest.mark.parametrize("damage", ["parent", "output", "recipe"])
def test_adjusted_snapshots_recheck_parent_output_and_shared_recipe(app, damage):
    raw = _feed(app, "A", "15m")
    coverage = ActionCoverage("A", _at(7).date(), _at(12).date(), source_basis="unadjusted", security_id="A")
    actions = ActionSnapshot("massive", _at(12).date(), _at(13), (coverage,), ())
    output = app.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(actions)],
                                  adjust_corporate_actions=False)
    opts = dict(layer="processed", pipeline_id=output.pipeline_id, research_mode="adjusted_price")
    assert _status(_run(app, **opts)) == {"15m": "built"}
    assert _status(_run(app, **opts)) == {"15m": "hit"}
    root = app.pipeline.store.data_dir
    path = {"parent": root / raw.relative_path, "output": root / output.relative_path,
            "recipe": root / "metadata" / "pipelines" / f"{output.pipeline_id}.json"}[damage]
    before = path.stat()
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(payload)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
    with pytest.raises(PreflightError, match="checksum|Checksum|recipe"):
        _run(app, **opts)


def test_one_verified_recipe_can_serve_both_reopened_feeds(app, monkeypatch):
    from data_pipeline.processing import ProcessorRegistry

    coverage = ActionCoverage("A", _at(7).date(), _at(12).date(), source_basis="unadjusted", security_id="A")
    actions = ActionSnapshot("massive", _at(12).date(), _at(13), (coverage,), ())
    for tf in ("15m", "1d"):
        raw = _feed(app, "A", tf)
        output = app.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(actions)],
                                      adjust_corporate_actions=False)
    opts = dict(layer="processed", pipeline_id=output.pipeline_id, research_mode="adjusted_price",
                strategies=[_strategy()])
    first = _run(app, **opts)
    load = ProcessorRegistry.load
    calls = []

    def spy(self, text):
        calls.append(text)
        return load(self, text)

    monkeypatch.setattr(ProcessorRegistry, "load", spy)
    warm = _run(app, **opts)
    assert _status(warm) == {"15m": "hit", "1d": "hit"}
    assert calls == [output.processors_json]
    assert comparison_identity(first.manifest) == comparison_identity(warm.manifest)


def test_competing_replacement_preserves_existing_mappings_and_skips_busy_cache(app):
    _feed(app, "A", "15m")
    first = _run(app)
    # A reader has opened the previous generation. A different request can
    # now replace its slot without overwriting the reader's mapped bytes.
    simulate = app._simulate
    other = Research(app.pipeline.store.data_dir, app.runs_dir)

    def simulate_with_replacement(*args, **kwargs):
        assert _status(_run(other, end=_at(12))) == {"15m": "built"}
        return simulate(*args, **kwargs)

    with patch.object(app, "_simulate", simulate_with_replacement):
        warm = _run(app)
    assert _status(warm) == {"15m": "hit"}
    assert first.results[0].equity.equals(warm.results[0].equity)
    with snapshot_cache._lock(app.runs_dir / ".market-snapshots", snapshot_cache.fcntl.LOCK_EX):
        assert _status(_run(app, end=_at(12))) == {"15m": "unavailable"}
    assert _status(_run(app, end=_at(12))) == {"15m": "hit"}


def test_short_history_can_become_eligible_then_disappear(app):
    a = _feed(app, "A", "1d")
    _feed(app, "B", "1d", first=11)
    options = dict(tickers=["A", "B"], strategies=[_single("1d", 2)])
    first = _run(app, **options)
    assert first.manifest["tickers"] == ["A"]
    assert "warm-up" in first.manifest["skipped_tickers"]["B"]
    assert _status(_run(app, **options)) == {"1d": "hit"}
    store = app.pipeline.store
    earlier = store.read_dataset(a.dataset_id).head(2).with_columns(pl.lit("B").alias("symbol"))
    store.write_raw(DataRequest("B", _at(7), _at(11), provider="massive", timeframe="1d"), earlier)
    admitted = _run(app, **options)
    assert _status(admitted) == {"1d": "built"}
    assert admitted.manifest["tickers"] == ["A", "B"]
    plan = store.plan_delete(DataQuery(provider="massive", symbol="B", timeframe="1d",
                                       start=_at(7), end=_at(13)))
    store.delete(plan, confirm=plan.operation_id)
    partial = _run(app, **options)
    assert _status(partial) == {"1d": "built"}
    assert partial.manifest["tickers"] == ["A"]


def test_long_gap_records_and_nonuniform_histories_round_trip(app):
    from research.instruments import expected_bars

    grid = expected_bars(Instrument("A"), start=_at(11), end=_at(13), timeframe="5m")
    _feed(app, "A", "5m", omit=[bar.timestamp for bar in grid[3:95]])
    _feed(app, "Z", "5m", first=11)
    opts = dict(tickers=["Z", "A"], strategies=[_single("5m", 2), _single("5m", 3)])
    first = _run(app, **opts)
    assert first.manifest["unavailable_bars"]["A"]["count"] == 92
    warm = _run(app, **opts)
    assert _status(warm) == {"5m": "hit"}
    assert comparison_identity(first.manifest) == comparison_identity(warm.manifest)
    _identical(first, warm)
