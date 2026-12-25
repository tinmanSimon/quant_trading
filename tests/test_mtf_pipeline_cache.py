"""Only the built-in recipe construction is shared across ticker validations."""

from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock

import pytest

from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing import (
    ProcessorRegistry, ResampleRegularHours1h, ResampleRegularHours4h, discover_processors,
)
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research, ResearchError
from research.instruments import Instrument, expected_bars
from research.processed import AdjustmentValidation, validate_processed_source
from backtest_helpers import rising
from test_mtf_research import _at, _feed


@pytest.mark.parametrize("adjustment", ["before", "after", None])
def test_preflight_loads_each_builtin_recipe_once_per_run(tmp_path, monkeypatch, adjustment):
    app = Research(tmp_path / "data", tmp_path / "runs")
    raw = [_feed(app, s, "15m") for s in ("A", "B")]
    first, last = _at(7).date(), _at(12).date()
    steps = []
    recipes = [ResampleRegularHours1h.for_dates(first, last), ResampleRegularHours4h.for_dates(first, last)]
    if adjustment:
        coverage = tuple(ActionCoverage(s, first, last, source_basis="unadjusted", security_id=s) for s in ("A", "B"))
        steps.append(AdjustCorporateActions(ActionSnapshot("massive", last, _at(13), coverage, ())))
        recipes.append(None)  # The execution feed has only the adjustment.
    ids = {}
    for resampler in recipes:
        processors = steps + ([resampler] if resampler else [])
        if adjustment == "after":
            processors.reverse()
        for item in raw:
            output = app.pipeline.process(item.dataset_id, adjust_corporate_actions=False,
                                          processors=processors)
            ids[output.request.timeframe] = output.pipeline_id

    loaded = []
    load = ProcessorRegistry.load

    def record(self, specs):
        configured = load(self, specs)
        loaded.append(configured.fingerprint)
        return configured

    monkeypatch.setattr(ProcessorRegistry, "load", record)
    for _ in range(2):
        loaded.clear()
        report = app.preflight(["A", "B"], strategies=[rising(tf) for tf in ids], provider="massive",
                               start=_at(11), end=_at(13), layer="processed", pipeline_ids=ids,
                               research_mode="adjusted_price" if adjustment else "strict")
        assert report.ok, report.issues
        assert sorted(loaded) == sorted(ids.values())


def test_cached_recipe_still_checks_each_revision_and_registry(tmp_path, monkeypatch):
    app = Research(tmp_path / "data", tmp_path / "runs")
    raw = _feed(app, "A", "15m")
    hourly = ResampleRegularHours1h.for_dates(_at(7).date(), _at(12).date())
    output = app.pipeline.process(raw.dataset_id, processors=[hourly], adjust_corporate_actions=False)
    bars = expected_bars(Instrument("A"), start=_at(7), end=_at(13), timeframe="1h")
    registry = discover_processors()
    cache = AdjustmentValidation()

    def check(item=output, **overrides):
        options = dict(registry=registry, parent_cache={}, adjustment_cache=cache, bars=bars)
        return validate_processed_source(app.pipeline, item, pipeline_id=item.pipeline_id, **(options | overrides))

    check()
    with pytest.raises(ResearchError, match="fingerprint"):
        check(replace(output, pipeline_id="different"))
    with pytest.raises(ResearchError, match="fingerprint"):
        check(replace(output, processors_json="[]"))
    with pytest.raises(ResearchError, match="distinct, exact raw parent"):
        check(replace(output, parent_ids=()))
    with pytest.raises(ResearchError, match="output timeframe/contract"):
        check(replace(output, request=replace(output.request, timeframe="4h")))
    with pytest.raises(ProcessingError, match="execution calendar"):
        check(bars=(replace(bars[0], close=bars[0].close - timedelta(minutes=15)),))
    timestamps = app.pipeline.read_dataset(raw.dataset_id)["timestamp"]
    with pytest.raises(ResearchError, match="incomplete raw source coverage"):
        check(parent_cache={raw.dataset_id: (raw, timestamps.slice(1))})
    definition = registry.definition
    monkeypatch.setattr(registry, "definition", lambda *args: replace(definition(*args), causal=False))
    with pytest.raises(ResearchError, match="no declared causality"):
        check()

    # A different registry can bind the same name and version to a custom subclass.
    class Custom(ResampleRegularHours1h):
        pass

    other = ProcessorRegistry()
    other.register_class(Custom)
    load = Mock(wraps=other.load)
    monkeypatch.setattr(other, "load", load)
    check(registry=other)
    check(registry=other)
    assert load.call_count == 2


def test_daily_and_intraday_reuse_one_adjustment_without_reusing_file_checks(tmp_path, monkeypatch):
    app = Research(tmp_path / "data", tmp_path / "runs")
    snapshot = ActionSnapshot("massive", _at(12).date(), _at(13), (
        ActionCoverage("A", _at(7).date(), _at(12).date(), source_basis="unadjusted", security_id="A"),
    ), ())
    for tf in ("15m", "1d"):
        raw = _feed(app, "A", tf)
        output = app.pipeline.process(raw.dataset_id, adjust_corporate_actions=False,
                                      processors=[AdjustCorporateActions(snapshot)])
    load = ProcessorRegistry.load
    calls = []

    def record(registry, specs):
        result = load(registry, specs)
        calls.append(result.fingerprint)
        return result

    monkeypatch.setattr(ProcessorRegistry, "load", record)
    opts = dict(strategies=[rising("1d"), rising("15m")], provider="massive", start=_at(11), end=_at(13),
                layer="processed", pipeline_id=output.pipeline_id, research_mode="adjusted_price")
    assert app.preflight(["A"], **opts).ok
    assert calls == [output.pipeline_id]
    path = tmp_path / "data" / raw.relative_path
    payload = bytearray(path.read_bytes())
    payload[len(payload) // 2] ^= 1
    path.write_bytes(payload)
    report = app.preflight(["A"], **opts)
    assert not report.ok and any("Checksum mismatch" in error.message for error in report.issues)
