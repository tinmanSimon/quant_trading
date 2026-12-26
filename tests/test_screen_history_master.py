"""Screen archives pin a verified ticker dictionary without replacing portfolio IDs."""

from dataclasses import replace
from types import SimpleNamespace

import pytest

from data_pipeline import DataRequest, FetchQuality
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.security_master import HISTORY_PREFIX
from research import Research
from research.screening.history import screen_master_id
from test_screening import _at, _plan
from test_security_histories import FIRST, SECOND, bars, fixture_master, snapshot


def _raw(research, master, symbol, days):
    master.save(research.pipeline.store.data_dir)
    return research.pipeline.store.write_raw(
        DataRequest(symbol, _at(days[0]), _at(days[-1] + 1), timeframe="1d", provider="massive"),
        bars(symbol, [_at(day) for day in days], [11.] * len(days)),
        quality=FetchQuality(status="reported", provider_version=HISTORY_PREFIX + master.checksum),
    )


@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_recording_pins_verified_master_and_preserves_security_keys(tmp_path, layer):
    research = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    raw = _raw(research, master, FIRST, [2, 3, 4, 5, 8, 9, 10])
    options = dict(provider="massive", tickers=[FIRST], layer=layer)
    if layer == "processed":
        processed = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(master))])
        options.update(pipeline_ids={"1d": processed.pipeline_id}, research_mode="adjusted_price")
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 10)')
    result = research.screen(plan, **options, as_of=_at(5, 21), record_history=True)
    history = research.load_screen_history(result.stats["history_id"])
    assert history.metadata["security_master"] == master.checksum
    legacy = history.metadata
    del legacy["security_master"]
    assert screen_master_id(research, legacy) == master.checksum
    if layer == "raw":
        replacement = replace(master, evidence_hash="f" * 64)
        replacement.save(research.pipeline.store.data_dir)
        research.pipeline.store.replace_raw(
            raw.dataset_id, research.pipeline.read_dataset(raw.dataset_id), confirm=raw.dataset_id,
            quality=replace(raw.quality, provider_version=HISTORY_PREFIX + replacement.checksum),
        )
        assert screen_master_id(research, options) == replacement.checksum
    else:
        master.save(research.pipeline.store.data_dir).write_bytes(b"damaged")
    assert screen_master_id(research, legacy) is None
    assert history.metadata["security_master"] == master.checksum
    assert history.result(plan.id, result.closed_at).frame["ticker"].to_list() == [FIRST]


def test_mixed_or_unavailable_raw_sources_and_simulation_have_no_retrospective_master(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    _raw(research, master, FIRST, [2])
    options = dict(provider="massive", layer="raw", tickers=[FIRST, SECOND])
    assert screen_master_id(research, options) is None
    _raw(research, replace(master, evidence_hash="f" * 64), SECOND, [8])
    assert screen_master_id(research, options) is None
    assert screen_master_id(research, dict(options, tickers=[FIRST, "OLD"])) is None
    assert screen_master_id(SimpleNamespace(simulation=object()), dict(options, tickers=[FIRST])) is None
