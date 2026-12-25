"""Screen reuse checks pinned revisions without materializing or exposing prices."""

from dataclasses import replace
import re

import polars as pl
import pytest

from data_pipeline import DataQuery
from data_pipeline.processing import ScalePrices
from research.simulation import SimulationError, Simulator
from test_historic_simulation_sources import base, day, save, start


def test_only_completed_pins_contribute_without_price_reads(base, monkeypatch):
    save(base, stamps=[day(2), day(3)])
    save(base, stamps=[day(5)])
    save(base, symbol="XYZ", stamps=[day(8)])
    sim = Simulator(base)
    run = sim.start(start=day(5, 20), layer="raw", provider="yahoo")
    query = DataQuery(provider="yahoo", timeframe="1d")
    symbols = ("XYZ", "ABC")
    monkeypatch.setattr(base.pipeline, "read_dataset", lambda *_: pytest.fail("read prices"))
    view = sim.research(run).pipeline
    before = view._screen_proof(query, symbols)
    assert before["XYZ"] == ()
    token, = before["ABC"]
    assert re.fullmatch("[0-9a-f]{64}", token)
    advanced = sim.research(sim.advance(run, 1, "hour")).pipeline
    after = advanced._screen_proof(query, symbols)
    assert len(after["ABC"]) == 2 and after["ABC"][0] == token
    assert advanced._screen_proof(replace(query, end=day(5)), symbols) == before
    assert view._screen_proof(query, symbols) == before


@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_active_replacement_and_clock_changes_do_not_change_fixed_pins(base, layer):
    raw = save(base)
    if layer == "processed":
        base.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    sim, run, view = start(base, day(3, 21), layer)
    query = DataQuery(layer=layer, provider="yahoo", timeframe="1d")
    before = view._screen_proof(query, ("ABC",))
    assert len(before["ABC"]) == 1
    frame = base.pipeline.read_dataset(raw.dataset_id).with_columns(pl.col("volume") * 2)
    base.pipeline.store.replace_raw(raw.dataset_id, frame, confirm=raw.dataset_id)
    advanced = sim.research(sim.advance(run, 1, "day")).pipeline
    assert advanced._screen_proof(query, ("ABC",)) == before


def test_parent_verification_waits_for_its_first_close(base):
    first = save(base, stamps=[day(2), day(3)])
    later = save(base, stamps=[day(4)])
    output = base.pipeline.process([first.dataset_id, later.dataset_id], processors=[ScalePrices(2)])
    sim, run, view = start(base, day(4, 20), "processed")
    query = DataQuery(layer="processed", timeframe="1d", pipeline_id=output.pipeline_id)
    (base.pipeline.store.data_dir / later.relative_path).write_bytes(b"corrupt")
    assert len(view._screen_proof(query, ("ABC",))["ABC"]) == 1
    advanced = sim.research(sim.advance(run, 1, "hour")).pipeline
    with pytest.raises(SimulationError, match="Cannot verify"):
        advanced._screen_proof(query, ("ABC",))


@pytest.mark.parametrize("damage", ["parent", "output", "recipe", "schema"])
def test_recheck_pinned_parent_output_and_recipe_on_every_refresh(base, monkeypatch, damage):
    raw = save(base)
    output = base.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    _, _, view = start(base, day(3, 21), "processed")
    query = DataQuery(layer="processed", timeframe="1d", pipeline_id=output.pipeline_id)
    assert len(view._screen_proof(query, ("ABC",))["ABC"]) == 1
    root = base.pipeline.store.data_dir
    if damage == "schema":
        monkeypatch.setattr(pl, "read_parquet_schema", lambda *_: {})
    else:
        path = {"parent": root / raw.relative_path, "output": root / output.relative_path,
                "recipe": root / "metadata" / "pipelines" / f"{output.pipeline_id}.json"}[damage]
        path.write_bytes(b"corrupt")
    with pytest.raises(SimulationError, match="Cannot verify") as error:
        view._screen_proof(query, ("ABC",))
    assert str(root) not in str(error.value)
