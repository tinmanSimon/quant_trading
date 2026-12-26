"""Screen labels use only the permanent-ID history visible to the replay."""

import pytest

from data_pipeline import DataIntegrityError, DataRequest
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.quality import FetchQuality
from data_pipeline.security_master import HISTORY_PREFIX
from research import Research
from research.simulation import Simulator
from test_security_histories import FIRST, SECOND, bars, day, fixture_master, snapshot, stamp


@pytest.fixture(params=["raw", "processed"])
def replay(tmp_path, request):
    research = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    path = master.save(research.pipeline.store.data_dir)
    for symbol, days in ((FIRST, (2, 3, 4, 5, 8, 9, 10)), (SECOND, (8, 9, 10))):
        raw = research.pipeline.store.write_raw(
            DataRequest(symbol, stamp(days[0]), stamp(11), timeframe="1d", provider="massive"),
            bars(symbol, [stamp(d) for d in days], [10.] * len(days)),
            quality=FetchQuality(status="reported", provider_version=HISTORY_PREFIX + master.checksum),
        )
        if request.param == "processed":
            research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(master))])
    return research, Simulator(research), request.param, path


def test_ticker_periods_use_visible_pins_and_exchange_date_through_a_rename(replay, monkeypatch):
    research, sim, layer, _ = replay
    run = sim.start(start=stamp(2).replace(hour=20), layer=layer, provider="massive")
    symbols = [FIRST, SECOND, "OLD", "OLD_2024"]
    assert sim.research(run).pipeline.ticker_periods(symbols) == {}
    run = sim.advance(run, 1, "hour")
    initial = sim.research(run).pipeline
    assert initial.ticker_periods(symbols) == {FIRST: ((day(2), day(2), "OLD"),)}
    # Midnight UTC is still the previous evening on the exchange.
    run = sim.advance(run, 51, "hour")
    assert sim.research(run).pipeline.ticker_periods(symbols) == {FIRST: ((day(2), day(4), "OLD"),)}
    run = sim.advance(run, 21, "hour")
    expected = ((day(2), day(4), "OLD"), (day(5), day(5), "NEW"))
    assert sim.research(run).pipeline.ticker_periods(symbols) == {FIRST: expected}
    run = sim.advance(run, 3, "day")
    monkeypatch.setattr(research.pipeline, "read_dataset", lambda *_: pytest.fail("Label lookup read prices"))
    view = sim.research(run).pipeline
    assert view.ticker_periods([SECOND]) == {SECOND: ((day(8), day(8), "OLD"),)}
    assert view.ticker_periods(["OLD", "OLD_2024"]) == {}
    assert initial.ticker_periods(symbols) == {FIRST: ((day(2), day(2), "OLD"),)}


def test_ticker_periods_exclude_unselected_ids_and_recheck_the_master(replay):
    _, sim, layer, path = replay
    run = sim.start(start=stamp(8).replace(hour=21), layer=layer, provider="massive", tickers=[FIRST])
    view = sim.research(run).pipeline
    assert view.ticker_periods([SECOND]) == {}
    assert view.ticker_periods([FIRST, SECOND]) == {
        FIRST: ((day(2), day(4), "OLD"), (day(5), day(8), "NEW"))
    }
    path.write_text("{}")
    with pytest.raises(DataIntegrityError, match="checksum"):
        view.ticker_periods([FIRST])


def test_archived_replay_uses_its_pins_after_live_catalog_replacement(replay):
    research, sim, layer, _ = replay
    run = sim.start(start=stamp(3).replace(hour=21), layer=layer, provider="massive", tickers=[FIRST])
    sim.finish(run)
    store = research.pipeline.store
    raw_id = next(ref.dataset_id for ref in store.active_series("raw") if ref.symbol == FIRST)
    store.replace_raw(raw_id, research.pipeline.read_dataset(raw_id), confirm=raw_id)
    archived = sim.research(sim.result(run.run_id))
    assert archived.pipeline.ticker_periods([FIRST]) == {FIRST: ((day(2), day(3), "OLD"),)}
