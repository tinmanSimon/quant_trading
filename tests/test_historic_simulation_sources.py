"""Verify the time and selection boundaries beyond the dashboard widgets."""

import csv
from datetime import UTC, date, datetime, timedelta
from io import StringIO
import json

import polars as pl
import pytest

from backtest_helpers import rising
from dashboard.charts.cache import BoundedChartCache
from dashboard.pages.market_data import _chart_csv
from data_pipeline import DataQuery, DataRequest, DatasetNotFoundError, FetchQuality, OmittedBar
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.processing import ScalePrices
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research
from research.analysis import BaseChartLogic, LogicContext, LogicRegistry, LogicResult, LogicSpec
from research.analysis.batch import BatchRequest, BatchRunner, BatchStore
from research.analysis.scripting.context import AnalysisContext
from research.simulation import SimulationError, Simulator
from research.simulation.clock import BarClock, completed_end


def day(n, hour=0):
    return datetime(2024, 1, n, hour, tzinfo=UTC)


def save(base, *, symbol="ABC", provider="yahoo", stamps=None, tf="1d", prices=None, quality=None):
    stamps = stamps or [day(n) for n in (2, 3, 4, 5, 8, 9)]
    prices = prices or [100 + i for i in range(len(stamps))]
    frame = pl.DataFrame({"timestamp": stamps, "symbol": symbol, "volume": 10.,
                          **dict.fromkeys(("open", "high", "low", "close"), prices)})
    request = DataRequest(symbol, stamps[0], stamps[-1] + timedelta(days=1), timeframe=tf, provider=provider)
    return base.pipeline.store.write_raw(request, frame, quality=quality)


@pytest.fixture
def base(tmp_path):
    return Research(tmp_path / "data", tmp_path / "runs")


def start(base, when, layer="raw", provider="yahoo"):
    sim = Simulator(base)
    run = sim.start(start=when, layer=layer, provider=provider, tickers=["ABC"])
    return sim, run, sim.research(run).pipeline


def test_scoped_catalog_identifiers_and_full_revision_downloads(base):
    quality = FetchQuality("reported", omitted_bars=(
        OmittedBar(day(2), "repaired"), OmittedBar(day(5), "incomplete"), OmittedBar(day(9), "future")))
    raw = save(base, quality=quality)
    other_provider = save(base, provider="other")
    other_symbol = save(base, symbol="XYZ")
    later = save(base, stamps=[day(10)])
    processed = base.pipeline.process(raw.dataset_id, processors=[ScalePrices(3)])
    sim, run, view = start(base, day(5, 20))
    for outside in (other_provider, other_symbol, processed, later):
        with pytest.raises(DatasetNotFoundError):
            view.get_metadata(outside.dataset_id)
        with pytest.raises(DatasetNotFoundError):
            view.read_dataset(outside.dataset_id)
    assert not view.list_datasets(DataQuery(layer="processed"))
    assert not view.list_datasets(DataQuery(start=day(5)))
    assert view.read(DataQuery(symbol="XYZ")).is_empty()
    assert view.read(DataQuery(symbol="abc")).height == 3
    assert view.store.read(DataQuery(provider="other")).is_empty()
    assert not hasattr(view, "fetch_many") and not hasattr(view.store, "delete")
    item, = view.list_coverage(DataQuery(include_history=True))
    assert item.dataset_id == raw.dataset_id and item.row_count == 3
    assert item.last_timestamp == day(4) and item.request.end <= run.now
    assert item.created_at <= run.now
    assert [b.reason for b in item.quality.omitted_bars] == ["repaired"]
    query = DataQuery(symbol="ABC", timeframe="1d", start=day(3), end=day(12))
    assert view.scan(query, columns=["close"]).collect()["close"].to_list() == [101., 102.]
    for identifier in (None, raw.dataset_id):
        rows = list(csv.DictReader(StringIO(_chart_csv(view, query, identifier))))
        assert [float(row["close"]) for row in rows] == [101., 102.]
        loaded = BoundedChartCache().load(view, query, dataset_id=identifier, timeframe="1d", include_support=True)
        assert loaded.frame["close"].to_list() == [101., 102.]
        assert loaded.support_frame["close"].to_list() == [100.]
    # A deferred callback stays frozen even after the simulation has advanced.
    run = sim.advance(run, 1, "hour")
    assert view.read_dataset(raw.dataset_id).height == 3
    assert sim.research(run).pipeline.read_dataset(raw.dataset_id).height == 4
    assert base.pipeline.read_dataset(raw.dataset_id).height == 6


def test_all_pins_original_universe_and_revisions(base):
    raw = save(base)
    sim = Simulator(base)
    run = sim.start(start=day(5, 21), layer="raw", provider="yahoo")
    save(base, symbol="MORE")
    changed = base.pipeline.read_dataset(raw.dataset_id).with_columns(pl.col("volume") * 100)
    new = base.pipeline.store.replace_raw(raw.dataset_id, changed, confirm=raw.dataset_id)
    view = sim.research(sim.active()).pipeline
    assert [r.request.symbol for r in view.choices()] == ["ABC"]
    assert view.read(DataQuery())["volume"].to_list() == [10.] * 4
    with pytest.raises(DatasetNotFoundError):
        view.read_dataset(new.dataset_id)
    with pytest.raises(SimulationError):
        sim.place(run, symbol="MORE", side="buy", quantity=1, limit=1)
    assert base.pipeline.read_dataset(new.dataset_id)["volume"][0] == 1000


def test_early_close_dst_and_truncated_hour_are_real_instants(base):
    label = datetime(2024, 7, 3, tzinfo=UTC)
    opened, closed = label + timedelta(hours=13, minutes=30), label + timedelta(hours=17)
    raw = save(base, stamps=[label])
    sim, run, view = start(base, opened - timedelta(seconds=1))
    assert not view.list_datasets()
    run = sim.place(run, side="buy", symbol="ABC", limit=105, quantity=1)
    run = sim.advance(run, 1, "second")
    assert run.orders[0].placed_at == opened and not run.trades
    assert not sim.research(run).pipeline.list_datasets()
    run = sim.advance(run, 12599, "second")
    assert not run.trades and not sim.research(run).pipeline.list_datasets()
    run = sim.advance(run, 1, "second")
    assert run.now == closed
    assert run.trades[0].filled_at == closed and run.trades[0].price == 100
    assert sim.research(run).pipeline.get_metadata(raw.dataset_id).last_timestamp == label
    last = opened + timedelta(hours=3)
    assert BarClock("1h").bounds(last) == (last, closed)
    assert completed_end(closed - timedelta(seconds=1), ["1h"]) == last
    assert completed_end(closed, ["1h", "1d"]) == closed
    data = sim.research(run).pipeline.read_dataset(raw.dataset_id)
    context = LogicContext(data, "1d", "ABC", closed, completed_at_source=True)
    assert AnalysisContext.from_logic(context).at(0).cutoff == closed


@pytest.mark.parametrize("timeframe,end", [("1wk", day(8, 5)), ("1mo", datetime(2024, 2, 1, 5, tzinfo=UTC))])
def test_holiday_label_waits_for_first_session_open_and_full_calendar_period(base, timeframe, end):
    save(base, stamps=[day(1)], tf=timeframe)
    opened = day(2, 14) + timedelta(minutes=30)
    sim, run, _ = start(base, opened - timedelta(seconds=1))
    run = sim.place(run, symbol="ABC", quantity=1, side="buy", limit=101)
    run = sim.advance(run, 1, "second")
    assert run.orders[0].placed_at == opened and not run.trades
    run = sim.advance(run, int((end - opened).total_seconds()) - 1, "second")
    assert not run.trades and not sim.research(run).pipeline.choices()
    run = sim.advance(run, 1, "second")
    assert run.trades[0].filled_at == end and run.trades[0].price == 100
    assert len(sim.research(run).pipeline.choices()) == 1


class CountBars(BaseChartLogic):
    name = "test_simulation_bars"

    def calculate(self, context, config, progress=None):
        return LogicResult(tables=[{"name": "Counts", "rows": [{
            "rows": context.frame.height, "completed": context.completed_frame.height,
            "last": context.frame["close"][-1], "support": context.support_frame.height,
        }]}])


def test_batch_preparation_pins_without_reading_prices_and_cannot_switch_clocks(base, monkeypatch):
    source = save(base)
    sim, run, view = start(base, day(5, 21))
    registry = LogicRegistry()
    registry.register_class(CountBars)
    store = BatchStore(sim.research(run).runs_dir / "analysis")
    runner = BatchRunner(view, registry, store)
    reads = []
    original = base.pipeline.read_dataset

    def read(identifier):
        reads.append(identifier)
        return original(identifier)

    monkeypatch.setattr(base.pipeline, "read_dataset", read)
    specs = [LogicSpec("n", CountBars.name, CountBars.version, {})]
    request = BatchRequest(("ABC",), start=day(4), strict_validation=True)
    manifest = runner.create(request, specs)
    assert reads == []
    assert manifest["historic_simulation"]["cutoff"] == run.now.isoformat()
    later = sim.research(sim.advance(run, 4, "day"))
    for pipeline in (base.pipeline, later.pipeline):
        with pytest.raises(ValueError, match="same simulation"):
            BatchRunner(pipeline, registry, store).run(manifest["run_id"])
    result = runner.run(manifest["run_id"])
    assert result["counts"]["completed"] == 1, result["tickers"]
    assert reads == [source.dataset_id]
    assert store.load_ticker(manifest["run_id"], "ABC")["results"]["n"]["tables"][0]["rows"][0]["last"] == 103


def test_quote_reads_only_once_and_skips_future_revisions(base, monkeypatch):
    source = save(base)
    save(base, stamps=[day(10)])
    _, _, view = start(base, day(5, 21))
    reads = []
    original = base.pipeline.read_dataset

    def read(identifier):
        reads.append(identifier)
        return original(identifier)

    monkeypatch.setattr(base.pipeline, "read_dataset", read)
    assert view.read(DataQuery(provider="yahoo", symbol="abc"), columns=["close"]).height == 4
    assert reads == [source.dataset_id]


@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_strict_batch_preflight_and_backtest_filter_inputs_and_parent_evidence(base, layer):
    first = save(base, stamps=[day(2), day(3), day(4), day(5)])
    later = save(base, stamps=[day(8), day(9)])
    output = base.pipeline.process([first.dataset_id, later.dataset_id], processors=[ScalePrices(2)])
    sim, run, view = start(base, day(5, 21), layer)
    research = sim.research(run)
    registry = LogicRegistry()
    registry.register_class(CountBars)
    runner = BatchRunner(view, registry, BatchStore(research.runs_dir / "analysis"))
    options = dict(start=day(4), end=run.now, layer=layer, timeframe="1d",
                   pipeline_id=output.pipeline_id if layer == "processed" else None)
    specs = [LogicSpec("n", CountBars.name, CountBars.version, {})]
    request = BatchRequest(("ABC",), **options, strict_validation=True)
    manifest = runner.execute(request, specs)
    assert manifest["counts"]["completed"] == 1, manifest["tickers"]
    assert manifest["request"]["as_of"] == run.now.isoformat()
    report = runner.store.load_ticker(manifest["run_id"], "ABC")
    row, = report["results"]["n"]["tables"][0]["rows"]
    assert row == {"rows": 2, "completed": 2, "last": 206 if layer == "processed" else 103, "support": 2}
    assert later.dataset_id not in json.dumps(manifest)
    if layer == "processed":
        with pytest.raises(DatasetNotFoundError):
            view.read_dataset(first.dataset_id)
        assert view.get_metadata(output.dataset_id).parent_ids == (first.dataset_id,)
        assert report["data_integrity"]["validation"]["raw_parent_dataset_ids"] == [first.dataset_id]
    assert research.preflight(["ABC"], strategies=[rising()], **options).ok
    saved = research.backtest(["ABC"], strategies=[rising()], **options)
    assert saved.manifest["as_of"] == run.now.isoformat()
    assert saved.manifest["historic_simulation"]["run_id"] == run.run_id
    assert later.dataset_id not in json.dumps(saved.manifest)
    assert saved.results[0].equity["valuation_time"].max() <= run.now
    assert len(research.list_runs()) == 1 and not base.list_runs()
    for changes in ({"provider": "outside"}, {"end": day(10)}, {"as_of": day(10)}):
        with pytest.raises(SimulationError):
            research.backtest(["ABC"], strategies=[rising()], **(options | changes))
        with pytest.raises((SimulationError, ValueError)):
            runner.create(BatchRequest(("ABC",), **(options | changes)), specs)
    with pytest.raises(SimulationError):
        research.preflight(["XYZ"], strategies=[rising()], skip_problematic_tickers=True, **options)
    with pytest.raises(SimulationError):
        runner.create(BatchRequest(("ABC", "XYZ"), **options), specs)
    with pytest.raises(SimulationError):
        research.import_run("outside.zip")
    replacement = sim.start(start=day(6), layer=layer, provider="yahoo")
    assert not sim.research(replacement).list_runs()


def test_future_adjustments_are_removed_and_recipe_never_discloses_events(base):
    raw = save(base, prices=[100, 102, 104, 106, 53, 54], provider="verified-import")
    snapshot = ActionSnapshot(
        "test", date(2024, 1, 31), day(31),
        (ActionCoverage("ABC", date(2024, 1, 1), date(2024, 1, 31), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("future-split", "ABC", "forward_split", day(8, 5), share_ratio=2., security_id="A"),
         CorporateAction("future-dividend", "ABC", "cash_dividend", day(10, 5),
                         price_factor=0.98, security_id="A")))
    output = base.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    sim, run, view = start(base, day(5, 21), "processed", "verified-import")
    item = view.get_metadata(output.dataset_id)
    assert "future-split" not in item.processors_json and "2024-01-31" not in item.adjustment_json
    prices = view.read_dataset(output.dataset_id)
    assert prices["close"].to_list() == pytest.approx([100, 102, 104, 106])
    assert prices["volume"].to_list() == [10.] * 4
    base_prices = base.pipeline.read_dataset(output.dataset_id)
    assert base_prices["close"][0] == 49.
    saved = sim.research(run).backtest(
        ["ABC"], strategies=[rising()], start=day(4), end=run.now, timeframe="1d", layer="processed",
        research_mode="adjusted_price", pipeline_id=output.pipeline_id, provider="verified-import")
    text = json.dumps(saved.manifest)
    assert "future-dividend" not in text and "future-split" not in text and "2024-01-31" not in text
    assert saved.results[0].trades["price"][0] == pytest.approx(104.)
    run = sim.place(run, side="buy", symbol="ABC", quantity=1, limit=107)
    run = sim.advance(run, 4, "day")
    assert float(run.trades[0].price) == pytest.approx(106.)
    assert float(run.equity) == pytest.approx(10002)
    after = sim.research(run).pipeline.read_dataset(output.dataset_id)
    assert after.head(4).equals(prices)
    assert after["close"][-1] == pytest.approx(108.)
    assert base.pipeline.read_dataset(output.dataset_id).equals(base_prices)

    # A new run at the same clock starts after the split. It must not
    # inherit the earlier run's pre-split units for these same files.
    _, _, later = start(base, run.now, "processed", "verified-import")
    restarted = later.read_dataset(output.dataset_id)
    assert restarted["close"][-1] == pytest.approx(54.)
    assert restarted["volume"][0] == pytest.approx(20.)


def test_future_price_factor_cannot_turn_an_exact_limit_touch_into_a_miss(base):
    raw = save(base, stamps=[day(4), day(5)], prices=[106., 106.], provider="verified-import")
    snapshot = ActionSnapshot(
        "test", date(2024, 1, 31), day(31),
        (ActionCoverage("ABC", date(2024, 1, 1), date(2024, 1, 31), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("later", "ABC", "cash_dividend", day(10, 5), price_factor=.90003, security_id="A"),))
    output = base.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    sim, run, view = start(base, day(4, 21), "processed", "verified-import")
    assert view.read_dataset(output.dataset_id)["close"][0] == 106.
    run = sim.place(run, symbol="ABC", quantity=1, side="buy", limit=106)
    run = sim.advance(run, 18, "hour")
    assert run.orders[0].placed_at == day(5, 14) + timedelta(minutes=30) and not run.trades
    run = sim.advance(run, 6, "hour")
    assert run.trades[0].price == 106 and run.cash == 9894
