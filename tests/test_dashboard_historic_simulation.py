"""Dashboard journeys through a simulation and back into the ordinary workspace."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import polars as pl
import pytest
from streamlit.testing.v1 import AppTest

import dashboard.app as dashboard
from dashboard.batch_analysis.state import BatchJob
from dashboard.pages import analysis
from dashboard_files import library
from data_pipeline import DataRequest
from data_pipeline.processing import ScalePrices
from research import Research
from research.analysis import BaseChartLogic, LogicRegistry, LogicResult
from research.simulation import SimulationError, Simulator


_APP = "from dashboard.app import main\nmain()"


def _check(app):
    assert not app.exception, [e.message for e in app.exception]
    assert not app.error, [e.value for e in app.error]
    return app


def page(app, name):
    _check(app.sidebar.radio(key="dashboard-page").set_value(name).run())
    return app


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    base = Research(tmp_path / "data", tmp_path / "runs")
    for symbol, provider, price in (("ABC", "yahoo", 100), ("XYZ", "yahoo", 300), ("ABC", "other", 500)):
        stamps = [datetime(2024, 1, n, tzinfo=UTC) for n in (2, 3, 4, 5, 8, 9)]
        prices = [float(price + i) for i in range(len(stamps))]
        frame = pl.DataFrame({"timestamp": stamps, "symbol": symbol, "volume": 101.,
                              **dict.fromkeys(("open", "low", "close", "high"), prices)})
        raw = base.pipeline.ingest_frame(
            DataRequest(symbol, stamps[0], stamps[-1] + timedelta(days=1), timeframe="1d", provider=provider), frame
        ).raw
        base.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: base)
    return base


def start(app, *, layer="raw"):
    page(app, "Historic simulation")
    app.radio(key="simulation-layer").set_value(layer).run()
    app.selectbox(key="simulation-provider").set_value("yahoo").run()
    app.multiselect(key="simulation-tickers").set_value(["ABC"]).run()
    app.date_input(key="simulation-start-date").set_value(date(2024, 1, 5))
    app.text_input(key="simulation-start-time").set_value("09:29:53")
    app.number_input(key="simulation-cash").set_value(12500.)
    _check(app.button(key="simulation-start").click().run())
    assert app.sidebar.radio[0].value == "Historic simulation"


def test_trade_advance_remember_reopen_and_exit(workspace):
    sim = Simulator(workspace)
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    assert "Historic simulation" in app.sidebar.radio[0].options
    start(app)
    assert all(w.disabled for w in app.sidebar.text_input)
    assert set(app.sidebar.radio[0].options) == {
        "Historic simulation", "Market data", "Analysis", "Screening", "Backtest", "Saved runs"}
    assert sim.active().start == datetime(2024, 1, 5, 14, 29, 53, tzinfo=UTC)
    assert sim.active().cash == 12500
    assert app.selectbox(key="simulation-symbol").options == ["ABC"]
    app.number_input(key="simulation-limit").set_value(104.)
    app.number_input(key="simulation-quantity").set_value(10)
    _check(app.button(key="simulation-place").click().run())
    assert sim.active().orders[0].status == "Queued"
    app.selectbox(key="simulation-step-unit").set_value("second")
    app.number_input(key="simulation-step-count").set_value(7).run()
    _check(app.button(key="simulation-advance").click().run())
    assert sim.active().orders[0].status == "Working" and sim.active().cash == 12500
    app.number_input(key="simulation-step-count").set_value(23400).run()
    _check(app.button(key="simulation-advance").click().run())
    assert sim.active().orders[0].status == "Filled"
    assert sim.active().cash == 11470
    assert app.get("plotly_chart")
    page(app, "Market data")
    page(app, "Historic simulation")
    assert app.number_input(key="simulation-step-count").value == 23400
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    assert app.selectbox(key="simulation-step-unit").value == "second"
    assert app.number_input(key="simulation-step-count").value == 23400
    app.selectbox(key="simulation-type").set_value("Sell stop-limit").run()
    app.number_input(key="simulation-stop").set_value(99.)
    app.number_input(key="simulation-limit").set_value(98.)
    _check(app.button(key="simulation-place").click().run())
    assert sim.active().orders[-1].stop == 99
    _check(app.button(key="simulation-cancel").click().run())
    assert sim.active().orders[-1].status == "Cancelled"
    _check(app.button(key="simulation-end").click().run())
    assert not sim.active()
    assert len(sim.history()) == 1
    assert "Fetch" in app.sidebar.radio[0].options
    assert not any(w.disabled for w in app.sidebar.text_input)
    assert app.get("plotly_chart")
    assert any("Total P&L" in df.value for df in app.dataframe)
    assert any("Filled" in df.value and "Price" in df.value for df in app.dataframe)


def test_sidebar_and_page_share_step_and_reject_stale_advances(workspace):
    sim = Simulator(workspace)
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    assert not any(w.key == "simulation-sidebar-advance" for w in app.sidebar.button)
    start(app)
    initial = sim.active().now
    app.selectbox(key="simulation-step-unit").set_value("second")
    _check(app.number_input(key="simulation-step-count").set_value(7).run())
    assert app.sidebar.selectbox(key="simulation-sidebar-step-unit").value == "second"
    assert app.sidebar.number_input(key="simulation-sidebar-step-count").value == 7
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert sim.active().now == initial + timedelta(seconds=7)
    assert any("09:30:00 EST" in message.value for message in app.sidebar.success)
    app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("minute")
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(12).run())
    assert app.number_input(key="simulation-step-count").value == 12
    assert app.selectbox(key="simulation-step-unit").value == "minute"
    _check(app.button(key="simulation-advance").click().run())
    assert sim.active().now == initial + timedelta(minutes=12, seconds=7)
    other = _check(AppTest.from_string(_APP, default_timeout=20).run())
    page(other, "Market data")
    assert other.sidebar.selectbox(key="simulation-sidebar-step-unit").value == "minute"
    assert other.sidebar.number_input(key="simulation-sidebar-step-count").value == 12
    _check(app.button(key="simulation-advance").click().run())
    before = sim.active()
    other.sidebar.button(key="simulation-sidebar-advance").click().run()
    assert any("another tab" in message.value for message in other.sidebar.error)
    assert other.sidebar.radio[0].value == "Market data" and sim.active() == before
    _check(app.button(key="simulation-end").click().run())
    assert not any(w.key == "simulation-sidebar-advance" for w in app.sidebar.button)


@pytest.mark.parametrize("layer, mode, price", [
    ("raw", "Active batches together", 103.), ("processed", "One exact revision", 206.),
])
def test_sidebar_advance_settles_orders_and_updates_market_window(workspace, monkeypatch, layer, mode, price):
    views = []
    exports = {}
    monkeypatch.setattr(dashboard, "render_series_chart",
                        lambda series, **kw: views.append((kw["chart_id"], series.frame["close"].to_list())))
    monkeypatch.setattr(dashboard.st, "download_button", lambda label, data, **kwargs: exports.update({label: data}))
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app, layer=layer)
    app.number_input(key="simulation-limit").set_value(price)
    _check(app.button(key="simulation-place").click().run())
    page(app, "Market data")
    _check(app.radio(key="browse-read").set_value(mode).run())
    _check(app.checkbox(key="browse-show-original-bars").check().run())
    before = views[-1]
    assert len(before[1]) == 3
    app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("second")
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(23406).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert views[-1] == before and not Simulator(workspace).active().trades
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(1).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert app.sidebar.radio[0].value == "Market data" and app.radio(key="browse-read").value == mode
    assert views[-1][0] != before[0] and views[-1][1] == [*before[1], price]
    assert next(df.value for df in app.dataframe if "close" in df.value)["close"].tolist() == views[-1][1]
    assert any("1 new fill" in message.value for message in app.sidebar.success)
    assert Simulator(workspace).active().trades[0].price == price
    csv = next(data for label, data in exports.items() if "bars in selected date range" in label)()
    assert "2024-01-05" in csv and "2024-01-08" not in csv
    # A user-selected historical window stays fixed as later sessions finish.
    end = next(w for w in app.date_input if w.key.endswith("-end"))
    _check(end.set_value(date(2024, 1, 4)).run())
    app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("day")
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(3).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert app.date_input(key=end.key).value == date(2024, 1, 4)
    assert views[-1][1] == before[1][:2]


def test_fractional_ticket_partial_fill_ledger_and_archive(workspace, monkeypatch):
    sim = Simulator(workspace)
    downloads = {}

    def capture(label, data, **kwargs):
        downloads[label] = data

    monkeypatch.setattr(dashboard.st, "download_button", capture)
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    app.number_input(key="simulation-quantity").set_value(0.05)
    app.number_input(key="simulation-limit").set_value(100.)
    app.button(key="simulation-place").click().run()
    assert any("more than $5" in message.value for message in app.error)
    assert not sim.active().orders
    app.number_input(key="simulation-quantity").set_value(101.03750001)
    app.number_input(key="simulation-limit").set_value(104.)
    _check(app.button(key="simulation-place").click().run())
    _check(app.button(key="simulation-advance").click().run())
    run = sim.active()
    assert run.positions["ABC"].quantity == 101
    assert run.orders[0].remaining == Decimal("0.03750001")
    assert "0.03750001 of 101.03750001 left" in app.selectbox(key="simulation-pending").options[0]
    orders = next(df.value for df in app.dataframe if "Filled shares" in df.value)
    assert orders["Status"][0] == "Partially filled" and orders["Filled shares"][0] == 101
    assert "0.03750001" in downloads["Download orders CSV"]()
    app.number_input(key="simulation-step-count").set_value(3).run()
    _check(app.button(key="simulation-advance").click().run())
    assert not any(w.key == "simulation-pending" for w in app.selectbox)
    _check(app.button(key="simulation-end").click().run())
    assert sim.history()[0]["fills"] == 2
    assert sim.result(run.run_id).positions["ABC"].quantity == Decimal("101.03750001")
    trades = next(df.value for df in app.dataframe if "Fill" in df.value)
    assert trades["Order"].tolist() == [1, 1] and trades["Price"].tolist() == [103., 104.]
    assert "0.03750001" in downloads["Download trades CSV"]()


def test_stale_download_and_order_callbacks_in_another_tab(workspace, monkeypatch):
    sim = Simulator(workspace)
    downloads = []

    def capture(label, data, **kwargs):
        downloads.append(data)

    monkeypatch.setattr(dashboard.st, "download_button", capture)
    old_tab = _check(AppTest.from_string(_APP, default_timeout=20).run())
    old_tab.selectbox(key="browse-provider").set_value("yahoo").run()
    old_tab.selectbox(key="browse-symbol").set_value("XYZ").run()
    outside = downloads[-1]
    assert "XYZ" in outside()
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    with pytest.raises(SimulationError, match="Refresh"):
        outside()
    page(old_tab, "Market data")
    assert old_tab.selectbox(key="browse-symbol").options == ["ABC"]
    before = downloads[-1]
    assert "2024-01-05" not in before()
    page(old_tab, "Historic simulation")
    visible = sim.active()
    _check(app.button(key="simulation-advance").click().run())
    advanced = sim.active()
    assert advanced.now > visible.now and "2024-01-05" not in before()
    old_tab.number_input(key="simulation-limit").set_value(100.)
    old_tab.button(key="simulation-place").click().run()
    assert any("another tab" in message.value for message in old_tab.error)
    assert not sim.active().orders
    _check(app.button(key="simulation-end").click().run())
    with pytest.raises(SimulationError, match="Refresh"):
        before()
    assert "XYZ" in outside()


def test_processed_selection_checked_prices_and_clock_following(workspace):
    sim = Simulator(workspace)
    raw = next(item for item in workspace.pipeline.list_datasets()
               if item.layer == "raw" and item.request.provider == "yahoo" and item.request.symbol == "ABC")
    workspace.pipeline.process(raw.dataset_id, processors=[ScalePrices(3)])
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    page(app, "Historic simulation")
    app.radio(key="simulation-layer").set_value("processed").run()
    app.selectbox(key="simulation-provider").set_value("yahoo").run()
    pipelines = app.selectbox(key="simulation-pipeline-yahoo-1d")
    assert {label.split(" · ")[0] for label in pipelines.options} == {"Scale prices × 2", "Scale prices × 3"}
    twice = next(item.pipeline_id for item in workspace.pipeline.list_datasets()
                 if item.layer == "processed" and item.request.symbol == "XYZ")
    pipelines.set_value(twice).run()
    app.checkbox(key="simulation-all").check().run()
    app.date_input(key="simulation-start-date").set_value(date(2024, 1, 4))
    app.text_input(key="simulation-start-time").set_value("21:03")
    app.button(key="simulation-start").click().run()
    assert any("including seconds" in message.value for message in app.error)
    assert not sim.active()
    app.text_input(key="simulation-start-time").set_value("16:03:00")
    _check(app.button(key="simulation-start").click().run())
    assert set(sim.active().by_symbol) == {"ABC", "XYZ"}
    assert sim.active().initial_cash == 10000
    app.number_input(key="simulation-limit").set_value(205.)
    _check(app.button(key="simulation-place").click().run())
    _check(app.selectbox(key="simulation-symbol").set_value("XYZ").run())
    assert app.number_input(key="simulation-limit").value is None
    page(app, "Market data")
    _check(app.checkbox(key="browse-show-original-bars").check().run())
    assert len(next(df.value for df in app.dataframe if "close" in df.value)) == 3
    page(app, "Historic simulation")
    _check(app.button(key="simulation-advance").click().run())
    assert not sim.active().trades
    page(app, "Market data")
    assert len(next(df.value for df in app.dataframe if "close" in df.value)) == 4
    assert sim.active().orders[0].status == "Working"


def test_saved_analysis_uses_historic_close_and_reopens_from_the_archive(workspace, monkeypatch):
    class ClosingPrice(BaseChartLogic):
        name = "closing_price"
        label = "Last price"

        def calculate(self, context, config, progress=None):
            last = context.completed_frame["close"][-1]
            return LogicResult(data={"analysis": {"text": [f"Last historic close was {last:.2f}"]}})

    registry = LogicRegistry()
    registry.register_class(ClosingPrice)
    monkeypatch.setattr(analysis, "load_registry", lambda **kwargs: registry)
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    start(app)
    sim_id = Simulator(workspace).active_id()
    page(app, "Analysis")
    app.checkbox(key="batch-all-tickers").check().run()
    app.button(key="batch-analysis-add").click().run()
    _check(app.button(key="batch-run").click().run())
    job, = [v for v in app.session_state.filtered_state.values() if isinstance(v, BatchJob)]
    job.thread.join(timeout=10)
    assert not job.running and not job.error
    _check(app.run())
    _check(app.button(key="batch-save").click().run())
    assert job.saved
    page(app, "Historic simulation")
    _check(app.button(key="simulation-end").click().run())
    _check(app.selectbox(key=f"simulation-research-{sim_id}").set_value(job.run_id).run())
    assert any("Last historic close was 102.00" in item.value for item in app.markdown)
    page(app, "Analysis")
    assert not any(w.key == "batch-saved-run" for w in app.selectbox)


@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_restrict_data_analysis_backtest_and_restore(workspace, layer):
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    app.selectbox(key="browse-provider").set_value("yahoo").run()
    app.selectbox(key="browse-symbol").set_value("XYZ").run()
    app.checkbox(key="browse-show-original-bars").check().run()
    start(app, layer=layer)
    page(app, "Market data")
    assert app.selectbox(key="browse-symbol").options == ["ABC"]
    assert app.selectbox(key="browse-provider").options == ["yahoo"]
    assert app.radio(key="browse-layer").options == [layer]
    app.checkbox(key="browse-show-original-bars").check().run()
    for mode in ("Active batches together", "One exact revision"):
        _check(app.radio(key="browse-read").set_value(mode).run())
        bars = next(df.value for df in app.dataframe if "close" in df.value)
        assert bars["close"].tolist() == ([100., 101., 102.] if layer == "raw" else [200., 202., 204.])
        metadata = next(df.value for df in app.dataframe if "last_bar_utc" in df.value)
        assert metadata["rows"].tolist() == [3]
        assert metadata["last_bar_utc"][0].startswith("2024-01-04")
    page(app, "Analysis")
    assert app.radio(key="batch-layer").value == layer
    assert app.selectbox(key="batch-provider").options == ["yahoo"]
    assert app.multiselect(key="batch-tickers").options == ["ABC"]
    assert not app.text_area
    page(app, "Backtest")
    assert app.radio(key="backtest-layer").value == layer
    assert app.selectbox(key="backtest-provider").options == ["yahoo"]
    assert app.multiselect(key="backtest-tickers").options == ["ABC"]
    library(app, "1d")
    app.date_input(key="backtest-start").set_value(date(2024, 1, 4))
    _check(app.button(key="backtest-submit").click().run())
    run = app.session_state["backtest-run"]
    assert run.manifest["as_of"] == "2024-01-05T14:29:53+00:00"
    assert run.manifest["end"] == "2024-01-05T00:00:00+00:00"
    assert run.manifest["sources"]["ABC"][0]["row_count"] == 3
    assert not workspace.list_runs()
    page(app, "Saved runs")
    assert app.selectbox(key="open-saved-run").options == [run.run_id]
    assert not app.file_uploader
    page(app, "Historic simulation")
    _check(app.button(key="simulation-end").click().run())
    selector = app.selectbox(key=f"simulation-research-{run.manifest['historic_simulation']['run_id']}")
    assert len(selector.options) == 1
    _check(selector.set_value(run.run_id).run())
    assert any(run.run_id in item.value for item in app.subheader)
    page(app, "Market data")
    assert app.selectbox(key="browse-symbol").value == "XYZ"
    assert app.checkbox(key="browse-show-original-bars").value
    assert len(next(df.value for df in app.dataframe if "close" in df.value)) == 6
    page(app, "Saved runs")
    assert app.file_uploader


def test_market_sidebar_reveals_first_bar_and_updates_clock_logic_over_weekend(workspace, monkeypatch):
    from dashboard.market_data import analysis_controls

    calls = []

    class Clock(BaseChartLogic):
        name = "market_clock"
        label = "Market clock"
        uses_cutoff = True

        def calculate(self, context, config, progress=None):
            calls.append((context.cutoff, context.completed_frame.height))
            return LogicResult()

    registry = LogicRegistry()
    registry.register_class(Clock)
    monkeypatch.setattr(analysis_controls, "discover_logics", lambda: registry)
    friday = datetime(2024, 1, 5, 14, 30, tzinfo=UTC)
    monday = friday + timedelta(days=3)
    prices = [10., 11., 12.]
    frame = pl.DataFrame({"timestamp": [friday, monday, monday + timedelta(minutes=1)],
                          "symbol": "TEST", "volume": 5.,
                          **dict.fromkeys(("open", "low", "close", "high"), prices)})
    workspace.pipeline.ingest_frame(DataRequest("TEST", friday, monday + timedelta(days=1), timeframe="1m"), frame)
    sim = Simulator(workspace)
    sim.start(start=friday + timedelta(seconds=59), layer="raw", provider="yahoo", tickers=["TEST"])
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    page(app, "Market data")
    assert any("No bars have closed yet" in info.value for info in app.info)
    _check(app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("second").run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    _check(app.button(key="chart-logic-add").click().run())
    _check(app.button(key="chart-logic-apply").click().run())
    app.sidebar.selectbox(key="simulation-sidebar-step-unit").set_value("day")
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(2).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    _check(app.sidebar.number_input(key="simulation-sidebar-step-count").set_value(1).run())
    _check(app.sidebar.button(key="simulation-sidebar-advance").click().run())
    assert calls == [(friday + timedelta(minutes=1), 1), (friday + timedelta(days=2, minutes=1), 1),
                     (monday + timedelta(minutes=1), 2)]
