"""Use readable ticker names in the dashboard while retaining durable security keys."""

import pytest
from streamlit.testing.v1 import AppTest

from backtest_helpers import rising
from dashboard.pages import backtest
from data_pipeline import DataRequest, FetchQuality
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.security_master import HISTORY_PREFIX
from research.simulation import Simulator
from test_dashboard_historic_simulation import _APP, _check, page, workspace
from test_security_histories import FIRST, bars, fixture_master, snapshot, stamp


@pytest.fixture
def history_feed(workspace):
    master = fixture_master()
    master.save(workspace.pipeline.store.data_dir)
    raw = workspace.pipeline.store.write_raw(
        DataRequest(FIRST, stamp(2), stamp(11), timeframe="1d", provider="massive"),
        bars(FIRST, [stamp(n) for n in (2, 3, 4, 5, 8, 9, 10)], [10, 11, 12, 11, 10, 9, 8]),
        quality=FetchQuality(status="reported", provider_version=HISTORY_PREFIX + master.checksum),
    )
    return workspace.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(master))])


def _check_names(app):
    _check(app)
    assert all("SID_" not in str(field.options) for field in [*app.multiselect, *app.selectbox])
    assert all("SID_" not in item.value for item in [*app.caption, *app.text, *app.text_area, *app.success, *app.markdown])
    for frame in app.dataframe:
        assert "SID_" not in frame.value.to_csv()


def test_visible_simulation_tickers_follow_the_clock_and_keep_the_same_holding(workspace, history_feed):
    sim = Simulator(workspace)
    sim.start(start=stamp(4).replace(hour=21), layer="raw", provider="massive", tickers=[FIRST])
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    for title, key in (("Analysis", "batch-tickers"), ("Backtest", "backtest-tickers")):
        page(app, title)
        assert app.multiselect(key=key).options == ["OLD"]
    page(app, "Historic simulation")
    assert app.selectbox(key="simulation-symbol").options == ["OLD"]
    app.number_input(key="simulation-limit").set_value(13.)
    app.number_input(key="simulation-quantity").set_value(2.)
    _check_names(app.button(key="simulation-place").click().run())
    assert sim.active().orders[0].symbol == FIRST
    _check_names(app.button(key="simulation-advance").click().run())
    assert sim.active().positions[FIRST].quantity == 2
    assert "NEW" in app.selectbox(key="simulation-symbol").options[0]
    for archived in (False, True):
        if archived:
            _check_names(app.button(key="simulation-end").click().run())
        fills = next(frame.value for frame in app.dataframe if "Fill" in frame.value)
        orders = next(frame.value for frame in app.dataframe if "Submitted" in frame.value)
        assert orders["Ticker"].tolist() == ["OLD"]
        assert fills["Ticker"].tolist() == ["NEW"]


def test_backtest_uses_run_history_for_results_and_keeps_stored_trade_keys(workspace, history_feed, monkeypatch):
    run = workspace.backtest([FIRST], strategies=[rising()], start=stamp(4), end=stamp(11), as_of=stamp(12),
                             provider="massive", layer="processed", research_mode="adjusted_price",
                             pipeline_id=history_feed.pipeline_id)
    monkeypatch.setattr(backtest, "_test_run", run, raising=False)
    app = AppTest.from_string("from dashboard.pages.backtest import _show_result, _test_run\n"
                              "_show_result(_test_run)").run()
    _check(app.checkbox(key=f"show-manifest-{run.run_id}").check().run())
    _check_names(app)
    assert all("SID_" not in str(item.value) for item in app.json)
    assert run.manifest["tickers"] == [FIRST]
    trades = next(table.value for table in app.dataframe if "exit_ticker" in table.value)
    assert trades["entry_ticker"].tolist() == ["OLD"]
    assert trades["exit_ticker"].tolist() == ["NEW"]
    assert run.results[0].trades["symbol"].to_list() == [FIRST, FIRST]


def test_processing_preview_uses_names_and_retains_alias_search(history_feed):
    app = page(_check(AppTest.from_string(_APP, default_timeout=20).run()), "Process data")
    _check(app.selectbox(key="process-provider").set_value("massive").run())
    assert "OLD_2024 → NEW" in app.multiselect(key="process-security-tickers").options[0]
    _check(app.button(key="process-load-snapshot").click().run())
    _check_names(next(button for button in app.button if button.label == "Preview processing").click().run())
