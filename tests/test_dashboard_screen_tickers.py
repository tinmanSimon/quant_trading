"""Screen reports show exchange names while keeping IDs for actions and comparisons."""

import csv
from io import StringIO

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.components import screen_history
from dashboard.components.screen_tickers import ScreenTickers
from dashboard.pages.market_data import _chart_csv
from data_pipeline import DataQuery
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research.simulation import Simulator
from test_dashboard_historic_simulation import _APP, _check, page, workspace
from test_dashboard_screening import _run, _select_rows, _settle, definition
from test_screen_history_master import _raw
from test_security_histories import FIRST, SECOND, day, fixture_master, snapshot, stamp


@pytest.fixture
def history_source(definition, workspace):
    master = fixture_master()
    for symbol, days in ((FIRST, [2, 3, 4, 5, 8, 9, 10]), (SECOND, [8, 9, 10])):
        raw = _raw(workspace, master, symbol, days)
        workspace.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(master))])
    definition.write_text(definition.read_text().replace("> 102", "> 10"))
    return workspace


def _open():
    app = _check(AppTest.from_string(_APP, default_timeout=20).run())
    page(app, "Screening")
    app.selectbox(key="screen-provider").set_value("massive")
    return _check(app.selectbox(key="screen-file").set_value("private_strategies/screens/simple.py").run())


def _tables(app):
    return [df.value["ticker"].tolist() for df in app.dataframe if "ticker" in df.value]


def test_reused_ticker_is_distinct_across_a_study_and_never_uses_a_future_name():
    names = ScreenTickers({FIRST: ((day(2), day(4), "OLD"),), SECOND: ((day(8), day(10), "OLD"),)})
    symbols = [FIRST, SECOND]
    assert names.labels(symbols, stamp(5)) == {FIRST: "OLD", SECOND: "Ticker unavailable (2)"}
    assert names.labels(symbols, stamp(9)) == {FIRST: "OLD (last 2024-01-04)", SECOND: "OLD"}
    assert names.labels(symbols, stamp(9), since=stamp(3)) == {
        FIRST: "OLD (from 2024-01-02)", SECOND: "OLD (from 2024-01-08)",
    }


@pytest.mark.parametrize("layer", ["raw", "processed"])
def test_report_uses_decision_ticker_and_sends_permanent_ids(history_source, layer):
    app = _open()
    if layer == "processed":
        _check(app.radio(key="screen-layer").set_value(layer).run())
        _check(app.radio(key="screen-research-mode").set_value("adjusted_price").run())
    result = _run(app)
    assert result.frame["ticker"].to_list() == [FIRST, SECOND]
    assert _tables(app) == [["NEW", "OLD"]]
    explain = app.selectbox(key="screen-manual-explain-daily")
    assert explain.options == ["NEW", "OLD"]
    _check(explain.set_value(SECOND).run())
    assert any("Rule" in df.value for df in app.dataframe)
    # A draft change must not bind the previous report to the editor's source.
    _check(app.selectbox(key="screen-provider").set_value("yahoo").run())
    assert _tables(app) == [["NEW", "OLD"]]
    _select_rows(app, "screen-manual", 0)
    _check(app.button(key="screen-manual-market").click().run())
    assert app.session_state["screen-market-tickers"] == (FIRST,)
    assert app.selectbox(key="browse-symbol").value == FIRST
    assert app.selectbox(key="browse-symbol").options == ["OLD → NEW", "OLD"]
    _check(app.checkbox(key="browse-show-original-bars").check().run())
    assert all("SID_" not in df.value.to_string() for df in app.dataframe)
    bars = next(df.value for df in app.dataframe if "close" in df.value)
    assert bars["symbol"].tolist() == ["OLD"] * 3 + ["NEW"] * 4
    pipeline = history_source.pipeline
    item, = pipeline.list_datasets(DataQuery(layer=layer, symbol=FIRST, provider="massive"))
    query = DataQuery(layer=layer, symbol=FIRST, provider="massive", timeframe="1d",
                      pipeline_id=item.pipeline_id or None)
    for revision in (None, item.dataset_id):
        data = _chart_csv(pipeline, query, revision)
        assert "SID_" not in data
        assert [row["symbol"] for row in csv.DictReader(StringIO(data))] == bars["symbol"].tolist()


def test_screen_history_uses_each_close_and_hides_ids_in_exports(history_source, monkeypatch):
    app = _open()
    exports = {}
    monkeypatch.setattr(screen_history, "_download", lambda label, frame, prefix: exports.update({label: frame}))
    app.date_input(key="screen-study-from").set_value(day(2))
    app.date_input(key="screen-study-to").set_value(day(10))
    _check(app.button(key="screen-study-run").click().run())
    _check(app.button(key="screen-study-open").click().run())
    events = exports["Export events"]
    assert events["ticker"].to_list().count("NEW") == 4
    assert "OLD → NEW" in exports["Export periods"]["ticker"].to_list()
    close = next(box for box in app.selectbox if box.label == "Completed close")
    _check(close.set_value(stamp(4).replace(hour=21)).run())
    assert _tables(app)[-1][0] == "OLD"
    assert next(box for box in app.selectbox if box.label == "Explain saved ticker").options[0] == "OLD"
    _check(app.radio(key="screen-view").set_value("Performance").run())
    app.radio(key="screen-history-sample").set_value("all")
    app.selectbox(key="screen-history-group").set_value("Screen and ticker")
    _check(next(b for b in app.button if b.label == "Calculate returns").click().run())
    assert "OLD → NEW" in _tables(app)[0]
    assert set(_tables(app)[1]) == {"OLD", "NEW"}
    assert all("SID_" not in frame.write_csv() for frame in exports.values())
    _check(app.radio(key="screen-view").set_value("History").run())
    close = next(box for box in app.selectbox if box.label == "Completed close")
    _check(close.set_value(stamp(4).replace(hour=21)).run())
    _select_rows(app, "screen-history", 0)
    _check(app.button(key="screen-history-market").click().run())
    assert app.session_state["screen-market-tickers"] == (FIRST,)


def test_active_screen_names_follow_decision_clock_across_rename(history_source):
    simulator = Simulator(history_source)
    simulator.start(start=stamp(4).replace(hour=21), layer="raw", provider="massive", tickers=[FIRST])
    app = _open()
    assert app.multiselect(key="screen-tickers").options == ["OLD"]
    _check(app.button(key="screen-activate").click().run())
    _settle(app)
    assert _tables(app) == [["OLD"]]
    simulator.advance(simulator.active(), 1, "day")
    _check(app.run())
    batch = _settle(app)
    assert _tables(app) == [["NEW"]]
    assert batch.snapshots["daily"].changes.rows() == [(FIRST, "still_matched")]
    assert app.selectbox(key="screen-active-explain-daily").options == ["NEW"]


def test_saved_decision_remains_readable_when_master_cannot_be_verified(history_source):
    app = _open()
    app.date_input(key="screen-study-from").set_value(day(2))
    app.date_input(key="screen-study-to").set_value(day(10))
    _check(app.button(key="screen-study-run").click().run())
    fixture_master().save(history_source.pipeline.store.data_dir).write_bytes(b"damaged")
    _check(app.button(key="screen-study-open").click().run())
    assert any("Ticker history could not be verified" in message.value for message in app.warning)
    assert _tables(app)[-1] == ["Ticker unavailable", "Ticker unavailable (2)"]


def test_ticker_previews_show_names_but_keep_the_exact_dataset_key(history_source):
    app = page(_check(AppTest.from_string(_APP, default_timeout=20).run()), "Delete data")
    _check(app.selectbox(key="delete-provider").set_value("massive").run())
    assert app.selectbox(key="delete-symbol").options == ["OLD", "OLD → NEW"]
    _check(app.selectbox(key="delete-symbol").set_value(FIRST).run())
    _check(app.button(key="delete-preview").click().run())
    assert app.session_state["delete-plan"].query.symbol == FIRST
    assert all("SID_" not in df.value.to_string() for df in app.dataframe)
    assert all("SID_" not in text.value for text in app.markdown)
