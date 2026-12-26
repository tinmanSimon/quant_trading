"""Batch reports use the result's pinned ticker history, independently of the editor."""

import json

from dashboard.batch_analysis.results import _report_labels
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research
from research.simulation import Simulator
from test_dashboard_batch_analysis import _finish, batch_page
from test_screen_history_master import _raw
from test_security_histories import FIRST, fixture_master, snapshot, stamp


def test_batch_display_filters_by_ticker_and_keeps_detail_key(batch_page):
    app, calls, _, research = batch_page
    _raw(research, fixture_master(), FIRST, [2, 3, 4, 5, 8, 9, 10])
    app.run()
    app.selectbox(key="batch-provider").set_value("massive").run()
    app.multiselect(key="batch-tickers").set_value([FIRST]).run()
    app.button(key="batch-analysis-add").click().run()
    app.button(key="batch-run").click().run()
    _finish(app)
    app.selectbox(key="batch-provider").set_value("yahoo").run()
    next(w for w in app.text_input if w.label == "Filter tickers").set_value("new").run()
    assert not app.exception and not app.error
    assert calls == [(FIRST, 1)]
    details = next(w for w in app.selectbox if w.label == "Ticker details")
    assert details.value == FIRST and details.options == ["OLD → NEW"]
    table = next(x.value for x in app.dataframe if "ticker" in x.value)
    assert table["ticker"].tolist() == ["OLD → NEW"]
    assert any("Saved report for OLD → NEW." in w.value for w in app.markdown)
    assert all(FIRST not in str(w.value) for w in [*app.json, *app.caption, *app.markdown])


def test_saved_batch_master_is_verified_and_simulation_names_stop_at_report_cutoff(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    raw = _raw(research, master, FIRST, [2, 3, 4, 5, 8, 9, 10])
    output = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(master))])
    manifest = dict(data_directory=str(research.pipeline.store.data_dir),
                    request=dict(tickers=[FIRST], layer="processed", provider="massive", pipeline_id=output.pipeline_id),
                    sources={FIRST: [json.loads(output.to_json())]})
    assert _report_labels(manifest, research.pipeline) == {FIRST: "OLD → NEW"}
    simulator = Simulator(research)
    run = simulator.start(start=stamp(4).replace(hour=21), layer="processed", provider="massive", tickers=[FIRST])
    earlier = dict(manifest, historic_simulation=simulator.research(run).pipeline.simulation_context,
                   sources={FIRST: [{"dataset_id": output.dataset_id}]})
    later = simulator.research(simulator.advance(run, 1, "day"))
    assert _report_labels(earlier, later.pipeline) == {FIRST: "OLD"}
    assert _report_labels(earlier, research.pipeline) == {FIRST: "Ticker unavailable"}
    master.save(research.pipeline.store.data_dir).write_bytes(b"damaged")
    assert _report_labels(manifest, research.pipeline) == {FIRST: "Ticker unavailable"}
