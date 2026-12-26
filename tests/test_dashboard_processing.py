"""Exercise preview, persistence, output routing and immutable processing through the UI."""
from datetime import UTC, date, datetime
import json
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from streamlit.testing.v1 import AppTest

from data_pipeline import DataQuery, DataRequest
from research import Research


def daily_frame(symbol):
    days = (2, 3, 4, 5, 8, 9)
    return pl.DataFrame({
        "timestamp": [datetime(2024, 1, day, tzinfo=UTC) for day in days], "symbol": [symbol] * len(days),
        **{column: [base + i for i in range(len(days))]
           for column, base in [("open", 100.), ("high", 102.), ("low", 99.), ("close", 101.)]},
        "volume": [1000.] * len(days),
    })


def setup(monkeypatch, tmp_path):
    import dashboard.app as dashboard
    research = Research(tmp_path / "data", tmp_path / "runs")
    raw = research.pipeline.ingest_frame(DataRequest(symbol="AAPL", provider="yahoo", timeframe="1d",
        start=datetime(2024, 1, 2, tzinfo=UTC), end=datetime(2024, 1, 10, tzinfo=UTC)), daily_frame("AAPL"))
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    app.sidebar.radio[0].set_value("Process data").run()
    assert not app.exception and not app.error
    return research, raw.raw, app


def button(app, label):
    return next(item for item in app.button if item.label == label)


def add_scaling(app, factor):
    app.selectbox(key="process-add").set_value(("scale_prices", "1")).run()
    button(app, "Add processor").click().run()
    next(item for item in app.number_input if item.label == "Scaling factor").set_value(factor).run()
    assert not app.exception and not app.error


def test_processing_progress_rate_eta_and_stop_button():
    app = AppTest.from_string("""
import streamlit as st
from dashboard.processing_progress import ProcessingProgressDisplay
panel = ProcessingProgressDisplay(st, "test", "recipe", 10, preview=False)
panel(dict(total=10, completed=5, elapsed_seconds=30, tickers_per_minute=10,
           eta_seconds=30, saved=2, skipped=2, failed=1, previewed=0, ticker="MSFT"))
if panel.should_stop():
    panel.finish(stopped=True)
""").run()
    assert not app.exception
    assert "5 / 10 tickers complete (50.0%)" in app.get("progress")[0].text
    assert [metric.value for metric in app.metric] == ["10.0", "30s", "30s"]
    assert "2 saved · 2 already processed · 1 failed" in app.caption[0].value
    assert "Estimated finish" in app.caption[0].value and "MSFT" in app.caption[0].value
    button(app, "Stop processing").click().run()
    assert not app.exception and any("stopped" in item.value for item in app.warning)
    assert not any(b.label == "Stop processing" for b in app.button)


def test_toolbar_stop_between_writes_and_retry_preserves_pinned_recipe(monkeypatch, tmp_path):
    from dataclasses import replace
    from streamlit.runtime.scriptrunner import get_script_run_ctx
    from dashboard.processing_progress import ProcessingProgressDisplay

    research, raw, app = setup(monkeypatch, tmp_path)
    research.pipeline.ingest_frame(replace(raw.request, symbol="MSFT"), daily_frame("MSFT"))
    add_scaling(app, 2.)
    app.checkbox(key="process-all-tickers").check().run()
    render = ProcessingProgressDisplay.__call__

    def interrupt(panel, event):
        render(panel, event)
        if event["completed"] == 1:
            # Simulate the toolbar sending Stop before the next progress redraw.
            get_script_run_ctx().script_requests.request_stop()

    monkeypatch.setattr(ProcessingProgressDisplay, "__call__", interrupt)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    first, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    reports = list((research.pipeline.store.data_dir / "processing_reports").glob("*.json"))
    partial, = [json.loads(path.read_text()) for path in reports]
    assert partial["stopped"] and len(partial["results"]) == 1
    monkeypatch.setattr(ProcessingProgressDisplay, "__call__", render)
    app.run()
    assert any("interrupted" in text.value and "1 of 2" in text.value for text in app.warning)
    assert any(first.pipeline_id[:12] in o for o in app.selectbox(key="process-recipe").options)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    assert any("1 saved · 1 already processed · 0 failed" in item.value for item in app.caption)
    assert not any(b.label == "Stop processing" for b in app.button)
    outputs = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert len(outputs) == 2 and first in outputs
    assert {output.pipeline_id for output in outputs} == {first.pipeline_id}


def setup_mixed_batches(monkeypatch, tmp_path):
    from dataclasses import replace

    research, aapl, app = setup(monkeypatch, tmp_path)
    ingest = research.pipeline.ingest_frame
    msft = replace(aapl.request, symbol="MSFT")
    split = datetime(2024, 1, 5, tzinfo=UTC)
    first = ingest(replace(msft, end=split), daily_frame("MSFT").head(3)).raw
    second = ingest(replace(msft, start=split), daily_frame("MSFT").tail(3)).raw
    ingest(replace(msft, symbol="NVDA", provider="massive"), daily_frame("NVDA"))
    ingest(replace(msft, symbol="AMD", timeframe="15m"), daily_frame("AMD"))
    add_scaling(app, 2.)
    return research, aapl, first, second, app


def test_select_all_processes_only_matching_batches_and_restores_manual_selection(monkeypatch, tmp_path):
    research, aapl, first, second, app = setup_mixed_batches(monkeypatch, tmp_path)
    app.multiselect(key="process-tickers").set_value(["MSFT"]).run()
    batches = next(field for field in app.multiselect if field.label == "Raw batches")
    batches.set_value([second.dataset_id]).run()

    app.checkbox(key="process-all-tickers").check().run()
    assert not app.exception and not app.error
    assert not any(field.label in {"Tickers to process", "Raw batches"} for field in app.multiselect)
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    outputs = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert {item.request.symbol: set(item.parent_ids) for item in outputs} == {
        "AAPL": {aapl.dataset_id}, "MSFT": {first.dataset_id, second.dataset_id},
    }

    app.checkbox(key="process-all-tickers").uncheck().run()
    assert app.multiselect(key="process-tickers").value == ["MSFT"]
    assert next(field for field in app.multiselect if field.label == "Raw batches").value == [second.dataset_id]


def test_pasted_tickers_save_only_matches_and_preserve_manual_selection(monkeypatch, tmp_path):
    research, _, first, second, app = setup_mixed_batches(monkeypatch, tmp_path)
    app.checkbox(key="process-paste-tickers").check().run()
    assert button(app, "Preview processing").disabled
    app.text_area(key="process-ticker-list").set_value("NVDA, AMD").run()
    assert button(app, "Process and save").disabled
    text = " msft, NVDA,\nMSFT  AMD, ,"
    app.text_area(key="process-ticker-list").set_value(text).run()
    assert any("1 of 3 unique tickers selected · 2 active raw batches" in c.value for c in app.caption)
    assert any("Skipping 2 tickers" in w.value for w in app.warning)
    assert any(block.value == "NVDA, AMD" for block in app.code)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert output.request.symbol == "MSFT" and set(output.parent_ids) == {first.dataset_id, second.dataset_id}

    app.checkbox(key="process-all-tickers").check().run()
    assert not any(field.key == "process-ticker-list" for field in app.text_area)
    app.checkbox(key="process-all-tickers").uncheck().run()
    assert app.text_area(key="process-ticker-list").value == text
    app.checkbox(key="process-paste-tickers").uncheck().run()
    assert app.multiselect(key="process-tickers").value == ["AAPL"]


def test_paste_500_of_5000_tickers_previews_in_list_order(monkeypatch, tmp_path):
    from dataclasses import replace

    research, raw, app = setup(monkeypatch, tmp_path)
    add_scaling(app, 2.)
    batches = [replace(raw, dataset_id=f"{i:032x}", request=replace(raw.request, symbol=f"T{i:04d}"))
               for i in range(5000)]
    monkeypatch.setattr(research.pipeline, "list_datasets", lambda query: batches)
    calls = []

    def preview(groups, *, preview, **kwargs):
        assert preview
        calls.append(list(groups.items()))
        return {"other_events": [], "results": []}

    monkeypatch.setattr(research.pipeline, "process_many", preview)
    app.checkbox(key="process-paste-tickers").check().run()
    subset = batches[::-10]
    app.text_area(key="process-ticker-list").set_value(",".join(item.request.symbol for item in subset)).run()
    assert not calls and not app.multiselect
    assert any("500 of 500 unique tickers selected" in c.value for c in app.caption)
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert calls == [[(item.request.symbol, [item.dataset_id]) for item in subset]]


def massive_setup(monkeypatch, tmp_path):
    import dashboard.app as dashboard
    from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
    from data_pipeline.corporate_actions.providers import MassiveActionProvider

    calls = []

    def fetch(self, tickers, start, reference_date, **kwargs):
        calls.append((list(tickers), start, reference_date))
        zone = ZoneInfo("America/New_York")
        return ActionSnapshot("massive", reference_date, datetime.now(UTC), (
            ActionCoverage("AAPL", start, reference_date, source_basis="unadjusted", security_id="massive:AAPL",
                           other_events_status="unknown"),
        ), (
            CorporateAction("split", "AAPL", "forward_split", datetime(2024, 1, 3, tzinfo=zone),
                            security_id="massive:AAPL", share_ratio=2, price_factor=.5),
            CorporateAction("cash", "AAPL", "cash_dividend", datetime(2024, 1, 4, tzinfo=zone),
                            security_id="massive:AAPL", price_factor=.98, cash_amount=2),
        ))

    research = Research(tmp_path / "data", tmp_path / "runs")
    raw = research.pipeline.ingest_frame(DataRequest(symbol="AAPL", provider="massive", timeframe="1d",
        start=datetime(2024, 1, 2, tzinfo=UTC), end=datetime(2024, 1, 10, tzinfo=UTC)), daily_frame("AAPL")).raw
    monkeypatch.setattr(MassiveActionProvider, "fetch", fetch)
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    app.sidebar.radio[0].set_value("Process data").run()
    assert not app.exception and not app.error and not calls
    return research, raw, app, calls


def test_local_security_names_require_a_pinned_snapshot(monkeypatch, tmp_path):
    from dataclasses import replace
    from data_pipeline.exceptions import ProcessingError
    from data_pipeline.massive_identities import LOCAL_IDENTITY_PREFIX

    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    name = "AAPL_2024"
    local = research.pipeline.store.write_raw(
        replace(raw.request, symbol=name), daily_frame(name),
        quality=replace(raw.quality, provider_version=LOCAL_IDENTITY_PREFIX + raw.dataset_id))
    app.checkbox(key="process-all-tickers").check().run()
    assert not app.exception
    assert button(app, "Process and save").disabled
    assert any("local security names" in box.value for box in app.info)
    with pytest.raises(ProcessingError, match="local security name"):
        research.pipeline.process_many({name: [local.dataset_id]}, processors=(), adjust_corporate_actions=True)
    app.checkbox(key="process-separate-identities").uncheck().run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert [symbols for symbols, *_ in calls] == [["AAPL"]]
    app.checkbox(key="process-separate-identities").check().run()
    app.selectbox(key="process-add").set_value(("adjust_corporate_actions", "1")).run()
    button(app, "Add processor").click().run()
    assert not app.exception
    assert button(app, "Fetch corporate actions from Massive").disabled
    assert button(app, "Refresh Massive actions").disabled
    assert len(calls) == 1


def test_pasted_massive_symbols_preserve_case_and_warn_before_fetch(monkeypatch, tmp_path):
    from dataclasses import replace

    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    for symbol in ("GEW", "GEw"):
        research.pipeline.ingest_frame(replace(raw.request, symbol=symbol), daily_frame(symbol))
    app.checkbox(key="process-paste-tickers").check().run()
    app.text_area(key="process-ticker-list").set_value(" GEw, GEw, gew ").run()
    assert not calls and not app.exception
    assert any("requires uppercase symbols" in w.value for w in app.warning)
    assert {block.value for block in app.code} == {"gew", "GEw"}
    app.checkbox(key="process-auto-adjust").uncheck().run()
    add_scaling(app, 2.)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error and not calls
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert output.request.symbol == "GEw"


def test_massive_default_adjustments_pin_preview_and_preserve_raw(monkeypatch, tmp_path):
    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    path = research.pipeline.store.data_dir / raw.relative_path
    original = path.read_bytes()
    assert app.checkbox(key="process-auto-adjust").value
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert calls == [(["AAPL"], date(2024, 1, 2), date(2024, 1, 9))]
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    tables = [t.value for t in app.dataframe if "close" in t.value.columns]
    assert tables[1]["open"].iloc[0] == 49.
    assert tables[1]["volume"].iloc[0] == 2000.
    add_scaling(app, 2.)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert [s["name"] for s in json.loads(output.processors_json)] == ["adjust_corporate_actions", "scale_prices"]
    assert research.pipeline.read_dataset(output.dataset_id)["open"][0] == 98.
    app.run()
    button(app, "Load saved pipeline").click().run()
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    assert any("Already processed" in result.value for result in app.success)
    assert len(calls) == 1
    assert path.read_bytes() == original


def test_massive_opt_out_and_saved_unadjusted_recipe(monkeypatch, tmp_path):
    research, _, app, calls = massive_setup(monkeypatch, tmp_path)
    app.checkbox(key="process-auto-adjust").uncheck().run()
    assert button(app, "Process and save").disabled
    add_scaling(app, 2.)
    button(app, "Save pipeline recipe").click().run()
    app.checkbox(key="process-auto-adjust").check().run()
    button(app, "Load saved pipeline").click().run()
    assert not app.checkbox(key="process-auto-adjust").value
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error and not calls
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert not output.adjustment_json


def test_massive_manual_snapshot_uses_daily_session_dates(monkeypatch, tmp_path):
    _, _, app, calls = massive_setup(monkeypatch, tmp_path)
    app.selectbox(key="process-add").set_value(("adjust_corporate_actions", "1")).run()
    button(app, "Add processor").click().run()
    assert not calls and button(app, "Process and save").disabled
    button(app, "Fetch corporate actions from Massive").click().run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert calls == [(["AAPL"], date(2024, 1, 2), date(2024, 1, 9))]


def test_large_partial_massive_save_reuses_recipe_and_keeps_json_out_of_default_widgets(monkeypatch, tmp_path):
    from dataclasses import replace
    from data_pipeline.corporate_actions.providers import MassiveActionProvider

    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    research.pipeline.ingest_frame(replace(raw.request, symbol="MSFT"), daily_frame("MSFT"))
    fetch = MassiveActionProvider.fetch

    def partial(*args, **kwargs):
        snapshot = fetch(*args, **kwargs)
        good = replace(snapshot.coverage[0], details="x" * 510_000)
        failed = replace(good, symbol="MSFT", status="error", details="Dividends unavailable")
        return replace(snapshot, coverage=(good, failed))

    monkeypatch.setattr(MassiveActionProvider, "fetch", partial)
    app.checkbox(key="process-all-tickers").check().run()
    button(app, "Process and save").click().run()
    assert not app.exception and any("Dividends unavailable" in item.value for item in app.error)
    assert not app.json
    button(app, "Process and save").click().run()
    assert not app.exception and len(calls) == 1
    assert any("1 already processed · 1 failed" in item.value for item in app.caption)
    button(app, "Load saved pipeline").click().run()
    assert not app.exception and not app.text_area
    next(c for c in app.checkbox if c.label == "Edit large corporate-action snapshot").check().run()
    assert not app.exception and len(app.text_area[0].value) > 500_000


@pytest.mark.parametrize("manual", [False, True])
def test_massive_worker_controls_progress_and_refresh(monkeypatch, tmp_path, manual):
    from data_pipeline.corporate_actions.cache import MassiveActionCache
    from data_pipeline.corporate_actions.providers import MassiveActionProvider

    research, _, app, calls = massive_setup(monkeypatch, tmp_path)
    original = MassiveActionProvider.fetch
    options = []

    def fetch(*args, **kwargs):
        options.append((kwargs["workers"], kwargs["refresh"], kwargs["cache"].path))
        kwargs["progress"](dict(total=1, completed=1, workers=1, cached=0, failed=0, ticker="AAPL",
                                elapsed_seconds=2., requests_completed=2, downloaded_bytes=4096,
                                bytes_per_second=2048, tickers_per_minute=30., eta_seconds=0))
        return original(*args, **kwargs)

    monkeypatch.setattr(MassiveActionProvider, "fetch", fetch)
    if manual:
        app.selectbox(key="process-add").set_value(("adjust_corporate_actions", "1")).run()
        button(app, "Add processor").click().run()
    workers = next(item for item in app.number_input if item.label == "Corporate-action workers")
    assert (workers.min, workers.value, workers.max) == (1, 8, 32)
    workers.set_value(3).run()
    assert not calls
    button(app, "Fetch corporate actions from Massive" if manual else "Preview processing").click().run()
    assert not app.exception and not app.error
    cache = MassiveActionCache(research.pipeline.store.data_dir)
    assert options == [(3, False, cache.path)]
    assert "1 / 1 ticker complete" in app.get("progress")[0].text
    assert any("1 worker · 0 cached · 0 failed" in item.value for item in app.caption)
    assert any(item.value == "2.0 KiB/s" for item in app.metric)
    app.run()
    if manual:
        # Older snapshots are imported only on request, without a new download.
        assert not cache.path.exists()
        button(app, "Reuse this snapshot for other bar sizes").click().run()
        assert "AAPL" in cache.lookup({"AAPL": date(2024, 1, 2)}, date(2024, 1, 9), "unadjusted")
    assert len(calls) == 1
    button(app, "Refresh Massive actions").click().run()
    assert not app.exception and not app.error
    assert options == [(3, False, cache.path), (3, True, cache.path)]


def test_massive_action_progress_reports_downloads_and_fully_cached_batches():
    app = AppTest.from_string("""
import streamlit as st
from dashboard.fetch_progress import FetchProgressDisplay
FetchProgressDisplay(st).corporate_actions(st.session_state.event)
""")
    app.session_state.event = dict(total=5, completed=4, workers=3, cached=2, failed=1, ticker="MSFT",
                                   elapsed_seconds=60., requests_completed=4, downloaded_bytes=61440,
                                   bytes_per_second=1024, tickers_per_minute=2., eta_seconds=30)
    app.run()
    assert not app.exception
    assert "4 / 5 tickers complete" in app.get("progress")[0].text
    assert "3 workers · 2 cached · 1 failed" in app.caption[0].value
    assert "Estimated finish" in app.caption[0].value and "MSFT" in app.text[0].value
    assert [metric.value for metric in app.metric] == ["1.0 KiB/s", "2.0", "1m 00s", "30s"]
    app.session_state.event = dict(total=5, completed=5, workers=0, cached=5, failed=0, ticker=None)
    app.run()
    assert not app.exception and not app.text
    assert "5 cached" in app.caption[0].value and "Estimated finish" not in app.caption[0].value
    assert app.metric[3].value == "0s"


def test_manual_fetch_checkpoints_feed_automatic_preview_and_retry_failed_ticker(monkeypatch, tmp_path):
    from dataclasses import replace
    from data_pipeline.corporate_actions.providers import MassiveActionProvider
    from data_pipeline.exceptions import ProviderError
    from data_pipeline.providers.massive import MassiveREST

    fetch = MassiveActionProvider.fetch
    research, raw, app, _ = massive_setup(monkeypatch, tmp_path)
    monkeypatch.setattr(MassiveActionProvider, "fetch", fetch)
    research.pipeline.ingest_frame(replace(raw.request, symbol="MSFT"), daily_frame("MSFT"))
    calls = []

    def page(client, session, url, params, headers):
        symbol = params["ticker"]
        calls.append(symbol)
        if symbol == "MSFT" and url.endswith("/dividends") and calls.count("MSFT") == 2:
            raise ProviderError("Dividends unavailable")
        return {"status": "OK", "results": []}

    monkeypatch.setenv("MASSIVE_API_KEY", "mock-key")
    monkeypatch.setattr(MassiveREST, "_get_page", page)
    app.checkbox(key="process-all-tickers").check().run()
    app.selectbox(key="process-add").set_value(("adjust_corporate_actions", "1")).run()
    button(app, "Add processor").click().run()
    button(app, "Fetch corporate actions from Massive").click().run()
    assert sorted(calls) == ["AAPL", "AAPL", "MSFT", "MSFT"]
    assert any("1 failed" in item.value for item in app.caption)
    button(app, "Remove").click().run()
    app.checkbox(key="process-auto-adjust").check().run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert calls[4:] == ["MSFT", "MSFT"]
    assert any("1 cached · 0 failed" in item.value for item in app.caption)


def test_select_all_large_catalog_updates_manual_action_selection(monkeypatch, tmp_path):
    from dataclasses import replace

    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    app.selectbox(key="process-add").set_value(("adjust_corporate_actions", "1")).run()
    button(app, "Add processor").click().run()
    button(app, "Fetch corporate actions from Massive").click().run()

    # Simulate the full catalog without downloading data or creating thousands of files.
    batches = [raw] + [
        replace(raw, dataset_id=f"{i:032x}", request=replace(raw.request, symbol=f"T{i:04d}"))
        for i in range(5332)
    ]
    monkeypatch.setattr(research.pipeline, "list_datasets", lambda query: batches if query.layer == "raw" else [])
    app.checkbox(key="process-all-tickers").check().run()
    assert not app.exception and not app.error
    assert len(calls) == 1
    assert any("5,333 tickers selected" in c.value for c in app.caption)
    assert any("missing 5,332" in w.value for w in app.warning)
    button(app, "Fetch corporate actions from Massive").click().run()
    assert not app.exception and not app.error
    assert calls[-1][0] == [item.request.symbol for item in batches]

    batches.pop()
    app.run()
    assert any("5,332 tickers selected" in c.value for c in app.caption)
    assert len(calls) == 2


def test_large_selection_previews_every_ticker_but_displays_one_pair(monkeypatch, tmp_path):
    from dataclasses import replace

    research, raw, app = setup(monkeypatch, tmp_path)
    add_scaling(app, 2.)
    batches = [replace(raw, dataset_id=f"{i:032x}", request=replace(raw.request, symbol=f"T{i:04d}"))
               for i in range(5333)]
    monkeypatch.setattr(research.pipeline, "list_datasets", lambda query: batches)
    calls = []

    def preview(groups, *, preview, **kwargs):
        assert preview
        calls.append(groups)
        frame = daily_frame("AAPL")
        return {"other_events": [], "results": [
            dict(symbol=symbol, status="Preview", input_rows=6, output_rows=6,
                 warnings=["split continuity warning"] if symbol == "T0002" else [],
                 input_timeframe="1d", output_timeframe="1d", before=frame, after=frame)
            for symbol in groups
        ]}

    monkeypatch.setattr(research.pipeline, "process_many", preview)
    app.checkbox(key="process-all-tickers").check().run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert len(app.dataframe) == 3 and len(app.dataframe[0].value) == len(batches)
    app.selectbox(key="process-preview-ticker").set_value("T5332").run()
    assert any("T5332" in line.value for line in app.markdown)
    app.checkbox(key="process-warnings-only-True").check().run()
    assert not app.exception and app.dataframe[0].value["Ticker"].tolist() == ["T0002"]
    assert app.selectbox(key="process-preview-ticker").value == "T0002"
    assert any("split continuity warning" in item.value for item in app.warning)
    app.checkbox(key="process-warnings-only-True").uncheck().run()
    assert not app.exception and len(app.dataframe[0].value) == len(batches)
    assert calls == [{item.request.symbol: [item.dataset_id] for item in batches}]


def test_massive_failed_actions_do_not_save_a_recipe_or_fall_back_to_raw(monkeypatch, tmp_path):
    from dataclasses import replace
    from data_pipeline.corporate_actions.providers import MassiveActionProvider

    research, _, app, calls = massive_setup(monkeypatch, tmp_path)
    original = MassiveActionProvider.fetch

    def failed(*args, **kwargs):
        snapshot = original(*args, **kwargs)
        coverage = replace(snapshot.coverage[0], status="error", details="Failed to load splits")
        return replace(snapshot, coverage=(coverage,), events=())

    monkeypatch.setattr(MassiveActionProvider, "fetch", failed)
    add_scaling(app, 2.)
    button(app, "Save pipeline recipe").click().run()
    assert not app.exception and any("not saved" in e.value for e in app.error)
    button(app, "Process and save").click().run()
    assert app.error and not app.exception
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    monkeypatch.setattr(MassiveActionProvider, "fetch", original)
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    assert not any(b.label == "Load saved pipeline" for b in app.button)
    assert len(calls) == 3
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert output.adjustment_json


def test_preview_save_duplicate_and_market_handoff(monkeypatch, tmp_path):
    research, raw, app = setup(monkeypatch, tmp_path)
    add_scaling(app, 2.)
    app.text_input(key="process-name").set_value("Double prices").run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert research.pipeline.list_datasets(DataQuery(layer="processed")) == []
    tables = [item.value for item in app.dataframe if "close" in item.value.columns]
    assert tables[0]["close"].iloc[0] == 101.
    assert tables[1]["close"].iloc[0] == 202.
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    outputs = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert len(outputs) == 1
    assert_frame_equal(research.pipeline.read_dataset(raw.dataset_id), daily_frame("AAPL").with_columns(pl.col("timestamp").cast(pl.Datetime("ms", "UTC"))))
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    assert len(research.pipeline.list_datasets(DataQuery(layer="processed"))) == 1
    assert any("Already processed" in result.value for result in app.success)
    button(app, "Open in Market data").click().run()
    assert not app.exception and not app.error
    assert app.radio(key="browse-layer").value == "processed"
    assert app.selectbox(key="browse-revision").value == outputs[0].dataset_id
    assert "Double prices" in app.selectbox(key="browse-series").options[0]


def test_processing_config_restores_and_backtest_handoff(monkeypatch, tmp_path):
    research, _, app = setup(monkeypatch, tmp_path)
    add_scaling(app, 3.)
    app.text_input(key="process-name").set_value("Triple").run()
    button(app, "Save pipeline recipe").click().run()
    app.sidebar.radio[0].set_value("Saved runs").run()
    app.sidebar.radio[0].set_value("Process data").run()
    assert next(n.value for n in app.number_input if n.label == "Scaling factor") == 3.
    reopened = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    reopened.sidebar.radio[0].set_value("Process data").run()
    assert next(n.value for n in reopened.number_input if n.label == "Scaling factor") == 3.
    assert reopened.text_input(key="process-name").value == "Triple"
    button(reopened, "Process and save").click().run()
    output = research.pipeline.list_datasets(DataQuery(layer="processed"))[0]
    reopened.sidebar.radio[0].set_value("Backtest").run()
    reopened.radio(key="backtest-layer").set_value("processed").run()
    reopened.checkbox(key="backtest-separate-pipelines").check().run()
    reopened.sidebar.radio[0].set_value("Process data").run()
    button(reopened, "Use in Backtest").click().run()
    assert not reopened.exception and not reopened.error
    assert reopened.radio(key="backtest-layer").value == "processed"
    assert not reopened.checkbox(key="backtest-separate-pipelines").value
    assert reopened.selectbox(key="backtest-pipeline").value == output.pipeline_id
    assert reopened.multiselect(key="backtest-tickers").value == ["AAPL"]
    assert reopened.date_input(key="backtest-start").value == date(2024, 1, 2)


def test_ordered_steps_and_recipe_reload(monkeypatch, tmp_path):
    research, _, app = setup(monkeypatch, tmp_path)
    add_scaling(app, 2.)
    button(app, "Add processor").click().run()
    controls = [n for n in app.number_input if n.label == "Scaling factor"]
    controls[1].set_value(3.).run()
    next(b for b in app.button if b.label == "Move up" and not b.disabled).click().run()
    assert [n.value for n in app.number_input if n.label == "Scaling factor"] == [3., 2.]
    button(app, "Save pipeline recipe").click().run()
    button(app, "Remove").click().run()
    assert len(app.number_input) == 1
    button(app, "Load saved pipeline").click().run()
    assert [n.value for n in app.number_input if n.label == "Scaling factor"] == [3., 2.]
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    output = research.pipeline.list_datasets(DataQuery(layer="processed"))[0]
    assert [p["config"]["factor"] for p in json.loads(output.processors_json)] == [3., 2.]


def test_invalid_configuration_disables_processing(monkeypatch, tmp_path):
    research, _, app = setup(monkeypatch, tmp_path)
    app.selectbox(key="process-add").set_value(("resample_ohlcv", "1")).run()
    button(app, "Add processor").click().run()
    app.text_area[0].set_value("invalid JSON").run()
    assert app.error
    assert button(app, "Process and save").disabled
    assert button(app, "Preview processing").disabled
    assert research.pipeline.list_datasets(DataQuery(layer="processed")) == []


def test_resampling_schedule_preview_and_partial_failure(monkeypatch, tmp_path):
    import dashboard.app as dashboard
    from datetime import timedelta
    research = Research(tmp_path / "data", tmp_path / "runs")
    for symbol, count in (("AAPL", 7), ("MSFT", 6)):
        frame = pl.DataFrame({
            "timestamp": [datetime(2024, 1, 2, 14, 30, tzinfo=UTC) + timedelta(hours=i) for i in range(count)],
            "symbol": [symbol] * count,
            "open": [100. + i for i in range(count)], "high": [102. + i for i in range(count)],
            "low": [99. + i for i in range(count)], "close": [101. + i for i in range(count)],
            "volume": [1000.] * count,
        })
        research.pipeline.ingest_frame(DataRequest(symbol=symbol, provider="yahoo", timeframe="1h",
            start=datetime(2024, 1, 2, tzinfo=UTC), end=datetime(2024, 1, 3, tzinfo=UTC)), frame)
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    app.sidebar.radio[0].set_value("Process data").run()
    app.multiselect(key="process-tickers").set_value(["AAPL", "MSFT"]).run()
    app.selectbox(key="process-add").set_value(("resample_ohlcv", "1")).run()
    button(app, "Add processor").click().run()
    button(app, "Generate session schedule").click().run()
    assert not app.exception and not app.error, [e.value for e in app.error]
    schedule = json.loads(app.text_area[0].value)
    assert schedule == [{"label": "2024-01-02", "open": "2024-01-02T14:30:00+00:00", "close": "2024-01-02T21:00:00+00:00"}]
    button(app, "Preview processing").click().run()
    assert not app.exception
    assert any("Incomplete" in error.value for error in app.error)
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    button(app, "Process and save").click().run()
    assert not app.exception
    outputs = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert len(outputs) == 1 and outputs[0].request.symbol == "AAPL"
    assert outputs[0].request.timeframe == "1d" and outputs[0].row_count == 1
    saved = research.pipeline.read_dataset(outputs[0].dataset_id).row(0, named=True)
    assert (saved["open"], saved["high"], saved["low"], saved["close"], saved["volume"]) == (100., 108., 99., 107., 7000.)
    assert any("MSFT" in error.value for error in app.error)


def test_output_handoff_resets_previous_intraday_times(monkeypatch, tmp_path):
    from datetime import time
    import dashboard.app as dashboard
    research = Research(tmp_path / "data", tmp_path / "runs")
    frame = daily_frame("AAPL").head(1).with_columns(pl.lit(datetime(2024, 1, 2, 14, 30, tzinfo=UTC)).alias("timestamp"))
    research.pipeline.ingest_frame(DataRequest(symbol="AAPL", provider="yahoo", timeframe="1h",
        start=datetime(2024, 1, 2, tzinfo=UTC), end=datetime(2024, 1, 3, tzinfo=UTC)), frame)
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    app.sidebar.radio[0].set_value("Backtest").run()
    app.selectbox(key="backtest-strategy").set_value("hourly").run()
    app.time_input(key="backtest-start-time").set_value(time(16))
    app.time_input(key="backtest-end-time").set_value(time(20)).run()
    app.sidebar.radio[0].set_value("Process data").run()
    add_scaling(app, 2.)
    button(app, "Process and save").click().run()
    button(app, "Use in Backtest").click().run()
    assert not app.exception and not app.error
    assert app.time_input(key="backtest-start-time").value == time.min
    assert app.time_input(key="backtest-end-time").value == time.min


def test_custom_session_hours_process_extended_hour_bars(monkeypatch, tmp_path):
    from datetime import timedelta
    import dashboard.app as dashboard
    research = Research(tmp_path / "data", tmp_path / "runs")
    frame = pl.DataFrame({
        "timestamp": [datetime(2024, 10, 11, 8, tzinfo=UTC) + timedelta(hours=i) for i in range(16)],
        "symbol": ["AAPL"] * 16,
        **{column: [base + i for i in range(16)] for column, base in
           (("open", 100.), ("high", 102.), ("low", 99.), ("close", 101.))},
        "volume": [1000.] * 16,
    })
    source = research.pipeline.ingest_frame(DataRequest(symbol="AAPL", provider="yahoo", timeframe="1h",
        start=datetime(2024, 10, 11, tzinfo=UTC), end=datetime(2024, 10, 12, tzinfo=UTC)), frame).raw
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    app = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=15).run()
    app.sidebar.radio[0].set_value("Process data").run()
    app.selectbox(key="process-add").set_value(("resample_ohlcv", "1")).run()
    button(app, "Add processor").click().run()
    button(app, "Generate session schedule").click().run()
    button(app, "Preview processing").click().run()
    assert any("outside the explicit session schedule" in error.value for error in app.error)
    next(r for r in app.radio if r.label == "Session hours").set_value("Custom session hours").run()
    button(app, "Generate session schedule").click().run()
    assert not app.exception and not app.error
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert research.pipeline.read_dataset(output.dataset_id).row(0, named=True) == {
        "timestamp": datetime(2024, 10, 11, tzinfo=UTC), "symbol": "AAPL", "open": 100., "high": 117.,
        "low": 99., "close": 116., "volume": 16000.,
    }
    assert research.pipeline.read_dataset(source.dataset_id).height == 16
    app.sidebar.radio[0].set_value("Saved runs").run()
    app.sidebar.radio[0].set_value("Process data").run()
    assert next(r for r in app.radio if r.label == "Session hours").value == "Custom session hours"
    assert json.loads(app.text_area[0].value)[0]["open"] == "2024-10-11T08:00:00+00:00"


def test_time_window_processor_is_discovered_configurable_and_saves_filtered_bars(monkeypatch, tmp_path):
    from datetime import timedelta
    import dashboard.app as dashboard
    research = Research(tmp_path / "data", tmp_path / "runs")
    frame = pl.DataFrame({
        "timestamp": [datetime(2024, 10, 11, 8, tzinfo=UTC) + timedelta(hours=i) for i in range(16)],
        "symbol": ["AAPL"] * 16,
        **{column: [base + i for i in range(16)] for column, base in
           (("open", 100.), ("high", 102.), ("low", 99.), ("close", 101.))},
        "volume": [1000.] * 16,
    })
    raw = research.pipeline.ingest_frame(DataRequest(symbol="AAPL", provider="yahoo", timeframe="1h",
        start=datetime(2024, 10, 11, tzinfo=UTC), end=datetime(2024, 10, 12, tzinfo=UTC)), frame).raw
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: research)
    script = "from dashboard.app import main\nmain()"
    app = AppTest.from_string(script, default_timeout=15).run()
    app.sidebar.radio[0].set_value("Process data").run()
    assert "Filter by time window (v1)" in app.selectbox(key="process-add").options
    app.selectbox(key="process-add").set_value(("filter_time_window", "1")).run()
    button(app, "Add processor").click().run()
    assert not app.exception and not app.error
    assert next(s for s in app.selectbox if s.label == "Window timezone").value == "America/New_York"
    next(t for t in app.text_input if t.label == "Start time (inclusive)").set_value("09:00")
    next(t for t in app.text_input if t.label == "End time (exclusive)").set_value("16:00").run()
    button(app, "Preview processing").click().run()
    assert not app.exception and not app.error
    tables = [table.value for table in app.dataframe if "close" in table.value.columns]
    assert len(tables[0]) == 16 and len(tables[1]) == 7
    assert tables[1]["timestamp"].iloc[0].hour == 13
    assert tables[1]["timestamp"].iloc[-1].hour == 19
    assert not research.pipeline.list_datasets(DataQuery(layer="processed"))
    next(t for t in app.text_input if t.label == "End time (exclusive)").set_value("15:00").run()
    button(app, "Process and save").click().run()
    assert not app.exception and not app.error
    output, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    expected = frame.slice(5, 6).with_columns(pl.col("timestamp").cast(pl.Datetime("ms", "UTC")))
    assert_frame_equal(research.pipeline.read_dataset(output.dataset_id), expected)
    assert research.pipeline.read_dataset(raw.dataset_id).height == 16
    restored = AppTest.from_string(script, default_timeout=15).run()
    restored.sidebar.radio[0].set_value("Process data").run()
    assert not restored.exception and not restored.error
    assert next(t for t in restored.text_input if t.label == "End time (exclusive)").value == "15:00"
    next(t for t in restored.text_input if t.label == "Start time (inclusive)").set_value("bad time").run()
    assert restored.error and not restored.exception
    assert button(restored, "Process and save").disabled


def test_retry_uses_last_report_instead_of_current_selection(monkeypatch, tmp_path):
    from dataclasses import replace
    from data_pipeline.corporate_actions.providers import MassiveActionProvider

    research, raw, app, calls = massive_setup(monkeypatch, tmp_path)
    research.pipeline.ingest_frame(replace(raw.request, symbol="MSFT"), daily_frame("MSFT"))
    original = MassiveActionProvider.fetch

    def partial_then_complete(*args, **kwargs):
        snapshot = original(*args, **kwargs)
        good = snapshot.coverage[0]
        msft = replace(good, symbol="MSFT", security_id="massive:MSFT")
        if calls[-1][0] == ["MSFT"]:
            return replace(snapshot, coverage=(msft,), events=())
        return replace(snapshot, coverage=(good, replace(msft, status="error")))

    monkeypatch.setattr(MassiveActionProvider, "fetch", partial_then_complete)
    app.checkbox(key="process-all-tickers").check().run()
    button(app, "Process and save").click().run()
    first, = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert first.request.symbol == "AAPL"
    app.checkbox(key="process-all-tickers").uncheck().run()
    button(app, "Retry failed tickers").click().run()
    assert not app.exception and not app.error
    assert [tickers for tickers, _, _ in calls] == [["AAPL", "MSFT"], ["MSFT"]]
    outputs = research.pipeline.list_datasets(DataQuery(layer="processed"))
    assert len(outputs) == 2 and first in outputs
    assert any("Tickers retried · 1" in line.value for line in app.success)
