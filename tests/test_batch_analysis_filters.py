"""Saved classification cohorts combine without rerunning an analysis."""

from copy import deepcopy
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.batch_analysis.filters import PATTERNS, apply_filters, load_classifications
from research.analysis.batch import BatchStore


def classification(**flags):
    return [{"pattern": pattern, "label": label, "matched": flags.get(pattern, False),
             "reason": f"Evidence for {pattern}."} for pattern, label in PATTERNS.items()]


def saved_run(tmp_path, rows):
    store = BatchStore(tmp_path / "runs")
    manifest = store.create({"request": {"tickers": list(rows)}, "tickers": {
        ticker: {"status": "completed", "analysis_status": {"analysis": "completed"}}
        for ticker in rows}})
    for ticker, classifications in rows.items():
        tables = [] if classifications is None else [{"name": "Ticker classifications", "rows": classifications}]
        if tables:
            manifest["tickers"][ticker]["summaries"] = {"analysis": {"classification_table": tables[0]}}
        manifest["tickers"][ticker].update(store.save_ticker(manifest["run_id"], ticker, {
            "ticker": ticker, "results": {"analysis": {"tables": tables}}}))
    store.save_manifest(manifest)
    return store, store.load_manifest(manifest["run_id"])


def test_and_conditions_exclude_unknown_and_keep_request_order():
    rows = {
        "ZZZ": classification(newly_observed=False, constant_price=False, relatively_low=True),
        "NEW": classification(newly_observed=True, constant_price=False, relatively_low=True),
        "FLAT": classification(newly_observed=False, constant_price=True, relatively_low=True),
        "UNKNOWN": classification(newly_observed=None, constant_price=False, relatively_low=True),
        "AAA": classification(newly_observed=False, constant_price=False, relatively_low=True),
        "HIGH": classification(remaining_price=True),
    }
    choices = {"newly_observed": "Exclude matching tickers", "constant_price": "Exclude matching tickers",
               "relatively_low": "Keep matching tickers"}
    assert apply_filters(rows, choices) == ["ZZZ", "AAA"]
    assert apply_filters(rows, {}) == list(rows)
    assert apply_filters(rows, choices, ["AAA", "ZZZ"]) == ["AAA", "ZZZ"]
    assert apply_filters(rows, {"relatively_low": "Keep matching tickers", "remaining_price": "Keep matching tickers"}) == []


@pytest.mark.parametrize("choices", [{"bad": "Ignore"}, {"newly_observed": "maybe"}])
def test_invalid_filter_choices_are_rejected(choices):
    with pytest.raises(ValueError, match="Unsupported"):
        apply_filters({}, choices)


def test_compact_classifications_never_read_ticker_reports(tmp_path, monkeypatch):
    store, manifest = saved_run(tmp_path, {"AAA": classification(), "OLD": None})

    def unexpected_read(*args, **kwargs):
        raise AssertionError("Pattern filters must not open full ticker reports")

    monkeypatch.setattr(store, "load_ticker", unexpected_read)
    rows, errors = load_classifications(store, manifest, "analysis")
    assert not errors and list(rows) == ["AAA"]
    rows["AAA"][0]["matched"] = True
    again, _ = load_classifications(store, manifest, "analysis")
    assert again["AAA"][0]["matched"] is False
    manifest["tickers"]["AAA"]["summaries"]["analysis"]["classification_table"]["rows"] = classification(newly_observed=True)
    again, _ = load_classifications(store, manifest, "analysis")
    assert again["AAA"][0]["matched"] is True


def test_thousands_of_unrelated_results_never_trigger_detail_discovery(tmp_path, monkeypatch):
    store = BatchStore(tmp_path)
    tickers = [f"T{i}" for i in range(6000)]
    manifest = {"request": {"tickers": tickers}, "tickers": {
        ticker: {"status": "completed", "detail_file": "saved.json.gz", "detail_sha256": "hash",
                 "summaries": {"analysis": {"metrics": [], "values": {}}}} for ticker in tickers}}
    monkeypatch.setattr(store, "load_ticker", lambda *args: pytest.fail("Must not scan reports"))
    assert load_classifications(store, manifest, "analysis") == ({}, {})


@pytest.mark.parametrize("malformation", ["duplicate", "nonboolean", "missing", "reason"])
def test_bad_classification_is_unavailable_not_an_exclusion_match(tmp_path, malformation):
    rows = classification()
    if malformation == "duplicate":
        rows[-1] = deepcopy(rows[0])
    elif malformation == "nonboolean":
        rows[0]["matched"] = 0
    elif malformation == "missing":
        rows[0].pop("matched")
    else:
        rows[0]["reason"] = ""
    store, manifest = saved_run(tmp_path, {"AAA": rows})
    classes, errors = load_classifications(store, manifest, "analysis")
    assert classes == {"AAA": []} and "AAA" in errors
    assert apply_filters(classes, {"newly_observed": "Exclude matching tickers"}) == []


def ui_script(store, manifest, tmp_path):
    return f'''
from pathlib import Path
import streamlit as st
from dashboard.batch_analysis.filters import render_pattern_filters
from dashboard.state.workspace import MarketMemory
from research.analysis.batch import BatchStore
from research.analysis.batch.aggregation import MetricSpec
store = BatchStore({str(store.directory)!r})
manifest = store.load_manifest({manifest["run_id"]!r})
memory = st.session_state.setdefault("memory", MarketMemory("filters", directory=Path({str(tmp_path / "memory")!r})))
values = {{"ZZZ": {{"wins": 2, "total": 4}}, "AAA": {{"wins": 8, "total": 10}}, "NEW": {{"wins": 90, "total": 100}}, "UNKNOWN": {{"wins": 900, "total": 1000}}}}
specs = [MetricSpec("wins", "Summary", "wins", aggregation="sum"),
         MetricSpec("total", "Summary", "total", aggregation="sum"),
         MetricSpec("rate", numerator="wins", denominator="total", scale=100)]
render_pattern_filters(store, manifest, "analysis", values, specs, memory, "test")
memory.save()
'''


def table(app, key):
    # Static dataframe keys are not exposed by Streamlit's AppTest tree.
    suffix = key.removeprefix("test-pattern-")
    if suffix == "combined-summary":
        return [item.value for item in app.dataframe if "contributors" in item.value.columns][-1]
    if suffix == "combined-tickers":
        return next(item.value for item in app.dataframe
                    if "ticker" in item.value.columns and "reason" not in item.value.columns)
    pattern, kind = suffix.rsplit("-", 1)
    expander = next(item for item in app.expander if item.label.startswith(PATTERNS[pattern] + ":"))
    return next(item.value for item in expander.dataframe if "ticker" in item.value.columns)


def test_dashboard_individual_combined_summaries_apply_and_reopen(tmp_path, monkeypatch):
    store, manifest = saved_run(tmp_path, {
        "ZZZ": classification(relatively_low=True),
        "AAA": classification(relatively_low=True),
        "NEW": classification(newly_observed=True, relatively_low=True),
        "UNKNOWN": classification(newly_observed=None, relatively_low=True),
    })
    store.save_aggregation(manifest["run_id"], {"instances": {"other": [{"untouched": True}]},
                                              "pattern_filters": {"other": {"newly_observed": "Ignore"}}})
    calls = []
    original = BatchStore.load_ticker

    def load(self, *args):
        calls.append(args)
        return original(self, *args)

    monkeypatch.setattr(BatchStore, "load_ticker", load)
    script = ui_script(store, manifest, tmp_path)
    app = AppTest.from_string(script, default_timeout=20).run()
    assert not app.exception and not app.error
    assert table(app, "test-pattern-relatively_low-matches")["ticker"].tolist() == ["ZZZ", "AAA", "NEW", "UNKNOWN"]
    assert table(app, "test-pattern-combined-summary").set_index("metric").loc["wins", "value"] == 1000
    app.selectbox(key="test-pattern-newly_observed").set_value("Exclude matching tickers").run()
    app.selectbox(key="test-pattern-relatively_low").set_value("Keep matching tickers").run()
    assert table(app, "test-pattern-combined-tickers")["ticker"].tolist() == ["ZZZ", "AAA", "NEW", "UNKNOWN"]
    app.button(key="test-apply-pattern-filters").click().run()
    assert not app.exception and not app.error
    assert table(app, "test-pattern-combined-tickers")["ticker"].tolist() == ["ZZZ", "AAA"]
    overall = table(app, "test-pattern-combined-summary").set_index("metric")
    assert overall.loc["wins", "value"] == 10
    assert overall.loc["rate", "value"] == pytest.approx(1000 / 14)
    assert overall.loc["wins", "contributors"] == 2
    assert len(calls) == 0
    saved = store.load_manifest(manifest["run_id"])["aggregation"]
    assert saved["instances"]["other"] == [{"untouched": True}]
    assert saved["pattern_filters"]["other"] == {"newly_observed": "Ignore"}
    reopened = AppTest.from_string(script, default_timeout=20).run()
    assert not reopened.exception and not reopened.error
    assert reopened.selectbox(key="test-pattern-newly_observed").value == "Exclude matching tickers"
    assert table(reopened, "test-pattern-combined-tickers")["ticker"].tolist() == ["ZZZ", "AAA"]
    reopened.selectbox(key="test-pattern-remaining_price").set_value("Keep matching tickers").run()
    reopened.button(key="test-apply-pattern-filters").click().run()
    assert any("price bands do not overlap" in item.value for item in reopened.info)
    assert not any("ticker" in item.value.columns and "reason" not in item.value.columns for item in reopened.dataframe)
    empty = table(reopened, "test-pattern-combined-summary").set_index("metric")
    assert empty.loc["wins", "contributors"] == 0


def test_old_result_without_classifications_has_no_pattern_ui(tmp_path):
    store, manifest = saved_run(tmp_path, {"ZZZ": None})
    app = AppTest.from_string(ui_script(store, manifest, tmp_path), default_timeout=20).run()
    assert not app.exception and not app.error and not app.selectbox and not app.dataframe
