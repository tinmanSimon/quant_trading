"""The entry inspector follows one saved account and reads candidate rows on demand."""

from datetime import timedelta

import polars as pl
from streamlit.testing.v1 import AppTest

from dashboard.pages import backtest
from research import Research
from research.runs import load_run, save_run
from test_dashboard_order_rejections import START, _result, _table
from test_dashboard_processed_backtest import _open, _source
from test_dashboard_strategy_batch import _ALPHA, _FIRST, _ONE, project
from test_entry_management import PRICES, _market
from test_file_definitions import catalog


def test_policy_preview_and_report_settings_follow_selected_strategies(project, monkeypatch):
    (project / _ONE).write_text(_FIRST + """
@slow.portfolio_management(alphas=["mean"], parameters={"limit": 2})
def best(ctx):
    raise AssertionError("The preview should never run the policy")
""")
    research = Research(project / "data", project / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    app.selectbox(key="backtest-strategy").set_value("variant").run()
    assert any("best" in c.value and "mean" in c.value and "limit=2" in c.value for c in app.caption)
    assert any("Full audit saves each entry candidate" in c.value for c in app.caption)
    app.selectbox(key="backtest-execution-engine").set_value("native").run()
    assert app.button(key="backtest-submit").disabled
    app.selectbox(key="backtest-execution-engine").set_value("auto")
    app.selectbox(key="backtest-report-mode").set_value("research")
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert not app.exception and not app.error and not app.button(key="backtest-submit").disabled
    assert any("Research saves entry totals" in c.value for c in app.caption)
    preview = _table(app, "Entry policy").set_index("Strategy")
    assert preview.loc["variant", ["Entry policy", "Policy alphas", "Policy parameters"]].tolist() == [
        "best", "mean", "limit=2"]


def test_native_ranking_requires_structured_slots_and_distinguishes_callback_ids(project, monkeypatch):
    (project / _ONE).write_text("""
from research import Alpha, StrategyLibrary
strategies = StrategyLibrary()
ranked = strategies.create("ranked", timeframe="1d")
ranked.buy_when(Alpha("mean") > 0)
ranked.prioritize_entries("mean", prefer="lower", top_n=5, max_fills=2)
custom = strategies.create("custom", timeframe="1d")
custom.buy_when(Alpha("mean") > 0)
custom.portfolio_management(id="rank_by_alpha", alphas=["mean"])(lambda ctx: ctx.prioritize([]))
live = strategies.create("live", timeframe="1d")
live.buy()(lambda ctx: True)
live.prioritize_entries("mean")
""")
    research = Research(project / "data", project / "runs")
    _source(research)
    app = _open(monkeypatch, research)
    app.selectbox(key="backtest-alpha-file").set_value(_ALPHA)
    app.selectbox(key="backtest-strategy-file").set_value(_ONE).run()
    app.selectbox(key="backtest-strategy").set_value("ranked")
    app.selectbox(key="backtest-execution-engine").set_value("native").run()
    assert not app.exception and not app.error and not app.button(key="backtest-submit").disabled
    assert any("Lower values first" in c.value and "Shortlist limit 5" in c.value and "Fill limit 2" in c.value
               for c in app.caption)
    app.radio(key="backtest-allocation-mode").set_value("per_entry").run()
    assert app.button(key="backtest-submit").disabled and any("slots" in w.value for w in app.warning)
    app.radio(key="backtest-allocation-mode").set_value("holding_slots")
    app.selectbox(key="backtest-strategy").set_value("live").run()
    assert app.button(key="backtest-submit").disabled and any("structured signal" in w.value for w in app.warning)
    app.selectbox(key="backtest-strategy").set_value("custom").run()
    assert app.button(key="backtest-submit").disabled and any("Custom entry" in w.value for w in app.warning)
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert not app.exception and app.button(key="backtest-submit").disabled
    preview = _table(app, "Entry policy").set_index("Strategy")
    assert preview.loc["ranked", "Entry policy"] == "rank_by_alpha (built-in)"
    assert preview.loc["custom", "Entry policy"] == "rank_by_alpha"


def _view(monkeypatch, run, expanded=True):
    monkeypatch.setattr(backtest, "_test_run", run, raising=False)
    app = AppTest.from_string(f"""
import streamlit as st
from dashboard.pages.backtest import _show_result, _test_run
for i in range(len(_test_run.results)):
    st.session_state[f"entry-decisions-{{_test_run.run_id}}-{{i}}"] = {expanded}
_show_result(_test_run)
""").run()
    assert not app.exception and not app.error
    return app


def _managed():
    result = _result(pl.DataFrame(), "managed", 120)
    policy = dict(id="rank", alphas=["price"], parameters={"n": 1})
    result.strategy_spec.update(name="structured_rules", config=dict(mode="signals", entry_policy=policy))
    result.metadata["simultaneous_entry_priority"] = "entry_policy"
    result.metadata["entry_summary"] = dict(candidates=502, selected=501, attempted=2, filled=1, rejected=1,
                                            skipped=500, skip_reasons={"max_fills": 499, "policy_excluded": 1})
    return result


def test_legacy_custom_account_fields_do_not_opt_into_entry_decisions(tmp_path, monkeypatch):
    result = _result(pl.DataFrame(), "custom")
    result.strategy_spec["config"]["entry_policy"] = {"id": "custom", "alphas": [1], "parameters": "legacy"}
    result.metadata["entry_summary"] = _managed().metadata["entry_summary"]
    run = save_run(tmp_path, [result], {})
    app = _view(monkeypatch, load_run(tmp_path, run.run_id))
    assert not any(h.value == "Entry decisions" for h in app.subheader)

    # A bound worker may use the same keys, even with compatible shapes.
    worker = dict(name="my_portfolio", config=_managed().strategy_spec["config"])
    spec = dict(name="file_strategy", config=dict(worker=worker))
    assert backtest.entry_policy(spec) is None


def test_standard_run_keeps_policy_outcomes_without_input_rows(tmp_path, monkeypatch):
    research, options = _market(tmp_path, {"A": [10, 10], "B": [20, 10]})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        @strategy.portfolio_management(alphas=["p"], parameters={"limit": 1})
        def rank_by_price(ctx):
            scores = {c.ticker: c.alpha("p") for c in ctx.candidates}
            ordered = sorted(ctx.candidates, key=lambda c: -scores[c.ticker])
            return ctx.prioritize(ordered, max_fills=ctx.parameters["limit"], scores=scores)
    """).resolve("test")
    saved = research.backtest(**options, strategies=[strategy], report_mode="standard")
    app = _view(monkeypatch, research.load_run(saved.run_id))
    assert any("rank_by_price" in c.value and "limit=1" in c.value for c in app.caption)
    assert any("Standard saves candidate ranks" in c.value for c in app.caption)
    assert all(c.label != "Show decision inputs" for c in app.checkbox)
    app.selectbox(key=f"entry-outcome-{saved.run_id}-0").set_value("skipped").run()
    assert not app.exception
    page = _table(app, "policy_reason")
    assert page[["symbol", "rank", "score", "reason"]].values.tolist() == [["A", 2, 10., "max_fills"]]


def test_paged_entry_decisions_filter_by_close_and_translate_security_names(tmp_path, monkeypatch):
    result = _managed()
    sid = "SID_" + "A" * 32
    result.entry_decisions = pl.DataFrame({
        "decision_timestamp": [START] * 502, "timestamp": [START + timedelta(days=1)] * 502,
        "rank": [*range(1, 502), None], "direction": ["long"] * 502,
        "symbol": [f"T{i}" for i in range(501)] + [sid],
        "status": ["rejected", "reduced"] + ["skipped"] * 500,
        "reason": ["no_reported_volume", "affordability_limit"] + ["max_fills"] * 499 + ["policy_excluded"],
        "score": [10.] * 502, "policy_reason": [None] * 501 + [f"Excluded {sid}"],
        "alpha_values": ['{"price":10}'] * 502, "cash_before": [100.] * 502,
    })
    histories = {sid: [dict(ticker=name, start=day, end=day, market="listed")
                       for name, day in (("OLD", "2024-01-02"), ("NEW", "2024-01-03"))]}
    saved = save_run(tmp_path, [_result(pl.DataFrame(), "plain"), result], {"security_history": histories})
    run = load_run(tmp_path, saved.run_id)
    app = _view(monkeypatch, run)
    assert any("rank" in c.value and "price" in c.value and "n=1" in c.value for c in app.caption)
    assert next(m.value for m in app.metric if m.label == "Skipped entries") == "500"
    first = _table(app, "policy_reason")
    assert len(first) == 500 and "alpha_values" not in first.columns
    assert first["status"].tolist()[:2] == ["rejected", "reduced"]
    next(n for n in app.number_input if n.label == "Entry candidates page").set_value(2).run()
    assert len(_table(app, "policy_reason")) == 2
    key = f"{run.run_id}-1"
    app.text_input(key=f"entry-ticker-{key}").set_value(" old ")
    app.selectbox(key=f"entry-reason-{key}").set_value("policy_excluded")
    app.date_input(key=f"entry-to-{key}").set_value(START.date())
    app.checkbox(key=f"entry-inputs-{key}").check().run()
    assert not app.exception
    page = _table(app, "policy_reason")
    assert "SID_" not in page.to_csv() and page["ticker"].tolist() == ["NEW"]
    assert page["alpha_values"].tolist() == ['{"price":10}']
    app.selectbox(key=f"result-{run.run_id}").set_value(0).run()
    assert not app.exception and not any(m.label == "Candidates" for m in app.metric)


def test_research_legacy_and_collapsed_results_never_scan_candidate_rows(tmp_path, monkeypatch):
    result = _managed()
    saved = save_run(tmp_path, [result], {})
    run = load_run(tmp_path, saved.run_id)
    result, = run.results
    scan = type(result).scan_table

    def checked(self, name):
        assert name != "entry_decisions"
        return scan(self, name)

    monkeypatch.setattr(type(result), "scan_table", checked)
    _view(monkeypatch, run, expanded=False)
    result.metadata["report_mode"] = "research"
    app = _view(monkeypatch, run)
    assert any("Excluded by policy 1" in c.value for c in app.caption)
    del result.metadata["entry_summary"]
    app = _view(monkeypatch, run)
    assert any("did not save candidate" in c.value for c in app.caption)
    result.metadata["entry_summary"] = {"candidates": 2}
    app = _view(monkeypatch, run)
    assert any("did not save candidate" in c.value for c in app.caption)
