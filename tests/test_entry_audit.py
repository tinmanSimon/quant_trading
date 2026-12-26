"""Reconcile signal candidates with submitted orders and the persisted account."""

import csv
import json
from unittest.mock import patch

import pytest

from research import Research, ResearchError
from research.backtesting import ExecutionSettings, native_build, streaming
from research.run_archive import summary_csv
from test_entry_management import PRICES, _market
from test_file_definitions import catalog
from test_file_runtime import ALPHAS, sample
from test_mtf_research import _at


_AUDIT_ALPHAS = PRICES + """
@alphas.custom("quality", timeframe="15m", lookback=1)
def quality(bars):
    p = bars["close"][-1]
    return 2 * p if p > 10 else None
"""

_SHORTLIST = """
strategy = Strategy("test", timeframe="15m")
@strategy.buy()
def enter(ctx):
    return True

@strategy.portfolio_management(alphas=["quality"])
def shortlist(ctx):
    scores = {c.ticker: c.alpha("quality") / 10 for c in ctx.candidates}
    ranked = sorted(ctx.candidates, key=lambda c: -scores[c.ticker])
    return ctx.prioritize(ranked[:3], max_fills=1, scores=scores,
                          reasons={"E": "first choice", "B": "below cutoff"})
"""


@pytest.mark.parametrize("mode", ["full", "standard", "research"])
def test_report_modes_keep_the_same_candidate_totals_across_rejections_and_skips(tmp_path, monkeypatch, mode):
    # Split one decision across several streamed row groups.
    monkeypatch.setattr(streaming, "_GROUP_ROWS", 2)
    app, options = _market(tmp_path, {s: [p, 10] for s, p in zip("CBADE", range(10, 60, 10))},
                           volume={"E": [100, 0]})
    strategy = catalog(tmp_path, _AUDIT_ALPHAS, _SHORTLIST).resolve("test")
    saved = app.backtest(**options, strategies=[strategy], report_mode=mode, allocation_mode="holding_slots",
                         initial_available_holdings=3)
    run = app.load_run(saved.run_id)
    result, = run.results
    assert result.metadata["entry_summary"] == dict(
        candidates=5, selected=3, attempted=2, filled=1, rejected=1, skipped=3,
        skip_reasons={"max_fills": 1, "policy_excluded": 1, "missing_alpha": 1})
    assert result.metrics["order_count"] == 2 and result.metrics["rejected_order_count"] == 1
    assert result.trades.select("symbol", "record_id").rows() == [("D", 1)]
    row, = csv.DictReader(summary_csv(run).decode().splitlines())
    assert (row["entry_candidates"], row["entry_attempted"], row["entry_skipped"]) == ("5", "2", "3")
    assert json.loads(row["entry_skip_reasons"]) == result.metadata["entry_summary"]["skip_reasons"]
    files = run.manifest["results"][0]["files"]
    if mode == "research":
        assert "entry_decisions" not in files
        assert not list(run.path.glob("*-entry_decisions.parquet"))
        assert result.orders["symbol"].to_list() == ["D"]
        return

    assert result.orders["symbol"].to_list() == ["E", "D"]
    assert "entry_decisions" in files
    audit = result.scan_table("entry_decisions").collect()
    assert audit.select("symbol", "rank", "score", "policy_reason", "status", "reason", "record_id").rows() == [
        ("E", 1, 10., "first choice", "rejected", "no_reported_volume", None),
        ("D", 2, 8., None, "filled", "", 1),
        ("A", 3, 6., None, "skipped", "max_fills", None),
        ("B", None, 4., "below cutoff", "skipped", "policy_excluded", None),
        ("C", None, None, None, "skipped", "missing_alpha", None),
    ]
    assert audit["max_fills"][:3].to_list() == [1, 1, 1]
    fields = {"alpha_values", "cash_before", "equity_before", "available_slots"}
    if mode == "standard":
        assert fields.isdisjoint(audit.columns)
    else:
        assert fields.issubset(audit.columns)
        assert json.loads(audit["alpha_values"][0]) == {"quality": 100}


def test_daily_audit_freezes_the_close_before_exits_fund_the_open(sample, tmp_path):
    strategy = catalog(tmp_path, ALPHAS, """
        from research import Alpha
        strategy = Strategy("rotate", timeframe="1d")
        strategy.buy_when(Alpha("daily") > 0)
        strategy.sell_when(Alpha("daily") > 0)
        @strategy.portfolio_management(alphas=["daily"])
        def rank(ctx):
            return ctx.prioritize(sorted(ctx.candidates, key=lambda c: -c.alpha("daily")))
    """).resolve("rotate")
    run = sample.backtest(["A", "B"], provider="massive", strategies=[strategy], start=_at(11), end=_at(13),
                          settings=ExecutionSettings(initial_cash=900), allocation_mode="holding_slots",
                          initial_available_holdings=1)
    result, = run.results
    audit = result.scan_table("entry_decisions").collect()
    # Monday closes with no cash. Tuesday's exit releases 800 before B fills.
    assert audit.select("decision_timestamp", "timestamp", "symbol", "rank", "reason", "record_id").rows() == [
        (_at(8, 21), _at(11, 13, 30), "A", 1, "", 1),
        (_at(8, 21), _at(11, 13, 30), "B", 2, "no_available_holdings", None),
        (_at(11, 20), _at(12, 13, 30), "B", 1, "", 2),
    ]
    assert audit.select("cash_before", "equity_before", "available_slots").rows() == [
        (900., 900., 1), (900., 900., 1), (0., 900., 0)]
    assert [json.loads(v)["daily"] for v in audit["alpha_values"]] == [110, 108, 111]
    assert result.orders["entry_budget"][-1] == 800
    assert result.metrics["order_count"] == 3 and result.metadata["entry_summary"]["attempted"] == 2


def test_reduced_fill_counts_as_funded_before_fixed_allocation_runs_out(tmp_path):
    app, options = _market(tmp_path, {s: [10, 10] for s in "AB"})
    options["settings"] = ExecutionSettings(initial_cash=300, commission_fixed=1)
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("short", timeframe="15m", enable_shorts=True)
        strategy.short_when(Alpha("p") > 0)
        @strategy.portfolio_management()
        def both(ctx):
            return ctx.prioritize(ctx.candidates)
    """).resolve("short")
    result, = app.backtest(**options, strategies=[strategy], allocation_mode="fixed_tenth", entry_percentage=60).results
    assert result.entry_decisions.select("symbol", "direction", "status", "reason").rows() == [
        ("A", "short", "reduced", "affordability_limit"),
        ("B", "short", "skipped", "insufficient_cash_for_fixed_allocation")]
    assert result.metadata["entry_summary"] == dict(
        candidates=2, selected=2, attempted=1, filled=1, rejected=0, skipped=1,
        skip_reasons={"insufficient_cash_for_fixed_allocation": 1})
    assert result.metrics["rejected_order_count"] == 0


def test_resumed_mixed_comparison_keeps_decisions_private_and_plain_account_unchanged(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10], "B": [20, 10]})
    library = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategies = StrategyLibrary()
        for key in ("high", "low", "plain"):
            s = strategies.create(key, timeframe="15m")
            s.buy_when(Alpha("p") > 0)
            if key != "plain":
                @s.portfolio_management(alphas=["p"])
                def rank(ctx, high=key == "high"):
                    return ctx.prioritize(sorted(ctx.candidates, key=lambda c: c.alpha("p"), reverse=high))
    """)
    options.update(strategies=[library.resolve(k) for k in ("high", "low", "plain")],
                   allocation_mode="holding_slots", initial_available_holdings=1, workers=1)

    def interrupt(event):
        if event.stage == "saving":
            raise RuntimeError("interrupt publication")

    with pytest.raises(RuntimeError, match="interrupt publication"):
        app.backtest(**options, progress=interrupt)
    with patch.object(app, "_simulate", side_effect=AssertionError("resimulated committed account")):
        run = app.backtest(**options)
    assert run.manifest["batch_execution"]["resumed"] == 3
    first, second, default = run.manifest["strategy_runs"]
    assert first["execution_engine_used"] == second["execution_engine_used"] == "python"
    if native_build.load_library() is not None:
        assert default["execution_engine_used"] == "native"
    high, low, plain = app.load_run(run.run_id).results
    assert high.entry_decisions["symbol"].to_list() == ["B", "A"]
    assert low.entry_decisions["symbol"].to_list() == ["A", "B"]
    assert "entry_summary" not in plain.metadata
    assert "entry_decisions" not in run.manifest["results"][2]["files"]
    assert plain.orders["reason"].to_list() == ["", "no_available_holdings"]
    rows = {r["strategy"]: r for r in csv.DictReader(summary_csv(run).decode().splitlines())}
    assert rows["plain"]["entry_candidates"] == "" and rows["high"]["entry_candidates"] == "2"


def test_archive_keeps_missing_inputs_even_when_no_candidates_reach_policy(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10]})
    strategy = catalog(tmp_path, _AUDIT_ALPHAS, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 0)
        @strategy.portfolio_management(alphas=["quality"])
        def manage(ctx):
            raise AssertionError("policy received no rankable inputs")
    """).resolve("test")
    run = app.backtest(**options, strategies=[strategy])
    archive = app.export_run(run.run_id, tmp_path / "run.zip")
    other = Research(tmp_path / "unused", tmp_path / "restored")
    restored = other.import_run(archive)
    result, = restored.results
    assert result.metadata["entry_summary"]["skip_reasons"] == {"missing_alpha": 1}
    assert result.entry_decisions.select("symbol", "rank", "status", "reason").rows() == [
        ("A", None, "skipped", "missing_alpha")]
    assert result.orders.is_empty()
    (restored.path / "0-entry_decisions.parquet").write_bytes(b"changed")
    with pytest.raises(ResearchError, match="checksum"):
        result.scan_table("entry_decisions")
    with pytest.raises(ResearchError, match="checksum"):
        other.load_run(restored.run_id)


def test_quiet_account_publishes_an_empty_queryable_decision_table(tmp_path):
    app, options = _market(tmp_path, {"A": [10, 10]})
    strategy = catalog(tmp_path, PRICES, """
        from research import Alpha
        strategy = Strategy("test", timeframe="15m")
        strategy.buy_when(Alpha("p") > 100)
        @strategy.portfolio_management()
        def rank(ctx):
            raise AssertionError("no signals to prioritize")
    """).resolve("test")
    run = app.backtest(**options, strategies=[strategy], report_mode="standard")
    result, = app.load_run(run.run_id).results
    assert result.metadata["entry_summary"] == dict(
        candidates=0, selected=0, attempted=0, filled=0, rejected=0, skipped=0, skip_reasons={})
    assert result.scan_table("entry_decisions").select("rank", "symbol", "status").collect().is_empty()
