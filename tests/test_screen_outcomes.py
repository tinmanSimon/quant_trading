"""Forward outcomes use the original screen clock, eligibility pool, and verified market units."""

from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

from data_pipeline import DataRequest
from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import ResearchError
from research.simulation import Simulator
from test_screening import _at, _plan, _save, research


def _study(research, plan, tickers, **kwargs):
    return research.screen_history([plan], start=_at(2, 21), end=_at(3, 21), tickers=tickers, **kwargs)


def test_entry_and_all_returns_use_real_prices_and_same_time_eligible_pool(research, tmp_path):
    stamps = [_at(2), _at(3), _at(4), _at(5)]
    frame = pl.DataFrame({"timestamp": stamps, "symbol": "A", "volume": 100.,
                          "open": [8., 10., 11., 12.], "high": [8., 10., 14., 12.],
                          "low": [8., 10., 9., 7.], "close": [8., 10., 12., 8.]})
    raw = research.pipeline.ingest_frame(DataRequest("A", _at(2), _at(6), "1d", "yahoo"), frame).raw
    _save(research, "B", [8, 8, 4, 4])
    _save(research, "LATE", [50], stamps=[_at(4)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 9)')
    history = _study(research, plan, ["A", "B", "LATE"])
    report = history.performance([1, 2, 3], as_of=_at(5, 21))
    assert report.rows["status"].to_list() == ["complete", "complete", "pending"]
    row = report.rows.row(0, named=True)
    assert row["eligible"] == row["universe_count"] == 2
    assert row["return"] == pytest.approx(0.2)
    assert row["universe_return"] == pytest.approx(-0.15)
    assert row["excess_return"] == pytest.approx(0.35)
    assert row["favorable"] == pytest.approx(0.4) and row["adverse"] == pytest.approx(-0.1)
    assert report.rows["adverse"][1] == pytest.approx(-0.3)
    assert report.summary["positive_rate"].to_list() == [1., 0., None]
    assert report.summary["median_return"][1] == pytest.approx(-0.2)
    next_open = history.performance([1], sample="all", entry="next_open", group_by=("ticker", "period"))
    assert next_open.summary["period"].item() == "2024-01"
    assert next_open.rows["return"].item() == pytest.approx(12 / 11 - 1)
    replacement = research.pipeline.read_dataset(raw.dataset_id).with_columns(pl.col("open", "high", "low", "close") + 1)
    research.pipeline.store.replace_raw(raw.dataset_id, replacement, confirm=raw.dataset_id)
    revised = history.performance([1])
    assert revised.rows["status"].item() == "revised"
    assert revised.summary["mean_return"].item() is None


def test_gaps_do_not_shorten_windows_or_create_zero_returns(research, tmp_path):
    _save(research, "A", [10, 12, 20], stamps=[_at(2), _at(3), _at(5)])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 11)')
    history = _study(research, plan, ["A"])
    result = history.performance([1, 2], as_of=_at(5, 21))
    assert result.rows["status"].to_list() == ["missing", "missing"]
    assert result.rows["return"].to_list() == [None, None]
    assert history.performance([1], as_of=_at(2, 21)).rows.is_empty()
    assert history.performance([1], sample="all", as_of=_at(3, 21)).rows["status"].item() == "pending"


def test_disjoint_data_completes_pending_outcome_but_replacements_require_new_proof(research, tmp_path):
    source = _save(research, "A", [8, 10])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 9)')
    history = _study(research, plan, ["A"])
    _save(research, "A", [12], stamps=[_at(4)])
    live = history.performance([1], as_of=_at(4, 21))
    assert live.rows["return"].item() == pytest.approx(0.2)
    assert live.rows.select("entry_at", "exit_at").row(0) == (_at(3, 21), _at(4, 21))
    assert _study(research, plan, ["A"]).revisions.height == 2
    data = research.pipeline.read_dataset(source.dataset_id).with_columns(pl.col("volume") + 5)
    research.pipeline.store.replace_raw(source.dataset_id, data, confirm=source.dataset_id)
    assert history.performance([1]).rows["status"].item() == "revised"
    refreshed = _study(research, plan, ["A"])
    assert refreshed.performance([1]).rows["return"].item() == pytest.approx(0.2)
    assert refreshed.revisions.height == 4
    assert _study(research, plan, ["A"]).revisions.height == 4


def test_simulation_after_restart_cannot_read_active_replacement_or_future_bars(research, tmp_path):
    source = _save(research, "A", [8, 10, 12, 20])
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 9)')
    simulator = Simulator(research)
    run = simulator.start(start=_at(2, 21), layer="raw", provider="yahoo")
    run = simulator.advance(run, 1, "day")
    study = _study(simulator.research(run), plan, ["A"])
    assert study.performance([1]).rows["status"].item() == "pending"
    with pytest.raises(ResearchError, match="clock"):
        study.performance([1], as_of=_at(4, 21))
    data = research.pipeline.read_dataset(source.dataset_id).with_columns(pl.col("open", "high", "low", "close") + 10)
    research.pipeline.store.replace_raw(source.dataset_id, data, confirm=source.dataset_id)
    advanced = simulator.research(simulator.advance(run, 1, "day"))
    restored = advanced.load_screen_history(study.history_id)
    prices = restored.performance([1, 2]).rows
    assert prices["return"].to_list() == [pytest.approx(0.2), None]
    assert prices["status"].to_list() == ["complete", "pending"]


def test_intraday_horizons_distinguish_next_bar_and_next_session_early_close(research, tmp_path):
    last = datetime(2024, 7, 2, 20, tzinfo=UTC)
    stamps = [last - timedelta(hours=1, minutes=30), last - timedelta(minutes=30)]
    stamps += [datetime(2024, 7, 3, 13, 30, tzinfo=UTC) + timedelta(hours=h) for h in range(4)]
    _save(research, "A", [10, 12, 13, 14, 15, 17], timeframe="1h", stamps=stamps)
    plan = _plan(tmp_path, 's.filter(Alpha("price") > 0)', timeframe="1h", alphas='alphas.add("price", "close", "1h")')
    close = last - timedelta(minutes=30)
    study = research.screen_history([plan], start=close, end=close, tickers=["A"])
    assert study.performance([1], sample="all", horizon_unit="bars").rows["return"].item() == pytest.approx(0.2)
    bell = datetime(2024, 7, 3, 17, tzinfo=UTC)
    assert study.performance([1], sample="all", as_of=bell).rows["return"].item() == pytest.approx(0.7)
    before = study.performance([1], sample="all", as_of=bell - timedelta(seconds=1))
    assert before.rows["status"].item() == "pending"


def test_adjusted_outcomes_use_pinned_starting_units(research, tmp_path):
    provider = "verified-import"
    raw = _save(research, "A", [100, 102, 104, 52], provider=provider)
    snapshot = ActionSnapshot(
        "test", _at(31).date(), _at(31),
        (ActionCoverage("A", _at(1).date(), _at(31).date(), source_basis="unadjusted", security_id="A"),),
        (CorporateAction("later", "A", "forward_split", _at(5, 5), share_ratio=2., security_id="A"),))
    adjusted = research.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot)])
    simulator = Simulator(research)
    run = simulator.start(start=_at(2, 21), layer="processed", provider=provider)
    view = simulator.research(simulator.advance(run, 3, "day"))
    plan = _plan(tmp_path, 's.filter(Alpha("daily") > 101)')
    study = _study(view, plan, ["A"], pipeline_ids={"1d": adjusted.pipeline_id}, research_mode="adjusted_price")
    row = study.performance([2]).rows.row(0, named=True)
    assert row["entry_price"] == 102 and row["exit_price"] == 104
    assert row["return"] == pytest.approx(104 / 102 - 1)
