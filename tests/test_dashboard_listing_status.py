"""Snapshot-specific delistings are display-only and never enter a simulation."""

from dataclasses import replace
from datetime import UTC, date, datetime
import json
from pathlib import Path

import pytest

from dashboard.components.listing_status import listing_dates
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research import Research
from research.simulation import Simulator
from test_dashboard_processed_backtest import _open, _source


@pytest.fixture
def listing_workspace(tmp_path):
    research = Research(tmp_path / "data", tmp_path / "runs")
    symbols = ["ABC_2024", "ABC_2025", "XYZ"]
    reference = date(2024, 1, 9)
    snapshot = ActionSnapshot("massive", reference, datetime(2024, 1, 10, tzinfo=UTC), tuple(
        ActionCoverage(s, date(2024, 1, 1), reference, source_basis="unadjusted", security_id=s)
        for s in symbols), ())
    items = [research.pipeline.process(_source(research, s, provider="massive").dataset_id,
                                       processors=[AdjustCorporateActions(snapshot)]) for s in symbols]
    path = tmp_path / "data" / "metadata" / "listing_status" / f"{snapshot.checksum}.csv"
    path.parent.mkdir()
    path.write_text(
        "ticker,local_symbol,start,end,delisted_on,otc_start,classification,include,notes\n"
        "ABC,ABC_2024,,,2024-01-08,2024-01-09,OTC,1,\n"
        "ABC,ABC_2025,,,2025-03-20,,excluded,0,\n"
        "XYZ,XYZ,,,2024-01-09,,delisted,1,\n", encoding="utf-8")
    return research, items, path


def test_listing_dates_follow_processed_series_and_selected_backtest_tickers(listing_workspace, monkeypatch):
    research, _, path = listing_workspace
    app = _open(monkeypatch, research)
    app.sidebar.radio[0].set_value("Market data").run()
    assert not any("Delisted on" in c.value for c in app.caption)
    app.radio(key="browse-layer").set_value("processed").run()
    assert not app.exception and not app.error
    assert f"snapshot {path.stem[:12]}" in app.selectbox(key="browse-series").options[0]
    assert any("Delisted on 2024-01-08 · First known OTC date 2024-01-09" in c.value for c in app.caption)
    app.selectbox(key="browse-symbol").set_value("ABC_2025").run()
    assert not any("Delisted on" in c.value for c in app.caption)
    app.selectbox(key="browse-symbol").set_value("XYZ").run()
    assert any(c.value == "Delisted on 2024-01-09" for c in app.caption)

    app.sidebar.radio[0].set_value("Backtest").run()
    assert not any("Delisted on" in table.value for table in app.dataframe)
    app.radio(key="backtest-layer").set_value("processed").run()
    assert not app.exception and not app.error
    assert f"snapshot {path.stem[:12]}" in app.selectbox(key="backtest-pipeline").options[0]
    flags = next(table.value for table in app.dataframe if "Delisted on" in table.value)
    assert flags["Ticker"].tolist() == ["ABC_2024"]
    app.text_input(key="backtest-extra").set_value("XYZ").run()
    flags = next(table.value for table in app.dataframe if "Delisted on" in table.value)
    assert flags["Ticker"].tolist() == ["ABC_2024", "XYZ"]
    assert app.multiselect(key="backtest-tickers").value == ["ABC_2024"]
    assert not app.button(key="backtest-submit").disabled


def test_historic_simulation_does_not_read_listing_status(listing_workspace, monkeypatch):
    research, items, path = listing_workspace
    simulator = Simulator(research)
    run = simulator.start(layer="processed", provider="massive", tickers=["ABC_2024"],
                          start=datetime(2024, 1, 5, 21, tzinfo=UTC))
    original = Path.open

    def check_open(self, *args, **kwargs):
        assert self != path, "Reading future listing dates in a simulation"
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", check_open)
    assert listing_dates(simulator.research(run), items) == {}
    app = _open(monkeypatch, research)
    assert not any("Delisted on" in table.value for table in app.dataframe)
    app.sidebar.radio[0].set_value("Market data").run()
    assert not app.exception and not app.error
    assert not any("Delisted on" in c.value for c in app.caption)


def test_untrusted_or_unrelated_snapshot_paths_are_ignored(listing_workspace, monkeypatch):
    research, items, path = listing_workspace
    first = items[0]
    assert listing_dates(research, items)["ABC_2024"] == (date(2024, 1, 8), date(2024, 1, 9))
    other = replace(first, adjustment_json=json.dumps({"snapshot_checksum": "f" * 64}))
    assert not listing_dates(research, [other])
    assert not listing_dates(research, [first, other])
    assert not listing_dates(research, [replace(first, active=False)])
    redirected = path.with_name("f" * 64 + ".csv")
    redirected.symlink_to(path)
    assert not listing_dates(research, [other])
    monkeypatch.setattr(Path, "resolve", lambda *args: pytest.fail("Invalid checksum reached path resolution"))
    unsafe = replace(first, adjustment_json=json.dumps({"snapshot_checksum": "../other"}))
    assert not listing_dates(research, [unsafe])
