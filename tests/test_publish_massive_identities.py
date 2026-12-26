"""Publish disjoint Massive identities without replacing source or processed data."""

import csv
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
import runpy

import polars as pl
import pytest

from data_pipeline import DataPipeline, DataQuery, DataRequest
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.corporate_actions.cache import MassiveActionCache
from data_pipeline.corporate_actions.providers.massive import NY
from data_pipeline.processing import ScalePrices
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions


scripts = Path(__file__).parents[1] / "scripts"
publisher = runpy.run_path(str(scripts / "publish_massive_identities.py"))
publish = publisher["publish"]
header = "ticker,local_symbol,start,end,delisted_on,otc_start,classification,include,notes\n"


def _mapping(tmp_path, rows):
    path = tmp_path / "windows.csv"
    path.write_text(header + rows, encoding="utf-8")
    return publisher["load_map"](path)


def _raw(app, symbol, tf="1d"):
    stamps = [datetime(2026, 12, day, tzinfo=UTC) for day in (1, 2, 3, 4)]
    frame = pl.DataFrame({"timestamp": stamps, "symbol": symbol, "open": 10., "high": 12.,
                          "low": 9., "close": 10., "volume": [1., 2., 3., 4.]})
    request = DataRequest(symbol, stamps[0], stamps[-1] + timedelta(days=1), tf, "massive")
    return app.ingest_frame(request, frame).raw


def test_plan_publish_and_resume_use_ny_intraday_dates_and_utc_daily_labels(tmp_path):
    app = DataPipeline(tmp_path / "data")
    daily = _raw(app, "ABC")
    intraday = _raw(app, "ABC", "15m")
    _raw(app, "GEw")
    _raw(app, "GEW")
    prior = app.process(daily.dataset_id, processors=[ScalePrices(2)], adjust_corporate_actions=False)
    originals = app.list_datasets(DataQuery(layer="raw"))
    mapping = _mapping(tmp_path, "ABC,ABC_OLD,,2026-12-01,,,,1,\n"
                                "ABC,ABC_HOLD,2026-12-02,2026-12-02,,,,0,\n"
                                "ABC,ABC_NEW,2026-12-03,,,,,1,\n"
                                "GEw,GE_WI,,,,,,1,\n")
    output = tmp_path / "manifest"
    expected = {"1d": {"ABC_OLD", "ABC_NEW", "GE_WI", "GEW"}, "15m": {"ABC_OLD", "ABC_NEW"}}
    assert publish(app, mapping, output) == expected
    assert app.list_datasets(DataQuery(layer="raw")) == originals
    assert publish(app, mapping, output, commit=True) == expected
    published = app.list_datasets(DataQuery(layer="raw"))
    assert len(published) == len(originals) + 5
    assert all(item in published for item in originals)
    assert app.list_datasets(DataQuery(layer="processed")) == [prior]
    with (output / "aliases-published.csv").open(newline="") as file:
        rows = list(csv.DictReader(file))
    assert sum(row["status"] == "excluded" for row in rows) == 2
    for row in rows:
        if row["status"] == "excluded":
            assert row["alias_id"] == "" and row["local_symbol"] == "ABC_HOLD"
            continue
        alias = app.get_metadata(row["alias_id"])
        source = app.get_metadata(row["source_id"])
        assert alias.quality.provider_version == publisher["PREFIX"] + source.dataset_id
        assert row["alias_sha256"] == alias.checksum_sha256
        assert row["source_sha256"] == source.checksum_sha256
        frame = app.read_dataset(alias.dataset_id)
        assert frame["symbol"].unique().to_list() == [row["local_symbol"]]
        if row["ticker"] == "GEw":
            assert alias.request.symbol == "GE_WI"
        elif source == daily:
            assert frame["volume"].to_list() == ([1.] if row["local_symbol"] == "ABC_OLD" else [3., 4.])
        else:
            # The midnight UTC 15m bar belongs to the preceding New York day.
            assert source == intraday
            assert frame["volume"].to_list() == ([1., 2.] if row["local_symbol"] == "ABC_OLD" else [4.])
    assert publish(app, mapping, output, commit=True) == expected
    assert app.list_datasets(DataQuery(layer="raw")) == published


def test_pinned_split_only_adjusts_the_later_issuer(tmp_path):
    app = DataPipeline(tmp_path / "data")
    original = _raw(app, "ABC")
    windows = _mapping(tmp_path, "ABC,ABC_OLD,,2026-12-02,,,,1,\nABC,ABC_NEW,2026-12-03,,,,,1,\n")
    publish(app, windows, tmp_path / "manifest", commit=True)
    coverage = ActionCoverage("ABC", date(2026, 12, 1), date(2026, 12, 24),
                              source_basis="unadjusted", security_id="massive:ABC")
    split = CorporateAction("split", "ABC", "forward_split", datetime(2026, 12, 4, tzinfo=NY),
                            security_id="massive:ABC", share_ratio=2., price_factor=.5)
    source = ActionSnapshot("massive", coverage.end, datetime(2026, 12, 25, tzinfo=UTC), (coverage,), (split,))
    segment = runpy.run_path(str(scripts / "segment_massive_actions.py"))["segment"]
    snapshot, _ = segment(source, (tmp_path / "windows.csv").read_bytes())
    assert MassiveActionCache(app.store.data_dir).seed(snapshot) == 0
    groups = {item.request.symbol: [item.dataset_id] for item in app.list_datasets(DataQuery(layer="raw"))}
    report = app.process_many(groups, processors=[AdjustCorporateActions(snapshot)], adjust_corporate_actions=False)
    results = {r["symbol"]: r for r in report["results"]}
    assert results["ABC"]["status"] == "Failed"
    assert results["ABC"]["input_ids"] == [original.dataset_id]
    old = app.read_dataset(results["ABC_OLD"]["dataset_id"])
    new = app.read_dataset(results["ABC_NEW"]["dataset_id"])
    assert old["close"].to_list() == [10., 10.] and old["volume"].to_list() == [1., 2.]
    assert new["close"].to_list() == [5., 10.] and new["volume"].to_list() == [6., 4.]


@pytest.mark.parametrize("rows", [
    "ABC,A,,2026-12-02,,,,1,\nABC,B,2026-12-02,,,,,1,\n",
    "ABC,ABC,,2026-12-02,,,,1,\n",
    "ABC,A,,,,,,1,\nXYZ,A,,,,,,1,\n",
    "ABC,XYZ,,,,,,1,\nXYZ,B,,,,,,1,\n",
    "ABC,Abc,,,,,,1,\n",
])
def test_mapping_rejects_overlaps_and_ambiguous_names(tmp_path, rows):
    with pytest.raises(ValueError):
        _mapping(tmp_path, rows)


def test_unassigned_bars_and_vendor_name_conflicts_fail_the_dry_run(tmp_path):
    app = DataPipeline(tmp_path / "data")
    _raw(app, "ABC")
    _raw(app, "XYZ")
    output = tmp_path / "manifest"
    with pytest.raises(ValueError, match="Unassigned input bars"):
        publish(app, _mapping(tmp_path, "ABC,ABC_OLD,,2026-12-02,,,,1,\n"), output)
    with pytest.raises(ValueError, match="conflicts with vendor data"):
        publish(app, _mapping(tmp_path, "ABC,XYZ,,,,,,1,\n"), output)
    assert len(app.list_datasets(DataQuery(layer="raw"))) == 2


def test_changed_window_cannot_overwrite_a_published_alias(tmp_path):
    app = DataPipeline(tmp_path / "data")
    _raw(app, "ABC")
    full = _mapping(tmp_path, "ABC,ABC_OLD,,,,,,1,\n")
    output = tmp_path / "manifest"
    publish(app, full, output, commit=True)
    prior = app.list_datasets(DataQuery(layer="raw"))
    changed = _mapping(tmp_path, "ABC,ABC_OLD,,2026-12-02,,,,1,\nABC,ABC_NEW,2026-12-03,,,,,1,\n")
    with pytest.raises(ValueError, match="Conflicting local revision"):
        publish(app, changed, output, commit=True)
    assert app.list_datasets(DataQuery(layer="raw")) == prior
