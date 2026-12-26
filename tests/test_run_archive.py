"""A portable snapshot must restore every account without needing its source data."""

import csv
from hashlib import sha256
from io import BytesIO
import json
import stat
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

import polars as pl
import pytest

from research import ResearchError
from research.run_archive import export_run, import_run, summary_csv
from research.runs import list_runs, load_run, save_run
from test_research_runs_review import manifest, result
from test_strategy_ranking import _result


def test_full_archive_restores_ranked_accounts_and_all_ledgers(tmp_path):
    first = _result("other", "95.00000000000001", source="no/longer/present.py")
    first.factor_values = pl.DataFrame({"symbol": ["AAPL"], "score": [0.5]})
    first.rebalances = pl.DataFrame({"rebalance_id": ["r-1"]})
    first.targets = pl.DataFrame({"symbol": ["AAPL"], "target_weight": [1.0]})
    first.positions = pl.DataFrame({"quantity_exact": ["12.34567890"]})
    details = [{"timeframe": "1d"}, {"timeframe": "1h", "stale_positions": {"AAPL": {"price": 13}}}]
    document = dict(manifest(), mode="batch", strategy_runs=details,
                    warnings=[{"code": "test", "message": "A warning"}])
    saved = save_run(tmp_path / "source", [first, result()], document)
    (saved.path / "unrelated.txt").write_text("Private note")
    destination = tmp_path / "downloads" / "test.zip"
    root = tmp_path / "restored"
    with patch.object(pl, "read_parquet", side_effect=AssertionError("eager table read")):
        assert export_run(saved.path.parent, saved.run_id, destination) == destination
        with ZipFile(destination) as archive:
            assert "unrelated.txt" not in archive.namelist()
            summary = archive.read("strategy_summary.csv")
            assert summary == summary_csv(saved)
            rows = list(csv.DictReader(summary.decode().splitlines()))
            assert [(r["rank"], r["result_index"], r["timeframe"], r["stale_positions"]) for r in rows] == [
                ("1", "1", "1h", "1"), ("2", "0", "1d", "0")]
            assert rows[1]["total_pnl_exact"] == "-4.99999999999999"
            assert float(rows[1]["max_drawdown_pct"]) == pytest.approx(5)
        restored = import_run(root, destination)
    assert restored.path == root / saved.run_id
    assert restored.created_at == saved.created_at
    assert restored.manifest == saved.manifest
    assert restored.comparison.equals(saved.comparison)
    assert list_runs(root) == list_runs(saved.path.parent)
    for path in restored.path.iterdir():
        assert path.read_bytes() == (saved.path / path.name).read_bytes()
    for original, copy, account in zip(saved.results, restored.results, saved.manifest["results"], strict=True):
        assert original.metrics == copy.metrics
        assert original.settings == copy.settings
        for name in account["files"]:
            assert getattr(original, name).equals(getattr(copy, name))
    assert load_run(root, saved.run_id).comparison.equals(saved.comparison)
    before = restored.path.stat()
    assert import_run(root, destination).run_id == saved.run_id
    assert restored.path.stat().st_ino == before.st_ino


def test_single_account_csv_keeps_nested_metrics_and_escapes_spreadsheet_formulas(tmp_path):
    item = _result("=1+1", 99)
    item.metrics["other"] = {"x": [1, 2]}
    item.metrics["total_pnl_exact"] = "-1.0"
    saved = save_run(tmp_path, [item], manifest())
    row, = csv.DictReader(summary_csv(saved).decode().splitlines())
    assert row["strategy"] == "'=1+1"
    assert row["total_pnl_exact"] == "-1.0"
    assert json.loads(row["other"]) == {"x": [1, 2]}
    assert saved.comparison["strategy"][0] == "=1+1"


def test_entry_totals_do_not_replace_custom_metrics_in_ranked_csv(tmp_path):
    custom = _result("legacy", 99)
    custom.metadata["entry_summary"] = {"bought": 2}
    custom.metrics.update(entry_filled=17, entry_summary_filled=18, entry_skip_reasons="legacy metric")
    legacy = save_run(tmp_path, [custom], manifest())
    row, = csv.DictReader(summary_csv(legacy).decode().splitlines())
    assert row["entry_filled"] == "17" and "entry_candidates" not in row

    managed = _result("ranked", 110)
    managed.metadata.update(simultaneous_entry_priority="entry_policy", report_mode="research",
                            entry_summary=dict(candidates=3, selected=2, attempted=2, filled=1,
                                               rejected=1, skipped=1, skip_reasons={"policy_excluded": 1}))
    saved = save_run(tmp_path, [custom, managed], dict(manifest(), report_mode="research"))
    archive = export_run(tmp_path, saved.run_id, tmp_path / "mixed.zip")
    with ZipFile(archive) as source:
        rows = csv.DictReader(source.read("strategy_summary.csv").decode().splitlines())
        ranked, old = rows
    assert (ranked["strategy"], old["strategy"]) == ("ranked", "legacy")
    assert (old["entry_filled"], old["entry_summary_filled"]) == ("17", "18")
    assert old["entry_skip_reasons"] == "legacy metric"
    assert old["entry_candidates"] == old["entry_summary_filled_2"] == old["entry_summary_skip_reasons"] == ""
    assert (ranked["entry_candidates"], ranked["entry_summary_filled_2"], ranked["entry_filled"]) == ("3", "1", "")
    assert json.loads(ranked["entry_summary_skip_reasons"]) == {"policy_excluded": 1}


@pytest.fixture
def snapshot(tmp_path):
    saved = save_run(tmp_path / "source", [result()], manifest())
    archive = export_run(saved.path.parent, saved.run_id, tmp_path / "run.zip")
    return saved, archive


def test_seekable_upload_streams_all_large_members(snapshot, tmp_path, monkeypatch):
    saved, archive = snapshot
    upload = BytesIO(archive.read_bytes())
    read = ZipFile.read

    def small_member_only(self, name):
        assert name == "manifest.sha256"
        return read(self, name)

    monkeypatch.setattr(ZipFile, "read", small_member_only)
    restored = import_run(tmp_path / "restored", upload)
    assert restored.manifest == saved.manifest
    assert not upload.closed


def _edit(archive, change):
    with ZipFile(archive) as source:
        contents = {name: source.read(name) for name in source.namelist()}
    document = json.loads(contents["manifest.json"])
    if change == "missing":
        del contents["0-orders.parquet"]
    elif change == "extra":
        contents["../outside"] = b"unexpected"
    elif change == "link":
        info = ZipInfo("0-orders.parquet")
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        contents[info] = contents.pop(info.filename)
    elif change == "table":
        contents["0-orders.parquet"] += b"damage"
    elif change == "manifest":
        contents["manifest.json"] += b" "
    else:
        info = document["results"][0]["files"]["orders"]
        if change == "path":
            info["path"] = "../outside"
        elif change == "null_digest":
            info["sha256"] = None
        elif change in ("bad_parquet", "missing_valuation"):
            if change == "missing_valuation":
                info = document["results"][0]["files"]["equity"]
                data = BytesIO()
                pl.DataFrame({"equity": [100.0]}).write_parquet(data)
                contents[info["path"]] = data.getvalue()
            else:
                contents[info["path"]] = b"not a table"
            info["sha256"] = sha256(contents[info["path"]]).hexdigest()
        elif change == "metadata":
            document["results"][0]["metadata"] = None
        elif change == "id":
            document["run_id"] = "../outside"
        elif change == "settings":
            document["results"][0]["settings"]["initial_cash"] = "-1"
        elif change == "conflict":
            document["warnings"] = [{"code": "changed"}]
        contents["manifest.json"] = json.dumps(document).encode()
        contents["manifest.sha256"] = sha256(contents["manifest.json"]).hexdigest().encode()
    with ZipFile(archive, "w") as target:
        for name, value in contents.items():
            target.writestr(name, value)


@pytest.mark.parametrize("change", ["missing", "extra", "link", "table", "manifest", "path",
                                    "null_digest", "bad_parquet", "id", "settings", "metadata", "missing_valuation"])
def test_invalid_archives_never_publish_or_escape(snapshot, tmp_path, change):
    _, archive = snapshot
    _edit(archive, change)
    root = tmp_path / "restored"
    with pytest.raises(ResearchError):
        import_run(root, archive)
    assert not list(root.iterdir())
    assert not (tmp_path / "outside").exists()


@pytest.mark.parametrize("change", ["table", "conflict"])
def test_identical_id_never_skips_validation_or_overwrites_existing_run(snapshot, change):
    saved, archive = snapshot
    _edit(archive, change)
    with pytest.raises(ResearchError, match="checksum|already exists"):
        import_run(saved.path.parent, archive)
    assert load_run(saved.path.parent, saved.run_id).manifest == saved.manifest


def test_duplicate_member_and_oversized_manifest_rejected_before_publication(snapshot, tmp_path, monkeypatch):
    _, archive = snapshot
    root = tmp_path / "restored"
    monkeypatch.setattr("research.run_archive._MAX_MANIFEST_BYTES", 10)
    with pytest.raises(ResearchError, match="metadata limit"):
        import_run(root, archive)
    with ZipFile(archive, "a") as out, pytest.warns(UserWarning, match="Duplicate"):
        out.writestr("0-orders.parquet", b"duplicate")
    with pytest.raises(ResearchError, match="Duplicate"):
        import_run(root, archive)
    assert not list(root.iterdir())


def test_failed_export_cleans_up_and_never_replaces_files(snapshot, tmp_path):
    saved, archive = snapshot
    content = archive.read_bytes()
    with pytest.raises(ResearchError, match="already exists"):
        export_run(saved.path.parent, saved.run_id, archive)
    assert archive.read_bytes() == content
    (saved.path / "0-orders.parquet").write_bytes(b"damage")
    destination = tmp_path / "exports" / "partial.zip"
    with pytest.raises(ResearchError, match="checksum"):
        export_run(saved.path.parent, saved.run_id, destination)
    assert not list(destination.parent.iterdir())
