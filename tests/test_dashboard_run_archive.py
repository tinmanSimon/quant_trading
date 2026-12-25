"""Portable backtests work from the results page and an empty Saved runs store."""

from io import BytesIO
from zipfile import ZipFile

import streamlit as st
from streamlit.testing.v1 import AppTest

from dashboard.components import run_archive
from dashboard.pages import runs
from research import Research
from research.cli import main
from research.runs import save_run
from test_research_runs_review import manifest, result


def _open(research, monkeypatch):
    monkeypatch.setattr(runs, "_test_research", research, raising=False)
    return AppTest.from_string(
        "from dashboard.pages.runs import _runs_page, _test_research\n_runs_page(_test_research)"
    ).run()


def _submit(view, label):
    next(b for b in view.button if b.label == label).click().run()
    assert not view.exception


def test_downloads_are_deferred_and_include_every_account(tmp_path, monkeypatch):
    research = Research(tmp_path / "data", tmp_path / "runs")
    saved = save_run(research.runs_dir, [result(), result()], manifest())
    downloads = {}

    def capture(label, data, **kwargs):
        assert callable(data) and kwargs["on_click"] == "ignore"
        downloads[kwargs["mime"]] = data

    monkeypatch.setattr(st, "download_button", capture)
    view = _open(research, monkeypatch)
    assert not view.error and not view.exception
    view.selectbox(key=f"result-{saved.run_id}").set_value(1).run()
    zip_bytes = downloads["application/zip"]()
    with ZipFile(BytesIO(zip_bytes)) as archive:
        assert archive.read("strategy_summary.csv") == downloads["text/csv"]()
        assert {"0-orders.parquet", "1-orders.parquet"} <= set(archive.namelist())
    target = Research(tmp_path / "empty", tmp_path / "other")
    view = _open(target, monkeypatch)
    view.file_uploader[0].upload("comparison.zip", zip_bytes, "application/zip")
    _submit(view, "Import and open")
    assert not view.error and view.selectbox(key="open-saved-run").value == saved.run_id
    assert len(view.selectbox(key=f"result-{saved.run_id}").options) == 2
    restored = target.load_run(saved.run_id)
    assert saved.comparison.equals(restored.comparison)


def test_large_run_path_and_import_into_empty_store(tmp_path, monkeypatch):
    # Exercise the disk-only UI with a tiny real run.
    source = Research(tmp_path / "data", tmp_path / "source")
    saved = save_run(source.runs_dir, [result()], manifest())
    destination = tmp_path / "new folder" / "snapshot.zip"
    monkeypatch.setattr(run_archive, "_BROWSER_MIB", 1)
    (saved.path / "unrelated.parquet").write_bytes(b"x" * 2**20)
    view = _open(source, monkeypatch)
    assert not view.error and not view.exception
    assert [b.label for b in view.get("download_button")] == ["Download strategy summary CSV"]
    view.text_input(key=f"export-path-{saved.run_id}").set_value(str(destination))
    _submit(view, "Save full run ZIP")
    assert not view.error and destination.is_file()
    _submit(view, "Save full run ZIP")
    assert "already exists" in view.error[0].value

    target = Research(tmp_path / "empty", tmp_path / "target")
    view = _open(target, monkeypatch)
    assert not target.list_runs()
    view.text_input(key="import-run-path").set_value(str(destination))
    _submit(view, "Import and open")
    assert not view.error and view.selectbox(key="open-saved-run").value == saved.run_id
    assert len(view.get("plotly_chart")) == 2
    assert target.load_run(saved.run_id).results[0].orders.equals(saved.results[0].orders)


def test_import_opens_older_run_and_a_bad_zip_does_not_hide_results(tmp_path, monkeypatch):
    research = Research(tmp_path / "empty", tmp_path / "target")
    archive = tmp_path / "snapshot.zip"
    old = save_run(tmp_path / "source", [result()], manifest())
    newer = save_run(research.runs_dir, [result()], manifest())
    args = ["--data-dir", str(tmp_path / "empty"), "--runs-dir"]
    assert main([*args, str(old.path.parent), "export-run", old.run_id, str(archive)]) == 0
    view = _open(research, monkeypatch)
    assert view.selectbox(key="open-saved-run").value == newer.run_id
    view.text_input(key="import-run-path").set_value(str(archive))
    _submit(view, "Import and open")
    assert not view.error and view.selectbox(key="open-saved-run").value == old.run_id
    assert main([*args, str(research.runs_dir), "import-run", str(archive)]) == 0
    archive.write_bytes(b"damaged")
    _submit(view, "Import and open")
    assert view.error and view.selectbox(key="open-saved-run").value == old.run_id
    assert len(research.list_runs()) == 2
