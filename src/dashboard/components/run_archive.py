"""Transfer complete saved results without buffering large ledgers in Streamlit."""

from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from dashboard.state.simulation import scoped_download
from research import ResearchError
from research.run_archive import export_run, summary_csv


_BROWSER_MIB = 128


def _download(root, run_id):
    """Only invoked on a browser download, never on a strategy selection."""
    with TemporaryDirectory() as directory:
        path = export_run(root, run_id, Path(directory) / "backtest.zip")
        return path.read_bytes()


def run_downloads(run, ui):
    root, run_id = run.path.parent, run.run_id
    filename = f"backtest-{run_id}.zip"
    # Streamlit buffers downloads in memory even when generation is deferred.
    # The archive stores the already compressed Parquet files as-is.
    size = sum(path.stat().st_size for path in run.path.iterdir()
               if path.suffix in {".parquet", ".json", ".sha256"})
    small = size < _BROWSER_MIB * 1024**2
    with ui.container(horizontal=True):
        ui.download_button("Download strategy summary CSV", scoped_download(partial(summary_csv, run)),
                           file_name=f"strategy-summary-{run_id}.csv", mime="text/csv",
                           key=f"summary-download-{run_id}", on_click="ignore")
        if small:
            ui.download_button("Download full run ZIP", scoped_download(partial(_download, root, run_id)),
                               file_name=filename, mime="application/zip",
                               key=f"run-download-{run_id}", on_click="ignore")
    ui.caption("The ZIP includes every strategy, the summary, settings, warnings and all result tables. "
               "Reopen it from Saved runs → Import backtest ZIP.")
    if small:
        return

    amount = f"{size / 1024**3:.2f} GiB" if size >= 1024**3 else f"{size / 1024**2:.0f} MiB"
    with ui.form(f"save-run-{run_id}", border=False):
        ui.caption(f"This run is about {amount}. Save it directly on the dashboard computer "
                   "to keep the ZIP out of browser memory.")
        destination = ui.text_input("ZIP file path", value=str(Path.home() / "Downloads" / filename),
                                    key=f"export-path-{run_id}")
        if ui.form_submit_button("Save full run ZIP"):
            try:
                path = Path(destination.strip()).expanduser()
                if path.suffix.lower() != ".zip":
                    raise ResearchError("Enter a file path ending in .zip.")
                with ui.spinner("Checking results and writing the ZIP…"):
                    export_run(root, run_id, path)
                ui.success("Saved all strategies.")
                ui.code(str(path.resolve()))
            except (ResearchError, OSError, RuntimeError, ValueError) as error:
                ui.error(str(error))


def import_controls(research, ui):
    with ui.expander("Import backtest ZIP"):
        ui.caption("Restore a trusted ZIP to Saved runs. No strategy files or market data are needed. "
                   "An identical run will reopen. Existing results will never be replaced.")
        with ui.form("import-run", border=False):
            upload = ui.file_uploader("Upload ZIP", type=["zip"], max_upload_size=_BROWSER_MIB)
            path = ui.text_input("Or enter a local ZIP path", key="import-run-path",
                                 help="For large files, enter the path on the computer running this dashboard.")
            if not ui.form_submit_button("Import and open"):
                return None
        if (upload is not None) == bool(path.strip()):
            ui.error("Choose either an upload or a local ZIP path.")
            return None
        try:
            with ui.spinner("Verifying all results and restoring the run…"):
                run = research.import_run(upload if upload is not None else path.strip())
        except (ResearchError, OSError, RuntimeError, ValueError) as error:
            ui.error(str(error))
            return None
        ui.success(f"Opened run {run.run_id}.")
        return run
