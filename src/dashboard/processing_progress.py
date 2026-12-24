"""Cooperative progress and cancellation on Streamlit's script thread."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from .fetch_progress import _duration


def show_interruption(ui, scope):
    """A Streamlit Stop or rerun can unwind process_many before it returns."""
    last = ui.session_state.pop("processing-active:" + scope, None)
    if not last:
        return
    title = "Preview" if last["preview"] else "Processing"
    message = (f"{title} interrupted. Last update showed {last['completed']:,} of "
               f"{last['total']:,} tickers complete.")
    if not last["preview"]:
        message += (" Saved outputs are retained. Run Process and save with the same inputs and "
                    f"recipe ({last['pipeline_id'][:12]}) to skip finished tickers.")
        if last.get("report_path"):
            message += f" Partial report in processing_reports/{Path(last['report_path']).name}."
    ui.warning(message)


class ProcessingProgressDisplay:
    """Throttle rendering but check for interactive stops between every ticker."""

    def __init__(self, ui, scope, pipeline_id, total, *, preview):
        self.ui = ui
        self.active_key = "processing-active:" + scope
        self.stop_key = "processing-stop:" + scope
        self.snapshot = dict(preview=preview, pipeline_id=pipeline_id, completed=0, total=total)
        ui.session_state[self.active_key] = self.snapshot
        self.last_draw = float("-inf")
        self.bar = ui.progress(0, text="Preparing preview…" if preview else "Preparing processing…")
        self.details = ui.empty()
        self.rate, self.elapsed, self.remaining = [column.empty() for column in ui.columns(3)]
        self.stop = ui.empty()
        self.stop.button("Stop processing", key=self.stop_key,
                         help="Finish the current ticker and stop before starting the next one.")

    def should_stop(self):
        # A click requests a script rerun. Reading session_state is a Streamlit
        # yield point for that request and for the toolbar's Stop command, even
        # when this ticker finishes too quickly to warrant a progress redraw.
        return self.ui.session_state.get(self.stop_key, False)

    def __call__(self, event):
        self.snapshot.update(event)
        completed, total = event["completed"], event["total"]
        elapsed = event["elapsed_seconds"]
        if completed < total and elapsed - self.last_draw < .25:
            return
        self.last_draw = elapsed
        fraction = completed / total if total else 0
        unit = "ticker" if total == 1 else "tickers"
        self.bar.progress(fraction, text=f"{completed:,} / {total:,} {unit} complete ({fraction:.1%})")
        self.rate.metric("Tickers/min", f"{event['tickers_per_minute']:,.1f}")
        self.elapsed.metric("Elapsed", _duration(elapsed))
        eta = event["eta_seconds"]
        self.remaining.metric("Estimated time left", "Estimating…" if eta is None else _duration(eta))
        details = ([f"{event['previewed']:,} previewed"] if self.snapshot["preview"] else
                   [f"{event['saved']:,} saved", f"{event['skipped']:,} already processed"])
        details.append(f"{event['failed']:,} failed")
        if event["ticker"]:
            details.append(f"Latest ticker {event['ticker']}")
        if eta is not None and completed < total:
            finish = (datetime.now(UTC) + timedelta(seconds=eta)).astimezone()
            details.append(f"Estimated finish {finish:%a %d %b %H:%M %Z}")
        self.details.caption(" · ".join(details))

    def finish(self, stopped):
        self.stop.empty()
        self.ui.session_state.pop(self.active_key, None)
        if stopped:
            self.remaining.metric("Estimated time left", "Stopped")
            self.ui.warning("Processing stopped. Completed outputs are retained.")
