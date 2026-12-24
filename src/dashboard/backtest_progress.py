"""Live, throttled presentation of backtest progress on the calling UI thread."""

from time import monotonic


STAGES = {
    "validation": "Checking datasets",
    "preparation": "Preparing simulation",
    "simulation": "Evaluating",
    "parallel": "Running strategies",
    "finalizing": "Building results",
    "saving": "Saving results",
    "complete": "Backtest complete",
}


def _active_strategies(detail):
    """Keep long batch labels readable while preserving dates and percentages."""
    running = detail.split("  |  ")
    shown = [item if len(item) <= 68 else f"{item[:32]}…{item[-35:]}" for item in running[:2]]
    if len(running) > 2:
        shown.append(f"+{len(running) - 2} more running")
    return "  |  ".join(shown)


def progress_text(event, elapsed):
    label = STAGES.get(event.stage, event.stage)
    if event.current_date is not None:
        label += f" {event.current_date:%Y-%m-%d}"
    parts = [label]
    if event.total is not None and event.stage != "complete":
        fraction = event.completed / event.total if event.total else 0
        parts.append(f"{event.completed:,}/{event.total:,} {event.unit} complete ({fraction:.1%})")
    if event.stage == "validation" and event.reused:
        parts.append(f"{event.reused:,} cached coverage checks reused")
    if event.stage == "parallel" and event.reused:
        parts.append(f"{event.reused:,} recovered from checkpoints")
    if event.strategy:
        parts.append(_active_strategies(event.strategy) if event.stage == "parallel" else event.strategy)
    if event.symbol:
        parts.append(event.symbol)
    minutes, seconds = divmod(int(elapsed), 60)
    parts.append(f"Elapsed {minutes}m {seconds:02}s")
    return " · ".join(parts)


class BacktestProgressDisplay:
    def __init__(self, ui):
        self.bar = ui.progress(0, text="Starting backtest…")
        self.detail = ui.empty()
        self.started = monotonic()
        self.last_update = float("-inf")
        self.last_phase = None
        self.last_text = "Starting backtest…"

    def __call__(self, event):
        now = monotonic()
        phase = (event.stage, event.completed if event.stage == "parallel" else event.strategy)
        terminal = event.total is not None and event.completed == event.total
        # At most five routine redraws/second. Stage changes and completion
        # always render, so short runs and the final date are not lost.
        if phase == self.last_phase and not terminal and now - self.last_update < .2:
            return
        self.last_update, self.last_phase = now, phase
        self.last_text = progress_text(event, now - self.started)
        ratio = event.completed / event.total if event.total else 0.0
        self.bar.progress(min(1.0, max(0.0, ratio)), text=self.last_text)
        self.detail.caption(self.last_text)

    def stop(self):
        self.bar.empty()
        self.detail.caption("Stopped. Last progress: " + self.last_text)
