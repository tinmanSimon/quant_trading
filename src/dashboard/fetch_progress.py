"""One live progress panel for Massive bars or actions, rendered on the UI thread."""

from collections import Counter, deque
from datetime import UTC, datetime, timedelta


def _duration(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes:02}m"
    if minutes:
        return f"{minutes}m {seconds:02}s"
    return f"{seconds}s"


def _bytes(value):
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:,.1f} {unit}" if unit != "B" else f"{value:,.0f} B"
        value /= 1024


class FetchProgressDisplay:
    """Track finished tickers, independent of the order in which workers return."""

    def __init__(self, ui):
        self.bar = ui.progress(0, text="Starting downloads…")
        self.speed, self.rate, self.elapsed, self.remaining = [column.empty() for column in ui.columns(4)]
        self.detail = ui.empty()
        self.current = ui.empty()
        self.active = {}
        self.counts = Counter()
        self.samples = deque([(0.0, 0)])
        self.last_draw = float("-inf")

    def __call__(self, event):
        index, status = event["index"], event["status"]
        if status == "fetching":
            self.active[index] = (event["ticker"], event.get("fetch_ranges", ()))
        else:
            self.active.pop(index, None)
            self.counts[status] += 1
        self._draw(event)

    def corporate_actions(self, event):
        """Render coordinator totals, including tickers resumed without new traffic."""
        self._draw(event, actions=True)

    def _draw(self, event, *, actions=False):
        completed = event.get("completed", sum(self.counts.values()))
        total = event["total"]
        done = completed == total
        elapsed = event.get("elapsed_seconds", 0)
        # Process all events, but redraw a fixed set of widgets at most four times a second.
        if not done and elapsed - self.last_draw < 0.25:
            return
        self.last_draw = elapsed
        downloaded = event.get("downloaded_bytes", 0)
        # Keep one sample just before the ten-second window so stalls show up in the rate.
        self.samples.append((elapsed, downloaded))
        while len(self.samples) > 1 and self.samples[1][0] <= elapsed - 10:
            self.samples.popleft()
        start, previous = self.samples[0]
        speed = event.get("bytes_per_second", 0)
        if not done and elapsed > start:
            speed = (downloaded - previous) / (elapsed - start)
        eta = 0 if done else event.get("eta_seconds")
        unit = "ticker" if total == 1 else "tickers"
        self.bar.progress(completed / total, text=f"{completed:,} / {total:,} {unit} complete ({completed / total:.1%})")
        self.speed.metric("Average download speed" if done else "Download speed", f"{_bytes(speed)}/s")
        self.rate.metric("Tickers/min", f"{event.get('tickers_per_minute', 0):,.1f}")
        self.elapsed.metric("Elapsed", _duration(elapsed))
        self.remaining.metric("Estimated time left", _duration(eta) if eta is not None else "Estimating…")
        details = [f"{_bytes(downloaded)} received", f"{event.get('requests_completed', 0):,} responses"]
        if not done and eta is not None:
            finish = (datetime.now(UTC) + timedelta(seconds=eta)).astimezone()
            details.insert(0, f"Estimated finish {finish:%a %d %b %H:%M %Z}")
        if actions:
            worker_unit = "worker" if event["workers"] == 1 else "workers"
            details.extend([f"{event['workers']:,} {worker_unit}", f"{event['cached']:,} cached",
                            f"{event['failed']:,} failed"])
        else:
            details.extend(f"{self.counts[key]:,} {key}" for key in ("skipped", "empty", "failed") if self.counts[key])
        self.detail.caption(" · ".join(details))
        if actions and event.get("ticker") and not done:
            self.current.text(f"Ticker · {event['ticker']}")
        elif self.active and not done:
            # Group tickers sharing a range to avoid one widget per symbol.
            groups = {}
            for ticker, ranges in self.active.values():
                current = next((r for r in ranges if r["status"] == "fetching"), None)
                label = f"{current['start']} → {current['end']}" if current else ""
                groups.setdefault(label, []).append(ticker)
            self.current.text("\n".join(
                f"Fetching {', '.join(names)}" + (f"  ·  {label} (UTC, end exclusive)" if label else "")
                for label, names in groups.items()
            ))
        else:
            self.current.empty()
