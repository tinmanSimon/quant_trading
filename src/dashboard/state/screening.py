"""One session's active screening set. Worker threads never access Streamlit."""

from copy import copy
from dataclasses import dataclass, replace
from threading import Thread
from time import monotonic
from typing import NamedTuple

from dashboard.backtest_tables import catalog_revision
from research import load_screens
from research.files import sources_changed
from research.screening.changes import ScreenSnapshot, track
from research.screening.engine import ScreenResult
from research.screening.storage import ScreenStore


_CHANGED = "Screen or alpha files changed. Review the files, reload them and update the active screens."


@dataclass(frozen=True)
class ScreenSettings:
    """Reviewed source identities and market inputs, independent of editor drafts."""

    alpha_file: str
    screen_file: str
    ids: tuple[str, ...]
    fingerprints: dict
    revisions: tuple
    options: dict
    all_tickers: bool
    record_history: bool = False
    security_master: str | None = None

    def market_key(self, plan=None):
        # A forward cutoff or a newly discovered ticker preserves comparable decisions.
        pipelines = self.options["pipeline_ids"]
        if plan is not None and pipelines:
            pipelines = {tf: pipelines.get(tf) for tf in plan.lookbacks}
        return (self.options["layer"], self.options["provider"], self.options["research_mode"],
                pipelines, None if self.all_tickers else self.options["tickers"])

    def comparable(self, other):
        return (self.ids == other.ids and self.fingerprints == other.fingerprints
                and self.market_key() == other.market_key())


class ScreenBatch(NamedTuple):
    settings: ScreenSettings
    names: dict[str, str]
    snapshots: dict[str, ScreenSnapshot]
    seconds: float
    primary: ScreenResult


def _universe(research, plans, options):
    pipeline = research.pipeline
    refs = ((item.request for item in pipeline.choices()) if hasattr(research, "simulation")
            else pipeline.store.active_series(options["layer"]))
    intervals = {tf for plan in plans for tf in plan.lookbacks}
    pipelines = options["pipeline_ids"] or {}
    return tuple(sorted({ref.symbol for ref in refs if ref.provider == options["provider"]
                         and ref.timeframe in intervals and ref.pipeline_id == pipelines.get(ref.timeframe, "")}))


def evaluate(research, settings, previous, cache, *, progress=None, automatic=False, pending=None):
    """Run one frozen batch and compare only against the last published success."""
    start = monotonic()
    if sources_changed(settings.fingerprints):
        raise ValueError(_CHANGED)
    catalog = load_screens(settings.alpha_file, settings.screen_file,
                           expected_fingerprints=settings.fingerprints)
    plans = [catalog.resolve(key) for key in settings.ids]
    options = dict(settings.options)
    if automatic and settings.all_tickers:
        options["tickers"] = _universe(research, plans, options)
        if not options["tickers"]:
            raise ValueError("No tickers available for the selected feeds.")
    if simulation := getattr(research, "simulation", None):
        options["as_of"] = simulation.now
    # Bind this tab's checkpoint without mutating Research on the UI thread.
    scoped = copy(research)
    scoped._screen_cache = cache
    if settings.record_history:
        from research.screening.history import prepare_recording

        results, recording = prepare_recording(scoped, plans, progress=progress, **options)
        if pending is None:
            recording.commit()
        else:
            pending.append(recording)
    else:
        results = scoped.screen_many(plans, **options, progress=progress)
    snapshots = {}
    for plan in plans:
        # Adding a processed screen on a different timeframe must not clear
        # comparisons for a screen whose own pipelines stayed the same.
        prior = None
        if previous and previous.settings.market_key(plan) == settings.market_key(plan):
            prior = previous.snapshots.get(plan.id)
        snapshots[plan.id] = track(prior, results[plan.id])
    names = {plan.id: plan.name for plan in plans}
    return ScreenBatch(replace(settings, options=options), names, snapshots, monotonic() - start,
                       results[settings.ids[0]])


class _Job:
    def __init__(self, token, research, settings, previous, cache):
        self.token = token
        # A concurrent tab may deactivate or publish a newer decision before
        # this job is accepted. Freeze the dashboard generation at launch.
        self.store = ScreenStore(research)
        self.pending = []
        self.result = self.error = None
        self.thread = Thread(target=self._run, args=(research, settings, previous, cache),
                             name="active-screening", daemon=True)
        self.thread.start()

    def _run(self, *args):
        try:
            self.result = evaluate(*args, automatic=True, pending=self.pending)
        except (Exception, SystemExit) as exc:
            self.error = f"{type(exc).__name__} · {exc}"


class ScreenMonitor:
    """Only the script thread publishes results and starts the next worker.

    Reconcile with the latest clock on every full rerun. If a job is still in
    flight, any number of intermediate advances collapse into that next clock.
    The detached worker owns only its cache and can never publish by itself.
    """

    def __init__(self, settings, *, previous=None, cache=None, resume=None):
        self.settings = settings
        self.batch = previous if previous and previous.settings.comparable(settings) else None
        self._resume = resume
        self.storage_warning = None
        self.job = self.error = None
        self._cache = {} if cache is None else cache
        self._generation = 0
        self._requested = None

    def refresh(self, settings=None):
        if settings is not None:
            self.settings = settings
        self._generation += 1

    def clear_cache(self):
        if self.job:
            raise RuntimeError("Wait for the current refresh to finish.")
        self._cache.clear()

    def token(self, research):
        if simulation := getattr(research, "simulation", None):
            clock = simulation.run_id, simulation.now
        else:
            clock = self.settings.options["as_of"] or catalog_revision(research)
        return self._generation, clock

    def reconcile(self, research):
        """Return the save handle only when accepting a successful result."""
        token = self.token(research)
        if self.job and self.job.thread.is_alive():
            return
        finished, self.job = self.job, None
        if sources_changed(self.settings.fingerprints):
            self.error = _CHANGED
            self._requested = None
            return
        if finished and finished.token == token:
            self.error = finished.error
            if finished.result is not None:
                try:
                    for recording in finished.pending:
                        recording.commit()
                except Exception as error:
                    self.error = f"Could not record screening history. {error}"
                    return
                self.batch = finished.result
                self._resume = None
                return finished.store
        if token != self._requested:
            self.error = None
            self.job = _Job(token, research, self.settings, self.batch or self._resume, self._cache)
            self._requested = token
