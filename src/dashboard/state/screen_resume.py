"""Non-executable records for explicitly resuming the last accepted screen set."""

from dataclasses import dataclass, replace
from datetime import UTC, datetime
from uuid import uuid4

from research.files import sources_changed
from research.screening.changes import track
from research.screening.engine import ScreenResult, _RuleDetail
from research.screening.storage import ScreenStore

from .screening import ScreenBatch, ScreenMonitor, ScreenSettings


# Keep the preview cheap even when the last decision covered thousands of tickers.
_SETTINGS = "dashboard/settings-v1"
_HISTORY = "dashboard/history-v1"


@dataclass(frozen=True)
class SavedScreens:
    token: str
    settings: ScreenSettings
    as_of: datetime


def _clock(research):
    simulation = getattr(research, "simulation", None)
    return simulation.now if simulation else datetime.now(UTC)


def _record(result):
    if result is None:
        return None
    return dict(screen_id=result.screen_id, frame=result.frame, as_of=result.as_of,
                closed_at=result.closed_at, simulation_id=result.simulation_id, feed_closes=result.feed_closes,
                details=tuple(vars(rule) for rule in result.details), definition=result.definition)


def save_active(research, batch, store):
    """Call only after accepting a successful job on the script thread."""
    settings = batch.settings
    options = dict(settings.options)
    if settings.all_tickers:
        options["tickers"] = ()  # Rediscover the visible universe at the restored clock.
    settings = replace(settings, revisions=(), options=options)
    token = uuid4().hex
    header = dict(token=token, settings=vars(settings), as_of=batch.primary.as_of)
    snapshots = {key: (_record(item.current), _record(item.previous), item.revised)
                 for key, item in batch.snapshots.items()}
    # In normal research the last accepted selection may have an earlier
    # explicit cutoff. Order by acceptance time, keeping that cutoff intact.
    stamp = _clock(research)
    if not store.save({_SETTINGS: (stamp, header), _HISTORY: (stamp, (token, snapshots))}):
        messages = {
            "disabled": "Disk caching is disabled.",
            "oversized": "The saved decision exceeds the cache size limit.",
            "stale": "Another tab updated or cleared the saved screens. Refresh to save again.",
        }
        raise ValueError(store.error or messages.get(store.status, store.status))


def saved_screens(research):
    limit = _clock(research)
    store = ScreenStore(research)
    header = store.load(_SETTINGS, limit)
    if header is None:
        if store.error:
            raise ValueError(store.error)
        return None
    settings = ScreenSettings(**header["settings"])
    as_of = header["as_of"]
    if (as_of > limit or settings.options["as_of"] not in (None, as_of)
            or not settings.ids or settings.alpha_file not in settings.fingerprints
            or settings.screen_file not in settings.fingerprints):
        raise ValueError("Invalid saved screen selection.")
    return SavedScreens(header["token"], settings, as_of)


def _restore(row, key, run_id, limit):
    details = tuple(_RuleDetail(**rule) for rule in row["details"])
    result = ScreenResult(**dict(row, details=details, stats={}))
    if result.screen_id != key or result.simulation_id != run_id or result.as_of > limit:
        raise ValueError("The saved screen belongs to another clock or run.")
    closes = (result.closed_at, *result.feed_closes.values(), *(rule.closed_at for rule in details),
              *(stamp for rule in details for _, _, stamp, _ in rule.sources))
    if any(stamp and stamp > result.as_of for stamp in closes):
        raise ValueError("The saved decision exceeds its cutoff.")
    return result


def resume_active(research, saved):
    """Restore comparison inputs privately. Only a verified refresh may display results."""
    settings = saved.settings
    if sources_changed(settings.fingerprints):
        raise ValueError("Review and reload the changed Python sources before activating screens again.")
    simulation = getattr(research, "simulation", None)
    run_id = simulation.run_id if simulation else None
    limit = _clock(research)
    if saved.as_of > limit:
        raise ValueError("The saved decision exceeds the current clock.")
    history = ScreenStore(research).load(_HISTORY, limit)
    if history is None:
        # A usable reviewed selection can outlive an evicted or corrupt history.
        monitor = ScreenMonitor(settings)
        monitor.storage_warning = "Saved comparisons unavailable. This refresh will establish a new baseline."
        return monitor
    if history[0] != saved.token:
        raise ValueError("The saved decision changed in another tab. Review the current selection and retry.")
    snapshots = {}
    for key in settings.ids:
        current, previous, revised = history[1][key]
        current = _restore(current, key, run_id, saved.as_of)
        prior = track(None, _restore(previous, key, run_id, current.as_of)) if previous else None
        snapshots[key] = replace(track(prior, current), revised=revised)
    primary = snapshots[settings.ids[0]].current
    baseline = ScreenBatch(settings, {key: key for key in settings.ids}, snapshots, 0., primary)
    return ScreenMonitor(settings, resume=baseline)


def forget_active(research):
    store = ScreenStore(research)
    if store.status != "disabled" and not store.clear("dashboard"):
        raise ValueError(store.error or store.status)
