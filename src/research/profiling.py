"""Opt-in wall times for the current account, isolated across threads and processes."""

from collections import defaultdict
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from functools import wraps
from resource import RUSAGE_SELF, getrusage
import sys
from time import perf_counter


_active = ContextVar("account_profile", default=None)


def peak_rss_bytes():
    """Process high-water mark, including any previous accounts in this worker."""
    return getrusage(RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


class _Profile:
    def __init__(self):
        self.seconds = defaultdict(float)
        self.stage = "simulation"
        self.last = perf_counter()

    def switch(self, stage):
        # Charge each interval exactly once, e.g. evidence and Parquet writes
        # nested inside order processing are excluded from its own time.
        now = perf_counter()
        self.seconds[self.stage] += now - self.last
        previous, self.stage, self.last = self.stage, stage, now
        return previous

    @contextmanager
    def measure(self, name):
        previous = self.switch(name)
        try:
            yield
        finally:
            self.switch(previous)


def measure(name):
    profile = _active.get()
    return profile.measure(name) if profile is not None else nullcontext()


def timed(name, function):
    """Bind once before entering a hot loop. Disabled runs call the original."""
    profile = _active.get()
    if profile is None:
        return function

    def call(*args, **kwargs):
        previous = profile.switch(name)
        try:
            return function(*args, **kwargs)
        finally:
            profile.switch(previous)
    return call


def profile_account(simulate):
    @wraps(simulate)
    def run(*args, profile=False, **kwargs):
        timer = _Profile() if profile else None
        token = _active.set(timer)
        try:
            result, details = simulate(*args, **kwargs)
            if timer is not None:
                timer.switch("done")
                details["account_profile"] = dict(seconds=dict(timer.seconds), peak_rss_bytes=peak_rss_bytes())
            return result, details
        finally:
            _active.reset(token)
    return run
