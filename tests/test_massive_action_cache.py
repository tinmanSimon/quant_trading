"""Offline tests of the persistent Massive split and dividend checkpoints."""

from contextlib import closing
from dataclasses import replace
from datetime import date, timedelta
import sqlite3

import pytest

from data_pipeline.corporate_actions.cache import MassiveActionCache
from data_pipeline.corporate_actions.providers import MassiveActionProvider
from data_pipeline.exceptions import ProviderError
from data_pipeline.providers import MassiveProvider

START = date(2024, 1, 1)
END = date(2024, 6, 30)


@pytest.fixture
def api(monkeypatch):
    calls = []

    def page(client, session, url, params, headers):
        symbol = params["ticker"]
        endpoint = url.rsplit("/", 1)[1]
        calls.append((symbol, endpoint))
        if endpoint == "splits":
            rows = [dict(ticker=symbol, id="s", execution_date="2024-06-03",
                         split_from=1, split_to=2, adjustment_type="forward_split")]
        elif symbol == "FAIL":
            raise ProviderError("Dividends unavailable")
        else:
            rows = [dict(ticker=symbol, id=str(day), ex_dividend_date=f"2024-06-{day}",
                         currency="USD", distribution_type="recurring", cash_amount=1,
                         historical_adjustment_factor=factor) for day, factor in [(10, .81), (24, .9)]]
        return {"status": "OK", "results": rows}

    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    monkeypatch.setattr(MassiveProvider, "_get_page", page)
    return MassiveActionProvider(client=MassiveProvider(api_key="mock-key")), calls


def test_disk_resume_after_interrupted_refresh_and_failed_dividend_lookup(api, tmp_path):
    provider, calls = api
    symbols = ["A", "B", "FAIL"]

    def fetch(**kwargs):
        return provider.fetch(symbols, START, END, workers=1, cache=MassiveActionCache(tmp_path), **kwargs)

    first = fetch()
    assert [c.status for c in first.coverage] == ["complete", "complete", "error"]
    assert all(e.symbol != "FAIL" for e in first.events)
    calls.clear()
    fetch()
    assert calls == [("FAIL", "splits"), ("FAIL", "dividends")]

    def stop_after_one(event):
        if event["completed"] == 1:
            raise KeyboardInterrupt

    calls.clear()
    with pytest.raises(KeyboardInterrupt):
        fetch(refresh=True, progress=stop_after_one)
    assert calls == [("A", "splits"), ("A", "dividends")]
    calls.clear()
    progress = []
    fetch(progress=progress.append)
    assert [symbol for symbol, _ in calls] == ["B", "B", "FAIL", "FAIL"]
    assert progress[0]["cached"] == 1 and progress[-1]["failed"] == 1


def test_subset_reuse_preserves_per_event_factor_and_rejects_missing_dates_or_basis(api, tmp_path):
    provider, calls = api
    cache = MassiveActionCache(tmp_path)
    original = provider.fetch(["A", "B"], START, END, coverage_starts={"B": date(2024, 6, 1)}, cache=cache)
    assert len(calls) == 4
    offline = MassiveActionProvider()
    assert offline.fetch(["B", "A"], START, END, coverage_starts={"B": date(2024, 6, 1)},
                         cache=cache).checksum == original.checksum
    mid = date(2024, 6, 10)
    subset = offline.fetch(["A"], mid, mid, cache=cache)
    assert subset.reference_date == subset.coverage[0].start == subset.coverage[0].end == mid
    dividend, = subset.events
    assert dividend.price_factor == pytest.approx(.9)
    assert not cache.lookup({"B": START}, END, "unadjusted")
    assert not cache.lookup({"A": START}, END + timedelta(days=1), "unadjusted")
    assert not cache.lookup({"A": START}, END, "split_adjusted")
    with pytest.raises(ProviderError, match="MASSIVE_API_KEY"):
        offline.fetch(["A"], START, END, cache=cache, refresh=True)
    assert offline.fetch(["A"], START, END, cache=cache).coverage[0].status == "complete"
    assert len(calls) == 4


def test_legacy_snapshot_seed_only_accepts_complete_normalized_massive_events(api, tmp_path):
    provider, _ = api
    old = provider.fetch(["A", "FAIL"], START, END)
    cache = MassiveActionCache(tmp_path)
    split, first, last = old.events
    with pytest.raises(ValueError, match="Massive"):
        cache.seed(replace(old, source="other"))
    for bad in ((replace(split, share_ratio=None), first, last),
                (replace(split, share_ratio=3), first, last),
                (split, replace(first, price_factor=None), last),
                (split, first, replace(last, cash_amount=None)),
                (split, first, replace(last, effective_at=first.effective_at))):
        assert cache.seed(replace(old, events=bad)) == 0
    assert cache.seed(old) == 1
    assert cache.seed(replace(old, fetched_at=old.fetched_at - timedelta(days=1))) == 0
    assert set(cache.lookup({"A": START, "FAIL": START}, END, "unadjusted")) == {"A"}
    replay = MassiveActionProvider().fetch(["A"], START, END, cache=cache)
    assert replay.checksum == replace(old, coverage=(old.coverage[0],)).checksum


@pytest.mark.parametrize("damage", ["payload='{'", "checksum='incorrect'"])
def test_corrupt_checkpoint_only_refetches_affected_ticker(api, tmp_path, damage):
    provider, calls = api
    cache = MassiveActionCache(tmp_path)
    provider.fetch(["A", "B"], START, END, cache=cache)
    with closing(sqlite3.connect(cache.path)) as db, db:
        db.execute(f"UPDATE massive_v1 SET {damage} WHERE symbol='B'")
    calls.clear()
    snapshot = provider.fetch(["A", "B"], START, END, cache=cache)
    assert calls == [("B", "splits"), ("B", "dividends")]
    assert MassiveActionProvider().fetch(["A", "B"], START, END, cache=cache).checksum == snapshot.checksum
