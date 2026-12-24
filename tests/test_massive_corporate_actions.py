"""Offline v1 action response fixtures. No live data or API keys."""
from datetime import date
import json

import pytest
import requests

from data_pipeline.corporate_actions import ActionSnapshot, other_events_report
from data_pipeline.corporate_actions.providers import MassiveActionProvider
from data_pipeline.exceptions import ProviderError
from data_pipeline.providers import MassiveProvider

START, END = date(2024, 1, 1), date(2024, 6, 30)
KEY = "mock-key"
BASE = "https://api.massive.com/stocks/v1/"
SPLIT = {"id": "s1", "execution_date": "2024-06-10", "ticker": "NVDA",
         "adjustment_type": "forward_split", "split_from": 1, "split_to": 10,
         "historical_adjustment_factor": 0.05}
DIV = {"id": "d1", "ticker": "NVDA", "cash_amount": 0.04, "currency": "USD",
       "split_adjusted_cash_amount": 0.004, "distribution_type": "recurring",
       "ex_dividend_date": "2024-03-05", "historical_adjustment_factor": 0.995519}


def page(*rows, **kwargs):
    return {"results": list(rows), "status": "OK", **kwargs}


@pytest.fixture
def http(monkeypatch):
    pending, calls = [], []

    def get(session, url, **kwargs):
        calls.append((url, kwargs))
        payload = pending.pop(0)
        if isinstance(payload, Exception):
            raise payload
        response = requests.Response()
        response.status_code = payload if isinstance(payload, int) else 200
        response._content = json.dumps(payload).encode()
        response._content_consumed = True
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    return pending, calls


def fetch(**kwargs):
    return MassiveActionProvider(api_key=KEY, max_retries=0).fetch(["NVDA"], START, END, **kwargs)


def test_reference_date_rebases_cumulative_factors_across_pages_and_keeps_raw_cash(http):
    pending, calls = http
    first = dict(DIV, id="d2", ex_dividend_date="2024-06-11", distribution_type="special",
                 historical_adjustment_factor=0.995566)
    after = dict(DIV, id="d3", ex_dividend_date="2024-09-12", historical_adjustment_factor=0.995647)
    pending.extend([page(SPLIT), page(first, DIV, next_url=BASE+"dividends?cursor=more&apiKey=discard"),
                    page(after)])
    client = MassiveProvider(api_key=KEY, timeout=3.0)
    snap = MassiveActionProvider(client=client).fetch(["NVDA", "NVDA"], START, END,
                                                    coverage_starts={"NVDA": date(2024, 1, 3)})
    assert snap.source == "massive"
    assert ActionSnapshot.from_dict(snap.to_dict()) == snap
    assert len(calls) == 3
    assert calls[0][0] == BASE + "splits"
    assert calls[0][1]["params"]["execution_date.gte"] == "2024-01-03"
    assert calls[0][1]["params"]["execution_date.lte"] == END.isoformat()
    assert calls[1][0] == BASE + "dividends"
    assert calls[1][1]["params"]["ex_dividend_date.lte"] >= after["ex_dividend_date"]
    assert calls[2][1]["params"] == {"cursor": "more"}
    for url, kwargs in calls:
        assert kwargs["headers"]["Authorization"] == f"Bearer {KEY}"
        assert kwargs["timeout"] == 3.0 and kwargs["allow_redirects"] is False
        assert KEY not in url and KEY not in str(kwargs["params"])
    coverage, = snap.coverage
    assert coverage.start == date(2024, 1, 3) and coverage.end == END
    assert coverage.status == "complete" and coverage.source_basis == "unadjusted"
    assert other_events_report(snap, ["NVDA"])[0]["status"] == "unknown"
    early, split, late = snap.events
    assert early.event_type == "cash_dividend" and late.event_type == "special_cash_dividend"
    assert early.cash_amount == 0.04
    assert split.share_ratio == 10 and split.price_factor == 0.1
    assert split.effective_at.isoformat() == "2024-06-10T00:00:00-04:00"
    assert early.price_factor == pytest.approx(0.995519 / 0.995566)
    assert late.price_factor == pytest.approx(0.995566 / 0.995647)
    assert all(e.security_id == coverage.security_id for e in snap.events)


@pytest.mark.parametrize("kind,old,new", [("reverse_split", 5, 1), ("stock_dividend", 2, 3)])
def test_share_and_last_dividend_factors(http, kind, old, new):
    http[0].extend([page(dict(SPLIT, adjustment_type=kind, split_from=old, split_to=new)), page(DIV)])
    dividend, split = fetch().events
    assert split.share_ratio == new / old
    assert split.event_type == kind
    assert dividend.price_factor == DIV["historical_adjustment_factor"]


def test_confirmed_empty_and_failed_tickers_are_distinct(http, monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", KEY)
    http[0].extend([page(SPLIT), 403, page(), page()])
    snap = MassiveActionProvider().fetch(["NVDA", "TSLA"], START, END, workers=1)
    failed, ok = snap.coverage
    assert failed.status == "error" and "403" in failed.details
    assert ok.status == "complete" and not snap.events


@pytest.mark.parametrize("payload", [
    {}, {"status": "OK"}, page(status="ERROR"), {"status": "OK", "results": {}},
    page(dict(SPLIT, ticker="NVD")), page(SPLIT, SPLIT),
    page(dict(SPLIT, id=None)), page(dict(SPLIT, execution_date="2024-11-01")),
    page(dict(SPLIT, adjustment_type="reverse_split")), page(dict(SPLIT, split_from=False)),
    page(dict(SPLIT, split_to=0)), page(dict(SPLIT, split_to=float("inf"))),
    page(next_url="https://invalid.example/path?cursor=secret"), page(next_url=BASE+"dividends?cursor=secret"),
    page(next_url=BASE+"splits"), requests.ConnectionError(KEY),
])
def test_bad_pages_never_count_as_event_free_or_leak_tokens(http, payload):
    http[0].append(payload)
    snap = fetch()
    assert snap.coverage[0].status == "error" and not snap.events
    assert len(http[1]) == 1
    assert KEY not in str(snap) and "secret" not in str(snap)


@pytest.mark.parametrize("rows", [
    [dict(DIV, historical_adjustment_factor=None)], [dict(DIV, cash_amount=0)],
    [dict(DIV, currency="EUR")], [dict(DIV, distribution_type="capital_gain")],
    [dict(DIV, historical_adjustment_factor=1)],
    [DIV, dict(DIV, id="d2")], [DIV, dict(DIV, id="d2", ex_dividend_date="2024-05-01")],
])
def test_invalid_or_ambiguous_distribution_fails_entire_symbol(http, rows):
    http[0].extend([page(SPLIT), page(*rows)])
    snap = fetch()
    assert snap.coverage[0].status == "error" and not snap.events


def test_repeated_cursor_terminates_without_saving_partial_actions(http):
    repeat = page(next_url=BASE+"splits?cursor=same")
    http[0].extend([repeat, repeat])
    snap = fetch()
    assert snap.coverage[0].status == "error"
    assert len(http[1]) == 2


def test_credentials_coverage_and_case_checked_without_network(http):
    with pytest.raises(ProviderError, match="MASSIVE_API_KEY"):
        MassiveActionProvider().fetch(["NVDA"], START, END)
    provider = MassiveActionProvider(api_key=KEY)
    with pytest.raises(ValueError, match="uppercase"):
        provider.fetch(["BACpA"], START, END)
    with pytest.raises(ValueError, match="future"):
        provider.fetch(["NVDA"], START, date.max)
    snap = provider.fetch(["NVDA"], date(1998, 1, 1), END)
    assert snap.coverage[0].status == "partial"
    assert not http[1]


def test_only_first_later_cumulative_factor_can_affect_snapshot(http):
    after = {"ticker": "NVDA", "ex_dividend_date": "2024-09-12", "historical_adjustment_factor": 0.995647}
    later = {"ticker": "NVDA", "ex_dividend_date": "2024-12-11"}
    http[0].extend([page(), page(later, after, DIV, after, later)])
    event, = fetch().events
    assert event.price_factor == pytest.approx(0.995519 / 0.995647)

    http[0].extend([page(), page(DIV, after, dict(after, historical_adjustment_factor=0.999))])
    snap = fetch()
    assert snap.coverage[0].status == "error" and not snap.events

    http[0].extend([page(), page(later, later)])
    snap = fetch()
    assert snap.coverage[0].status == "complete" and not snap.events


def _pair(factor=.98):
    regular = dict(DIV, cash_amount=2, historical_adjustment_factor=factor)
    special = dict(DIV, id="s", distribution_type="special", cash_amount=1,
                   historical_adjustment_factor=round(factor * .99, 6))
    return regular, special


def test_same_day_chain_across_pages_uses_one_cash_sum_and_rebases_neighbors(http, tmp_path):
    from data_pipeline.corporate_actions.cache import MassiveActionCache

    first = dict(DIV, id="early", ex_dividend_date="2024-02-01", historical_adjustment_factor=.90)
    after = dict(DIV, id="after", ex_dividend_date="2024-09-12", historical_adjustment_factor=.95)
    regular, special = _pair(.98 * .95)
    http[0].extend([page(), page(regular, after, next_url=BASE+"dividends?cursor=more"),
                    page(special, first)])
    lookups = []
    cache = MassiveActionCache(tmp_path)

    def prior(symbol, day):
        lookups.append((symbol, day))
        return 100.

    snapshot = fetch(reference_closes=prior, cache=cache)
    early, combined = snapshot.events
    assert lookups == [("NVDA", date(2024, 3, 5))]
    assert early.price_factor == pytest.approx(.90 / special["historical_adjustment_factor"])
    assert combined.price_factor == .97 and combined.cash_amount == 3 and combined.reference_close == 100
    details = json.loads(combined.details)
    assert [part["id"] for part in details["components"]] == ["s", "d1"]
    assert details["following"] == .95
    assert fetch(cache=cache) == snapshot and len(http[1]) == 3


def test_multiple_dividends_with_one_shared_total_factor(http):
    regular, special = _pair()
    http[0].extend([page(), page(dict(regular, historical_adjustment_factor=.97),
                                dict(special, historical_adjustment_factor=.97))])
    event, = fetch(reference_closes=lambda *_: 100).events
    assert event.price_factor == .97


def test_three_payments_and_subcent_factor_rounding_keep_unrounded_close(http):
    close = 22.545
    rows = []
    cumulative = 1.
    for i, (kind, cash) in enumerate([("recurring", .58), ("special", .05), ("supplemental", .08)]):
        cumulative *= 1 - cash / 22.55
        rows.append(dict(DIV, id=str(i), cash_amount=cash, distribution_type=kind,
                         historical_adjustment_factor=round(cumulative, 6)))
    http[0].extend([page(), page(*rows)])
    event, = fetch(reference_closes=lambda *_: close).events
    assert event.reference_close == close
    assert json.loads(event.details)["factor_check_close"] == 22.55
    assert event.price_factor == pytest.approx(1 - .71 / close)


@pytest.mark.parametrize("price,change,reason", [
    (None, {}, "1d close"), (0., {}, "1d close"), (2., {}, "Invalid total"),
    (99., {}, "disagree"), (100., {"id": "d1"}, "duplicate"),
    (100., {"distribution_type": "recurring"}, "duplicate"),
    (100., {"distribution_type": "unknown"}, "duplicate"),
    (100., {"cash_amount": 2}, "duplicate"), (100., {"currency": "CAD"}, "USD"),
    (100., {"pay_date": "2024-04-04"}, "pay_date"),
    (100., {"historical_adjustment_factor": .98}, "disagree"),
    (100., {"historical_adjustment_factor": .9703}, "disagree"),
])
def test_unverifiable_pair_rejects_all_actions_and_never_checkpoints(http, tmp_path, price, change, reason):
    from data_pipeline.corporate_actions.cache import MassiveActionCache

    cache = MassiveActionCache(tmp_path)
    regular, special = _pair()
    http[0].extend([page(SPLIT), page(regular, dict(special, **change))])
    snap = fetch(reference_closes=lambda *_: price, cache=cache)
    assert not snap.events and snap.coverage[0].status == "error"
    assert reason in snap.coverage[0].details
    assert not cache.lookup({"NVDA": START}, END, "unadjusted")


def test_same_day_split_blocks_combining_dividends(http):
    http[0].extend([page(dict(SPLIT, execution_date=DIV["ex_dividend_date"])), page(*_pair())])
    snap = fetch(reference_closes=lambda *_: 100)
    assert "share units" in snap.coverage[0].details and not snap.events


def test_issuer_conflict_blocks_even_a_consistent_factor_chain(http):
    rows = [dict(DIV, id=kind, ticker="AAXJ", ex_dividend_date="2022-06-09", cash_amount=cash,
                 distribution_type=kind, historical_adjustment_factor=factor)
            for kind, cash, factor in [("special", .13048, .907891), ("recurring", .337161, .909521)]]
    later = dict(DIV, id="later", ticker="AAXJ", ex_dividend_date="2022-12-13",
                 historical_adjustment_factor=.913753)
    http[0].extend([page(), page(later, *rows)])
    snap = MassiveActionProvider(api_key=KEY).fetch(
        ["AAXJ"], date(2022, 1, 3), date(2022, 6, 30), reference_closes=lambda *_: 72.8)
    assert not snap.events and "Issuer conflict" in snap.coverage[0].details
    assert "$0.337161" in snap.coverage[0].details
