"""Split continuity against daily and intraday prices, without a data store or API key."""

from datetime import UTC, date, datetime
import warnings
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.processing import DataContract
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions, PriceAdjustmentWarning
from data_pipeline.schemas import OHLCV_SCHEMA

NY = ZoneInfo("America/New_York")


def _process(symbol, timeframe, day, observations, terms):
    """Dates are UTC session labels. Intraday bar starts are local exchange times."""
    events = tuple(CorporateAction(str(i), symbol, kind, datetime.fromisoformat(day).replace(tzinfo=NY),
                                   security_id=symbol, **fields)
                   for i, (kind, fields) in enumerate(terms))
    coverage = ActionCoverage(symbol, date(2022, 1, 1), date(2026, 12, 22),
                              source_basis="unadjusted", security_id=symbol)
    snapshot = ActionSnapshot("massive", coverage.end, datetime(2026, 12, 23, tzinfo=UTC), (coverage,), events)
    zone = UTC if timeframe == "1d" else NY
    raw = pl.DataFrame([
        (datetime.fromisoformat(t).replace(tzinfo=zone).astimezone(UTC), symbol, p, p, p, p, 100.)
        for t, p in observations
    ], schema=OHLCV_SCHEMA, orient="row")
    original = raw.clone()
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        result = AdjustCorporateActions(snapshot).transform(raw, DataContract(timeframe))
    assert raw.equals(original)
    return result.frame, [str(w.message) for w in captured if issubclass(w.category, PriceAdjustmentWarning)]


# The 17 reviewed Massive events plus two controls. The 15m close often differs
# from the daily close. A quiet result means inconclusive evidence, not approval.
@pytest.mark.parametrize("timeframe", ["1d", "15m"])
@pytest.mark.parametrize("symbol,prior,day,kind,ratio,daily,intraday,opening,warn", [
    ("MDXH", "2023-11-13", "2023-11-14", "reverse_split", .1, 3.2, 3.19, 3.1, True),
    ("NEXN", "2025-02-14", "2025-02-18", "reverse_split", .5, 10.3, 10.3, 10.97, True),
    ("ASPS", "2025-04-02", "2025-04-03", "forward_split", 2, .705, .727, .661, True),
    ("BTCS", "2023-05-10", "2023-05-11", "stock_dividend", 2, 1.48, 1.45, 1.54, True),
    ("ENVX", "2025-07-16", "2025-07-17", "stock_dividend", 8/7, 15.1, 15.08, 14.43, False),
    ("ENVX", "2026-11-12", "2026-11-13", "stock_dividend", 1.25, 1.805, 1.805, 1.82, True),
    ("RNAC", "2023-11-30", "2023-12-01", "stock_dividend", 2, 1.35, 1.35, 1.17, True),
    ("SNES", "2022-08-31", "2022-09-01", "stock_dividend", 2, .56, .56, .5799, True),
    ("ECOR", "2022-12-15", "2022-12-16", "stock_dividend", 1.001, .3351, .3351, .34, False),
    ("KALA", "2022-08-25", "2022-08-26", "stock_dividend", 1.001, .3172, .3179, .3164, False),
    ("RKDA", "2022-12-23", "2022-12-27", "stock_dividend", 1.001, .282, .2829, .2869, False),
    ("SNGX", "2022-12-29", "2022-12-30", "stock_dividend", 1.001, .4529, .4529, .452, False),
    ("DVLT", "2026-01-06", "2026-01-07", "stock_dividend", 61/60, 1.4, 1.39, 1.32, False),
    ("OPEN", "2025-11-17", "2025-11-18", "stock_dividend", 31/30, 7.84, 7.86, 7.45, False),
    ("LILA", "2026-06-16", "2026-06-17", "stock_dividend", 1.1, 7.79, 7.8, 5.59, False),
    ("LILAK", "2026-06-16", "2026-06-17", "stock_dividend", 1.1, 7.79, 7.785, 5.35, False),
    ("METC", "2025-05-29", "2025-05-30", "stock_dividend", 1.009228, 9.11, 9.11, 8.97, False),
    ("NVDA", "2024-06-07", "2024-06-10", "forward_split", 10, 1208.88, 1208.65, 120.37, False),
    ("MDXH", "2026-12-03", "2026-12-04", "reverse_split", .05, .12, .12, 2.33, False),
])
def test_reviewed_boundaries(timeframe, symbol, prior, day, kind, ratio, daily, intraday, opening, warn):
    close = daily if timeframe == "1d" else intraday
    before, after = prior, day
    if timeframe == "15m":
        before += " 15:30" if symbol == "ECOR" else " 15:45"
        after += " 09:45" if symbol == "SNES" else " 09:30"
    result, alerts = _process(symbol, timeframe, day, [(before, close), (after, opening)],
                              [(kind, dict(share_ratio=ratio))])
    assert result["close"].to_list() == pytest.approx([close / ratio, opening])
    assert result["volume"].to_list() == pytest.approx([100 * ratio, 100])
    assert len(alerts) == int(warn)
    if warn:
        assert all(text in alerts[0] for text in (symbol, timeframe, before, after, "split continuity",
                    f"{opening / close - 1:+.2%}", f"{opening / close * ratio - 1:+.2%}"))


@pytest.mark.parametrize("timeframe,earlier,later", [
    ("15m", "2024-11-29 12:45", "2024-12-02 09:30"),  # Early close.
    ("15m", "2024-03-08 15:45", "2024-03-11 09:30"),  # DST change.
    ("15m", "2023-12-29 15:30", "2024-01-02 09:45"),  # Holiday, year boundary and sparse trading.
    ("1h", "2024-06-07 15:00", "2024-06-10 10:00"),  # First full bar after the open.
])
def test_regular_hours_only(timeframe, earlier, later):
    day = later[:10]
    premarket = " 09:00" if timeframe == "1h" else " 09:15"
    observations = [(earlier, 10.), (earlier[:10] + " 16:00", 30.),
                    (day + premarket, 15.), (later, 10.)]
    _, alerts = _process("TEST", timeframe, day, observations, [("forward_split", dict(share_ratio=2))])
    assert len(alerts) == 1 and earlier in alerts[0] and later in alerts[0]


@pytest.mark.parametrize("timeframe,prior,opening", [
    ("1d", "2024-06-06", "2024-06-10"),  # Missing Friday.
    ("1d", "2024-06-07", "2024-06-11"),  # Missing ex-date.
    ("1d", "2024-06-06", "2024-06-07"),  # Event after the last input.
    ("15m", "2024-06-07 15:15", "2024-06-10 09:30"),
    ("15m", "2024-06-07 15:45", "2024-06-10 10:00"),
    ("15m", "2024-06-07 16:00", "2024-06-10 09:15"),
    ("1h", "2024-06-07 15:30", "2024-06-10 09:00"),  # Mixed hours.
])
def test_missing_or_distant_boundaries_never_substitute_other_prices(timeframe, prior, opening):
    result, alerts = _process("TEST", timeframe, "2024-06-10", [(prior, 10.), (opening, 10.)],
                              [("forward_split", dict(share_ratio=2))])
    assert not alerts and result["close"][0] == 5.


def test_same_day_shares_and_verified_cash_are_compared_once():
    result, alerts = _process("TEST", "1d", "2024-06-10", [("2024-06-07", 100.), ("2024-06-10", 70.)], [
        ("forward_split", dict(share_ratio=4)), ("reverse_split", dict(share_ratio=.5)),
        ("cash_dividend", dict(price_factor=.7)),
    ])
    assert len(alerts) == 1 and "without split +0.00%, with split +100.00%" in alerts[0]
    assert "cash dividend factor 0.7" in alerts[0]
    assert result["close"].to_list() == pytest.approx([35., 70.])


@pytest.mark.parametrize("opening,ratio,warn", [
    (100., 1.20, True), (100., 1.1999, False), (120., 2., True), (120.01, 2., False),
    (90., 1.25, False),  # A larger gap, but less than 20 points worse.
])
def test_gap_thresholds(opening, ratio, warn):
    _, alerts = _process("TEST", "1d", "2024-06-10", [("2024-06-07", 100.), ("2024-06-10", opening)],
                         [("forward_split", dict(share_ratio=ratio))])
    assert bool(alerts) == warn
