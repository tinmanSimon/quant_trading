"""Validate each ticker's raw evidence when sharing a native adjustment contract."""

from datetime import timedelta

import pytest

from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from research.screening import market
from test_screen_incremental import _check
from test_screen_market_delta import _views
from test_screening import _at, _plan, _save, research


@pytest.mark.parametrize(("timeframe", "count"), [("1d", 1), ("1d", 2), ("15m", 1), ("15m", 4)])
@pytest.mark.parametrize("missing_parent_row", [False, True])
def test_native_adjustment_shares_contract_only_for_complete_pairs(
        research, tmp_path, monkeypatch, timeframe, count, missing_parent_row):
    tickers = ("ABC", "DEF", "GAP")
    provider = "verified-import"
    coverage = tuple(ActionCoverage(s, _at(1).date(), _at(5).date(), source_basis="unadjusted", security_id=s)
                     for s in tickers)
    adjustment = AdjustCorporateActions(ActionSnapshot("test", _at(5).date(), _at(6), coverage, ()))
    if timeframe == "1d":
        start, step, cutoff = _at(2), timedelta(days=1), _at(3, 21)
    else:
        start, step, cutoff = _at(3, 14, 30), timedelta(minutes=15), _at(3, 15)
    raw = {}
    for symbol in tickers:
        stamps = [start + i * step for i in range(2 + max(count, 2)) if symbol != "GAP" or i != 2]
        raw[symbol] = _save(research, symbol, list(range(10, 10 + len(stamps))),
                            stamps=stamps, timeframe=timeframe, provider=provider)
        output = research.pipeline.process(raw[symbol].dataset_id, processors=[adjustment])
    plan = _plan(tmp_path, 's.filter(Alpha("price") > 0)\ns.show("price")', timeframe=timeframe,
                 alphas=f'alphas.add("price", "close", "{timeframe}")')
    source = dict(layer="processed", provider=provider)
    options = dict(tickers=tickers, pipeline_ids={timeframe: output.pipeline_id}, research_mode="adjusted_price")
    views = _views(research, True, [cutoff, cutoff + count * step], **source)
    _, first, _ = next(views)
    first.screen(plan, **options)
    _, advanced, _ = next(views)
    expected = advanced.screen(plan, incremental=False, **options)

    checked = []
    validate = market.validate_processed_source
    read = research.pipeline.store._read_verified_window

    def observe(pipeline, item, **kwargs):
        checked.append(item.request.symbol)
        return validate(pipeline, item, **kwargs)

    def window(*args, **kwargs):
        result = read(*args, **kwargs)
        if missing_parent_row and kwargs.get("timestamps_only"):
            key = raw["DEF"].dataset_id
            result[key] = result[key].slice(1)
        return result

    monkeypatch.setattr(market, "validate_processed_source", observe)
    monkeypatch.setattr(research.pipeline.store, "_read_verified_window", window)
    result = advanced.screen(plan, **options)
    _check(result, expected)
    assert result.stats["verified_files"] == 6
    if missing_parent_row:
        # A disagreement in the second ticker's evidence forces full preflight.
        assert checked == ["ABC", "DEF"]
        assert result.stats["full_feeds"] == 3
    else:
        assert checked == ["ABC", "GAP"]
        assert result.stats["full_feeds"] == 0
        assert result.stats["parent_rows"] == result.stats["loaded_bars"] == 3 * count - 1
