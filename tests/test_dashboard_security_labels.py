"""Ticker menus use readable, unique labels while retaining the stored security keys."""

from types import SimpleNamespace

import pytest

from dashboard.components import security_histories as ui
from data_pipeline.security_master import HISTORY_PREFIX, Listing, SecurityMaster
from test_security_histories import FIRST, SECOND, day, fixture_master


def _item(symbol, master=None):
    return SimpleNamespace(
        request=SimpleNamespace(provider="massive", symbol=symbol),
        quality=SimpleNamespace(provider_version=HISTORY_PREFIX + master.checksum if master else None),
    )


def test_catalog_paths_distinguish_vendor_symbol_and_keep_exchange_changes_readable(tmp_path):
    master = fixture_master()
    master.save(tmp_path)
    research = SimpleNamespace(pipeline=SimpleNamespace(store=SimpleNamespace(data_dir=tmp_path)))
    assert ui.master_labels(master, [FIRST, SECOND]) == {FIRST: "OLD → NEW", SECOND: "OLD"}
    labels = ui.catalog_labels(research, [_item(FIRST, master), _item(SECOND, master), _item("OLD")])
    assert ui.ticker_label(FIRST, labels) == "OLD → NEW"
    assert ui.ticker_label(SECOND, labels) == "OLD · 2024-01-08 – 2024-01-10"
    assert ui.ticker_label("OLD", labels) == "OLD"
    dated = ui.master_labels(master, [FIRST], dated=True)
    assert dated == {FIRST: "OLD_2024 → NEW · 2024-01-02 – 2024-01-10"}
    assert ui.ticker_text(f"{FIRST} and {SECOND}", dated) == f"{dated[FIRST]} and Ticker unavailable"
    row = ui.period_details(master, master.listing_on(FIRST, day(9)), {})
    assert row["Ticker"] == "NEW" and row["Change"] == "Moved to OTC"
    assert FIRST not in row.values()


def test_reused_exchange_name_gets_distinct_dates_for_each_security():
    master = SecurityMaster((
        Listing(FIRST, "OLD", day(2), day(4), "stocks"),
        Listing(SECOND, "OLD", day(8), day(10), "stocks"),
    ), "a" * 64)
    assert ui.master_labels(master, [SECOND, FIRST]) == {
        FIRST: "OLD · 2024-01-02 – 2024-01-04",
        SECOND: "OLD · 2024-01-08 – 2024-01-10",
    }


def test_simulation_uses_only_visible_pinned_names_and_hides_unknown_ids(monkeypatch):
    monkeypatch.setattr(ui, "load_master", lambda *_: pytest.fail("Accessed retrospective history"))
    visible = {FIRST: ((day(2), day(4), "OLD"),)}
    research = SimpleNamespace(simulation=object(), pipeline=SimpleNamespace(ticker_periods=lambda _: visible))
    items = [_item(FIRST), _item(SECOND)]
    labels = ui.catalog_labels(research, items)
    assert labels == {FIRST: "OLD", SECOND: "Ticker unavailable"}
    visible[FIRST] += ((day(5), day(6), "NEW"), (day(7), day(8), "OLD"))
    assert ui.catalog_labels(research, items)[FIRST] == "OLD → NEW → OLD"
    visible.clear()
    unknown = ui.catalog_labels(research, items)
    assert len(set(unknown.values())) == 2
    assert unknown == ui.catalog_labels(research, items[::-1])
    assert all("SID_" not in name for name in unknown.values())
    assert ui.ticker_label(FIRST) == "Ticker unavailable"
    assert ui.ticker_label("ABC") == "ABC"
