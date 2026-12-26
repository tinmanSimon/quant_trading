"""One position across ticker changes, separate histories across ticker reuse."""

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
import runpy
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from backtest_helpers import rising
from data_pipeline import DataRequest
from data_pipeline.corporate_actions import ActionCoverage, ActionSnapshot, CorporateAction, SnapshotStore
from data_pipeline.exceptions import DataIntegrityError, InvalidDataRequestError, ProcessingError
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions
from data_pipeline.quality import FetchQuality
from data_pipeline.security_history import HistorySource, assemble
from data_pipeline.security_master import (
    HISTORY_METHOD, HISTORY_PREFIX, Listing, SecurityMaster, adjustment_master_id,
    allocate_ids, load_master, new_security_id, raw_master_id,
)
from dashboard.components.security_histories import alias_selection, dated_names
from research import Research
from research.errors import ResearchError

FIRST = "SID_" + "1" * 32
SECOND = "SID_" + "2" * 32
NY = ZoneInfo("America/New_York")


def stamp(n):
    return datetime(2024, 1, n, tzinfo=UTC)


def day(n):
    return stamp(n).date()


def fixture_master():
    return SecurityMaster((
        Listing(FIRST, "OLD", day(2), day(4), "stocks", "OLD_2024"),
        Listing(FIRST, "NEW", day(5), day(8), "stocks"),
        Listing(FIRST, "NEW", day(9), day(10), "otc", left_exchange=day(9)),
        Listing(SECOND, "OLD", day(8), day(10), "stocks", "OLD_2025"),
    ), "a" * 64)


def bars(sym, times, prices):
    return pl.DataFrame({"timestamp": pl.Series(times, dtype=pl.Datetime("ms", "UTC")),
                         "symbol": [sym] * len(times),
                         **{col: list(map(float, prices)) for col in ("open", "high", "low", "close")},
                         "volume": [20.] * len(times)})


def snapshot(master, events=()):
    return ActionSnapshot("massive", day(10), stamp(11), (
        ActionCoverage(FIRST, day(2), day(10), security_id=FIRST, source_basis="unadjusted"),
        ActionCoverage(SECOND, day(8), day(10), security_id=SECOND, source_basis="unadjusted"),
    ), tuple(events), HISTORY_METHOD, master.checksum)


def test_ticker_map_is_point_in_time_and_aliases_select_whole_issues(tmp_path):
    master = fixture_master()
    assert master.security_on("OLD", day(4)) == FIRST
    assert master.security_on("OLD", day(6)) is None
    assert master.security_on("OLD", day(8)) == SECOND
    assert master.security_on("OLD_2024", day(4)) is None
    assert master.listing_on(FIRST, day(5)).ticker == "NEW"
    assert master.listing_on(FIRST, day(9)).market == "otc"
    assert master.listing_on(FIRST, day(11)) is None
    assert "NEW" not in master.describe(FIRST, as_of=day(3))
    assert "OLD_2024" not in master.describe(FIRST, as_of=day(3))
    assert master.resolve(["OLD_2024", "NEW", FIRST], start=day(9)) == (FIRST,)
    assert master.resolve(["OLD"], start=day(2), end=day(7)) == (FIRST,)
    assert master.resolve(["OLD"], start=day(8)) == (SECOND,)
    with pytest.raises(InvalidDataRequestError, match="multiple"):
        master.resolve(["OLD"])
    with pytest.raises(InvalidDataRequestError, match="No matching"):
        master.resolve("old")
    assert master.resolve(["OLD", "NEW"], expand_reused=True) == (FIRST, SECOND)
    assert alias_selection(master, ["NEW", "OLD", "BAD"], {FIRST}) == (
        [FIRST], ["BAD"], {"OLD": [FIRST]}, [SECOND],
    )
    path = master.save(tmp_path)
    assert master == load_master(tmp_path, master.checksum)
    assert master.save(tmp_path) == path
    path.write_text("{}")
    with pytest.raises(DataIntegrityError):
        load_master(tmp_path, master.checksum)
    with pytest.raises(DataIntegrityError):
        master.save(tmp_path)


def test_revisions_keep_ids_and_refuse_silent_merges_and_splits():
    base = fixture_master()
    successor = {"changed": [("NEW", day(5), day(10)), ("NEXT", day(11), day(15))],
                 "unrelated": [("OLD", day(11), day(12))]}
    ids = allocate_ids(successor, previous=base)
    assert ids["changed"] == FIRST
    assert ids["unrelated"] not in (FIRST, SECOND)
    assert allocate_ids(successor, previous=base, assignments=ids) == ids
    with pytest.raises(ValueError, match="combine"):
        allocate_ids({"wrong": [("OLD", day(2), day(9))]}, previous=base)
    with pytest.raises(ValueError, match="repeated"):
        allocate_ids({"a": [("OLD", day(2), day(4))], "b": [("NEW", day(5), day(10))]}, previous=base)
    with pytest.raises(ValueError, match="Overlapping"):
        SecurityMaster((*base.listings, Listing(new_security_id(), "NEW", day(8), day(9), "otc")), "b"*64)
    with pytest.raises(ValueError, match="Overlapping"):
        SecurityMaster((*base.listings, Listing(FIRST, "OTHER", day(3), day(4), "stocks")), "b"*64)


def source(tmp_path, name, frame, symbol, first, last):
    path = tmp_path / (name + ".parquet")
    frame.write_parquet(path)
    return HistorySource(path, sha256(path.read_bytes()).hexdigest(), symbol, symbol, day(first), day(last))


def test_unadjusted_assembly_reuse_omissions_and_conflicts(tmp_path):
    raw = bars("OLD", [stamp(n).replace(hour=15) for n in (2, 3, 4, 8)], [9, 0, 10, 200])
    earlier = source(tmp_path, "original", raw, "OLD", 2, 4)
    partial = source(tmp_path, "partial", raw.slice(2, 1), "OLD", 2, 4)
    later = source(tmp_path, "next", bars("NEW", [stamp(5).replace(hour=15)], [11]), "NEW", 5, 8)
    assembled = assemble(fixture_master(), FIRST, "15m", [earlier, partial, later])
    assert assembled.frame["close"].to_list() == [9, 10, 11]
    assert set(assembled.frame["symbol"]) == {FIRST}
    assert (assembled.invalid, assembled.duplicates) == (1, 1)
    assert assembled.omissions[0].timestamp == stamp(3).replace(hour=15)
    assert pl.read_parquet(earlier.path).equals(raw)
    assert assemble(fixture_master(), SECOND, "15m",
                    [replace(earlier, start=day(8), end=day(10))]).frame["close"].item() == 200.
    wrong = source(tmp_path, "wrong", raw.slice(2, 1).with_columns(pl.lit(2.).alias("volume")), "OLD", 2, 4)
    with pytest.raises(DataIntegrityError, match="Conflicting"):
        assemble(fixture_master(), FIRST, "15m", [earlier, wrong])
    with pytest.raises(DataIntegrityError, match="match"):
        assemble(fixture_master(), FIRST, "15m", [replace(earlier, end=day(9))])
    with pytest.raises(DataIntegrityError, match="checksum"):
        assemble(fixture_master(), FIRST, "15m", [replace(earlier, checksum="0"*64)])


def test_overnight_ex_date_and_simultaneous_cash_and_share_changes():
    master = fixture_master()
    ex = datetime(2026, 12, 7, tzinfo=NY)
    terms = dict(effective_at=ex, symbol=FIRST, security_id=FIRST)
    snap = ActionSnapshot("massive", ex.date(), ex, (
        ActionCoverage(FIRST, day(2), ex.date(), source_basis="unadjusted", security_id=FIRST),
    ), (CorporateAction("shares", event_type="forward_split", share_ratio=2, **terms),
        CorporateAction("cash", event_type="cash_dividend", cash_amount=1, reference_close=10,
                        price_factor=.9, **terms)), HISTORY_METHOD, master.checksum)
    step = AdjustCorporateActions(snap)
    from data_pipeline.processing import DataContract, Pipeline

    for tf, stamps in (("15m", [ex-timedelta(hours=3, minutes=15), ex-timedelta(hours=3), ex]),
                       ("1d", [datetime(2026, 12, d, tzinfo=UTC) for d in (4, 7)])):
        frame = bars(FIRST, stamps, [10] + [4.5] * (len(stamps)-1))
        result = Pipeline([step]).run(frame, DataContract(timeframe=tf))
        assert result.frame["open"].to_list() == [4.5] * len(stamps)
        assert result.frame["volume"].to_list() == [40] + [20] * (len(stamps)-1)


def test_reviewed_successor_retains_predecessor_id_and_every_dated_period():
    master = SecurityMaster((Listing(FIRST, "A", day(2), day(4), "stocks"),
                             Listing(SECOND, "B", day(7), day(10), "otc")), "a" * 64)
    history = {"a": [("A", day(2), day(4)), ("B", day(7), day(10))]}
    kwargs = dict(previous=master, reviewed_successions={"a": (FIRST, SECOND)})
    assert allocate_ids(history, **kwargs) == {"a": FIRST}
    with pytest.raises(ValueError, match="multiple permanent IDs"):
        allocate_ids(history, **kwargs, assignments={"a": SECOND})
    with pytest.raises(ValueError, match="reversed"):
        allocate_ids(history, previous=master, reviewed_successions={"a": (SECOND, FIRST)})
    with pytest.raises(ValueError, match="discard"):
        allocate_ids({"a": [("A", day(2), day(4)), ("B", day(8), day(10))]}, **kwargs)
    with pytest.raises(ValueError, match="does not match"):
        allocate_ids({"a": history["a"][:1]}, **kwargs)
    with pytest.raises(ValueError, match="repeated"):
        allocate_ids({**history, "b": history["a"][1:]}, **kwargs)


def test_cash_and_priced_distribution_on_a_reverse_split_leave_only_real_volume_change():
    from data_pipeline.corporate_actions.models import IN_KIND_DISTRIBUTION
    from data_pipeline.processing import DataContract, Pipeline

    builder = runpy.run_path(str(Path(__file__).parents[1] / "scripts/publish_security_histories.py"))
    row = dict(audit="a", shares="0.5", cash_usd="1", prior="10", cash_factor=".9", price_factor="1.2",
               distribution_usd="3", disposition="adjust", ex_date="2024-01-05", day="2024-01-09",
               prior_date="2024-01-04", codes="OLD", sources="issuer", ids="a|b|c", notes="Separate equity.")
    records = [dict(distribution_usd="3", reported_type="distribution", type="distribution")]
    events = tuple(builder["benefits"](row, FIRST, records))
    mark = next(e for e in events if e.event_type == IN_KIND_DISTRIBUTION)
    assert mark.reference_close == 9
    assert mark.price_factor == pytest.approx(2/3)
    assert mark.cash_amount is mark.share_ratio is None
    adjusted = AdjustCorporateActions(snapshot(fixture_master(), events))
    frame = bars(FIRST, [stamp(4), stamp(5)], [10, 12])
    out = Pipeline([adjusted]).run(frame, DataContract(timeframe="1d"))
    assert out.frame["open"].to_list() == pytest.approx([12, 12])
    assert out.frame["volume"].to_list() == [10, 20]
    with pytest.raises(ValueError, match="price-only"):
        replace(mark, share_ratio=2)
    with pytest.raises(ValueError, match="single price-only"):
        snapshot(fixture_master(), [mark, replace(mark, event_id="second")])
    with pytest.raises(ValueError, match="Unverified distribution"):
        list(builder["benefits"](row, FIRST, []))


def test_liquidation_above_last_quote_preserves_cash_plus_remaining_shares():
    from data_pipeline.processing import DataContract, Pipeline

    builder = runpy.run_path(str(Path(__file__).parents[1] / "scripts/publish_security_histories.py"))
    prior, close, cash, ratio = 11.25, .57, 11.322413, .1
    remaining = close * ratio
    factor = remaining / (cash + remaining)
    row = dict(audit="a", shares="0.1", cash_usd=str(cash), prior=str(prior), cash_factor=str(factor),
               price_factor=str(factor / ratio), residual_value=".057", disposition="adjust",
               ex_date="2024-01-05", day="2024-01-05", prior_date="2024-01-04", codes="OLD",
               sources="FINRA", ids="a|b", notes="Liquidating trust with continuing shares.")
    records = [dict(type="liquidation", reported_type="liquidation")]
    events = tuple(builder["benefits"](row, FIRST, records))
    snap = snapshot(fixture_master(), events)
    payload = snap.to_dict()
    assert ActionSnapshot.from_dict(payload).checksum == snap.checksum
    marked = next(e for e in events if e.cash_amount)
    assert marked.residual_value == pytest.approx(remaining)
    assert marked.price_factor == pytest.approx(factor)
    assert all(("residual_value" in e) == bool(e["cash_amount"]) for e in payload["events"])
    result = Pipeline([AdjustCorporateActions(snap)]).run(
        bars(FIRST, [stamp(4), stamp(5)], [prior, close]), DataContract(timeframe="1d"))
    before, after = result.frame["close"]
    assert after / before == pytest.approx((cash + remaining) / prior)
    assert result.frame["volume"].to_list() == [2, 20]
    with pytest.raises(ValueError, match="reviewed security history"):
        replace(snap, methodology_version="1", security_master=None)
    for bad in (dict(residual_value=-1), dict(price_factor=.5), dict(event_type="cash_dividend"),
                dict(share_ratio=.1), dict(source_ref="")):
        with pytest.raises(ValueError, match="residual"):
            replace(marked, **bad)
    for bad in (dict(day="2024-01-08"), dict(distribution_usd=".1"), dict(residual_value="")):
        with pytest.raises(ValueError, match="Unverified"):
            list(builder["benefits"](dict(row, **bad), FIRST, records))
    with pytest.raises(ValueError, match="Unverified liquidation"):
        list(builder["benefits"](row, FIRST, []))


def test_audited_actions_apply_on_ex_date_not_next_quoted_date():
    builder = runpy.run_path(str(Path(__file__).parents[1] / "scripts/publish_security_histories.py"))
    row = dict(audit="a", shares="2", cash_usd="1", prior="10", cash_factor=".9", price_factor=".45",
               disposition="adjust", ex_date="2024-01-05", day="2024-01-09", prior_date="2024-01-04",
               codes="OLD|NEW", ids="a|b", sources="report", notes="")
    terms = list(builder["benefits"](row, FIRST, []))
    assert all(t.effective_at.date() == day(5) and t.symbol == t.security_id == FIRST for t in terms)
    assert [(t.price_factor, t.share_ratio, t.cash_amount) for t in terms] == [(.5, 2., None), (.9, None, 1.)]
    with pytest.raises(ValueError, match="Unverified"):
        list(builder["benefits"](dict(row, prior="20"), FIRST, []))


def test_backtest_one_holding_and_sma_across_rename(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    master.save(app.pipeline.store.data_dir)
    snap = snapshot(master)
    assert SnapshotStore.load(SnapshotStore(tmp_path / "snapshots").save(snap)) == snap
    before = bars("OLD", [stamp(n) for n in (2, 3, 4, 8)], [10, 11, 12, 150])
    after = bars("NEW", [stamp(n) for n in (5, 8, 9, 10)], [11, 10, 9, 8])
    frame = assemble(master, FIRST, "1d", [
        source(tmp_path, "before", before, "OLD", 2, 4), source(tmp_path, "after", after, "NEW", 5, 10),
    ]).frame
    req = DataRequest(FIRST, stamp(2), stamp(11), timeframe="1d", provider="massive")
    raw = app.pipeline.store.write_raw(req, frame, quality=FetchQuality(
        status="reported", provider_version=HISTORY_PREFIX + master.checksum,
    ))
    assert raw_master_id(raw) == master.checksum
    with pytest.raises(ProcessingError, match="permanent"):
        app.pipeline.refetch(raw.dataset_id, confirm=raw.dataset_id)
    with pytest.raises(ProcessingError, match="permanent"):
        app.pipeline.process(raw.dataset_id)
    other = replace(master, evidence_hash="f" * 64)
    other.save(app.pipeline.store.data_dir)
    with pytest.raises(ProcessingError, match="different security"):
        app.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snapshot(other))])
    output = app.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snap)])
    assert adjustment_master_id(output.adjustment_json) == master.checksum
    assert app.pipeline.security_master(output.pipeline_id) == master
    kwargs = dict(start=stamp(4), end=stamp(11), as_of=stamp(12), provider="massive",
                  layer="processed", research_mode="adjusted_price", pipeline_id=output.pipeline_id)
    with pytest.raises(ResearchError, match="multiple"):
        app.backtest(["OLD"], strategies=[rising()], **kwargs)
    run = app.backtest(["OLD_2024", "NEW"], strategies=[rising()], **kwargs)
    assert run.manifest["tickers"] == [FIRST]
    assert run.manifest["corporate_action_adjustment"]["security_master"] == master.checksum
    trades = run.results[0].trades
    assert trades["symbol"].to_list() == [FIRST, FIRST]
    assert trades["price"].to_list() == [12, 10]
    assert dated_names(trades, run.manifest)["ticker"].to_list() == ["OLD", "NEW"]
    assert run.manifest["security_history"][FIRST][0]["start"] == day(4).isoformat()
    assert dated_names(run.results[0].completed_trades, run.manifest).select(
        "entry_ticker", "exit_ticker").row(0) == ("OLD", "NEW")
    assert app.pipeline.read_dataset(raw.dataset_id).equals(frame)
    assert app.load_run(run.run_id).manifest == run.manifest



def test_suspension_filters_preserve_gaps_in_native_and_derived_feeds(tmp_path):
    from data_pipeline.processing import ResampleRegularHours1h
    from data_pipeline.processing.processors.suspensions import ExcludeTradingSuspensions, TradingSuspension
    from research.datasets import prepare_snapshot
    from research.errors import PreflightError

    app = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    master.save(app.pipeline.store.data_dir)
    step = AdjustCorporateActions(snapshot(master))
    opening = stamp(3).replace(hour=14, minute=30)
    times = [opening + timedelta(minutes=15 * n) for n in range(26)]
    prices = [10.0] * len(times)
    prices[3] = 1000.
    raw = app.pipeline.store.write_raw(
        DataRequest(FIRST, stamp(3), stamp(4), timeframe="15m", provider="massive"),
        bars(FIRST, times, prices),
        quality=FetchQuality(status="reported", provider_version=HISTORY_PREFIX + master.checksum),
    )
    order = TradingSuspension(FIRST, times[3], times[4],
                              "https://www.sec.gov/files/litigation/suspensions/2024/34-123456.pdf")
    exclusions = ExcludeTradingSuspensions(master.checksum, (order,))
    resample = ResampleRegularHours1h.for_dates(day(3), day(4), incomplete="aggregate_available")
    with pytest.warns(UserWarning, match="during SEC"):
        native = app.pipeline.process(raw.dataset_id, processors=[step, exclusions])
    with pytest.warns(UserWarning) as warnings:
        hourly = app.pipeline.process(raw.dataset_id, processors=[step, exclusions, resample])
    assert any("during SEC" in str(w.message) for w in warnings)
    assert app.pipeline.read_dataset(raw.dataset_id)["high"].max() == 1000.
    assert app.pipeline.read_dataset(native.dataset_id).height == 25
    assert app.pipeline.read_dataset(hourly.dataset_id)["high"].max() == 10.
    options = dict(tickers=["OLD_2024"], provider="massive", start=stamp(3), end=stamp(4),
                   layer="processed", research_mode="adjusted_price", lookback=0,
                   trade_valid_stretches=True, fill_isolated_intraday_bars=True)
    single = prepare_snapshot(app.pipeline, timeframe="15m", pipeline_id=native.pipeline_id, **options)
    assert single.manifest["unavailable_bars"] == {FIRST: [times[3].isoformat()]}
    assert not single.manifest["synthetic_bars"]
    assert not single.availability[FIRST][3] and not single.observed[FIRST][3]
    with pytest.raises(PreflightError, match="Execution bar has incomplete"):
        prepare_snapshot(app.pipeline, timeframe="1h", pipeline_id=hourly.pipeline_id, **options)
    derived = prepare_snapshot(app.pipeline, timeframe="1h", pipeline_id=hourly.pipeline_id,
                               signal_feed=True, **options)
    assert not derived.manifest["synthetic_bars"]
    assert derived.frames[FIRST]["volume"][0] == 60.
    assert not derived.observed[FIRST][0]


def test_simulation_waits_for_first_eligible_trade_after_a_suspension(tmp_path):
    from research.simulation import Simulator
    from data_pipeline.processing import ResampleRegularHours1h
    from data_pipeline.processing.processors.suspensions import ExcludeTradingSuspensions, TradingSuspension

    app = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    master.save(app.pipeline.store.data_dir)
    opening = stamp(3).replace(hour=14, minute=30)
    times = [opening + timedelta(minutes=15 * n) for n in range(26)]
    raw = app.pipeline.store.write_raw(
        DataRequest(FIRST, stamp(3), stamp(4), timeframe="15m", provider="massive"),
        bars(FIRST, times, [900., *([10.] * 25)]),
        quality=FetchQuality(status="reported", provider_version=HISTORY_PREFIX + master.checksum),
    )
    order = TradingSuspension(FIRST, times[0], times[1],
                              "https://www.sec.gov/files/litigation/suspensions/2024/34-123456.pdf")
    with pytest.warns(UserWarning):
        app.pipeline.process(raw.dataset_id, processors=[
            AdjustCorporateActions(snapshot(master)), ExcludeTradingSuspensions(master.checksum, (order,)),
            ResampleRegularHours1h.for_dates(day(3), day(4), incomplete="aggregate_available"),
        ])
    sim = Simulator(app)
    run = sim.start(start=opening - timedelta(seconds=1), layer="processed", provider="massive", tickers=[FIRST])
    run = sim.place(run, symbol=FIRST, side="buy", quantity=2, limit=11, stop=9)
    run = sim.advance(run, 15, "minute")
    assert not run.trades and run.orders[0].triggered_at is None
    run = sim.advance(run, 1, "second")
    assert run.orders[0].triggered_at == times[1]
    run = sim.advance(run, 45, "minute")
    assert run.positions[FIRST].mark == 10 and run.trades[0].price == 10
    view = sim.research(run).pipeline.list_datasets()
    assert all(order.source not in item.processors_json for item in view)


def test_dashboard_paste_deduplicates_names_and_keeps_old_inputs_separate(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    from data_pipeline.corporate_actions.providers import MassiveActionProvider
    import dashboard.app as dashboard

    app = Research(tmp_path / "data", tmp_path / "runs")
    master = fixture_master()
    master.save(app.pipeline.store.data_dir)
    snap = snapshot(master)
    for symbol in ("OLD", FIRST, SECOND):
        dates = [8, 9, 10] if symbol == SECOND else [2, 3, 4, 5, 8, 9, 10]
        req = DataRequest(symbol, stamp(dates[0]), stamp(11), timeframe="1d", provider="massive")
        frame = bars(symbol, [stamp(d) for d in dates], [20] * len(dates))
        if symbol == "OLD":
            app.pipeline.ingest_frame(req, frame)
        else:
            raw = app.pipeline.store.write_raw(req, frame, quality=FetchQuality(
                status="reported", provider_version=HISTORY_PREFIX + master.checksum,
            ))
            app.pipeline.process(raw.dataset_id, processors=[AdjustCorporateActions(snap)])
    monkeypatch.setattr(dashboard, "Research", lambda **kwargs: app)
    monkeypatch.setattr(MassiveActionProvider, "fetch", lambda *a, **k: pytest.fail("Unexpected fetch"))
    ui = AppTest.from_string("from dashboard.app import main\nmain()", default_timeout=20).run()
    ui.sidebar.radio[0].set_value("Process data").run()
    assert not ui.exception and not ui.error
    assert ui.checkbox(key="process-permanent-ids").value
    assert ui.selectbox(key="process-snapshot").value == snap.checksum
    names = ui.multiselect(key="process-security-tickers").options
    assert len(names) == 2 and "OLD_2024 → NEW" in names[0]
    ui.checkbox(key="process-paste-tickers").check().run()
    ui.text_area(key="process-ticker-list").set_value("OLD_2024,NEW, NEW").run()
    assert any("1 security from 2 unique names · 1 active raw batch ·" in box.value for box in ui.caption)
    assert any("Each security ID is processed once" in box.value for box in ui.caption)
    ui.button(key="process-load-snapshot").click().run()
    assert not ui.exception and not ui.error
    assert not any(b.label in {"Fetch corporate actions from Massive", "Refresh Massive actions"} for b in ui.button)
    assert not any(box.label == "Action coverage start" for box in ui.date_input)
    next(b for b in ui.button if b.label == "Preview processing").click().run()
    assert not ui.exception and not ui.error
    ui.text_area(key="process-ticker-list").set_value("OLD, NEW").run()
    assert any("2 securities from 2 unique names" in box.value for box in ui.caption)
    assert any("reused" in box.value for box in ui.info)
    ui.checkbox(key="process-all-tickers").check().run()
    assert any("All 2 securities selected" in box.value for box in ui.caption)
    ui.checkbox(key="process-permanent-ids").uncheck().run()
    assert any("1 ticker selected · 1 active raw batch ·" in box.value for box in ui.caption)
    assert not any("Each security ID is processed once" in box.value for box in ui.caption)
    assert not any(box.key == "process-snapshot" for box in ui.selectbox)




def test_listing_dates_preserve_trades_suspensions_and_changes(tmp_path):
    from data_pipeline.listing_events import ListingEvidence, load_listing_evidence, save_listing_evidence
    from dashboard.components.security_histories import period_details
    master = fixture_master()
    assert load_listing_evidence(tmp_path, master) == {}
    rows = [ListingEvidence(p.security_id, p.start, p.start, p.end) for p in master.listings]
    source = "https://www.sec.gov/Archives/edgar/data/1234/0000001234-24-000456.txt"
    rows[1] = replace(rows[1], vendor_delisted=day(9), suspended=day(8), suspension_timing="close",
                      form_25=day(16), source=source, suspension_source=source)
    rows[2] = replace(rows[2], first_trade=day(10), finra_otc=day(9), finra_notice="123456")
    for bad in (dict(finra_notice=""), dict(finra_notice="12A"), dict(finra_otc=None),
                dict(finra_otc=day(8)), dict(finra_otc=day(11))):
        with pytest.raises(ValueError, match="FINRA"):
            save_listing_evidence(tmp_path, master, [*rows[:2], replace(rows[2], **bad), rows[3]])
    with pytest.raises(ValueError, match="FINRA"):
        save_listing_evidence(tmp_path, master, [
            replace(rows[0], finra_otc=day(2), finra_notice="123456"), *rows[1:]])
    with pytest.raises(ValueError, match="ticker change"):
        save_listing_evidence(tmp_path, master, [replace(rows[0], vendor_delisted=day(5)), *rows[1:]])
    with pytest.raises(ValueError, match="Inconsistent vendor"):
        save_listing_evidence(tmp_path, master, [rows[0], replace(rows[1], vendor_delisted=day(11)), *rows[2:]])
    with pytest.raises(ValueError, match="Incomplete"):
        save_listing_evidence(tmp_path, master, rows[:3])
    with pytest.raises(ValueError, match="Duplicate"):
        save_listing_evidence(tmp_path, master, rows + rows[:1])
    path = save_listing_evidence(tmp_path, master, reversed(rows))
    assert path == save_listing_evidence(tmp_path, master, rows)
    ledger = load_listing_evidence(tmp_path, master)
    listed = period_details(master, master.listing_on(FIRST, day(5)), ledger)
    assert listed["Change"] == "Formerly OLD"
    assert listed["Vendor delisted"] == day(9)
    assert listed["Form 25 filed"] == day(16)
    assert listed["Suspended"] == day(8)
    otc = period_details(master, master.listing_on(FIRST, day(9)), ledger)
    assert otc["Change"] == "Moved to OTC"
    assert otc["First trade"] == day(10)
    assert otc["FINRA OTC from"] == day(9)
    assert otc["FINRA notice"] == "123456"
    assert listed["FINRA OTC from"] is listed["FINRA notice"] is None
    assert otc["Vendor delisted"] is None
    other = period_details(master, master.listing_on(SECOND, day(9)), ledger)
    assert other["Change"] is None and other["Vendor delisted"] is None
    path.write_bytes(path.read_bytes().replace(b"2024-01-16", b"2024-01-17"))
    with pytest.raises(DataIntegrityError, match="checksum"):
        load_listing_evidence(tmp_path, master)


def test_predecessor_form_25_matches_last_day_of_same_ticker_exchange(tmp_path):
    from data_pipeline.listing_events import ListingEvidence, load_listing_evidence, save_listing_evidence

    master = SecurityMaster((
        Listing(FIRST, "ABC", day(2), day(4), "stocks", "ABC_1"),
        Listing(FIRST, "ABC", day(5), day(8), "stocks", "ABC_2"),
    ), "a" * 64)
    source = "https://www.sec.gov/Archives/edgar/data/1234/0000001234-24-000456.txt"
    old = ListingEvidence(FIRST, day(2), day(2), day(4), form_25=day(4), source=source)
    new = ListingEvidence(FIRST, day(5), day(5), day(8))
    for bad in (dict(form_25=day(5)), dict(last_trade=day(3)),
                dict(vendor_delisted=day(5)), dict(suspended=day(4))):
        with pytest.raises(ValueError, match="ticker change"):
            save_listing_evidence(tmp_path, master, [replace(old, **bad), new])
    save_listing_evidence(tmp_path, master, [old, new])
    ledger = load_listing_evidence(tmp_path, master)
    assert ledger[FIRST, day(2)] == old and ledger[FIRST, day(5)] == new
    assert master.resolve(["ABC", "ABC_1", "ABC_2"]) == (FIRST,)


def test_sec_order_is_timed_and_does_not_imply_a_delisting(tmp_path):
    from data_pipeline.listing_events import ListingEvidence, load_listing_evidence, save_listing_evidence
    from dashboard.components.security_histories import period_details
    master = fixture_master()
    rows = [ListingEvidence(p.security_id, p.start, p.start, p.end) for p in master.listings]
    source = "https://www.sec.gov/files/litigation/suspensions/2024/34-123456.pdf"
    start = datetime(2024, 1, 3, 4, tzinfo=NY)
    rows[0] = replace(rows[0], sec_start=start, sec_end_exclusive=start + timedelta(hours=20),
                      sec_order=source)
    for bad in (dict(sec_order=""), dict(sec_start=start.replace(tzinfo=None)),
                dict(sec_end_exclusive=start), dict(sec_order=source.replace(".gov", ".gov.invalid"))):
        with pytest.raises(ValueError, match="SEC suspension"):
            save_listing_evidence(tmp_path, master, [replace(rows[0], **bad), *rows[1:]])
    save_listing_evidence(tmp_path, master, rows)
    ledger = load_listing_evidence(tmp_path, master)
    assert ledger[FIRST, day(2)] == rows[0]
    listed = period_details(master, master.listing_on(FIRST, day(3)), ledger)
    assert listed["SEC suspension from"] == "2024-01-03 04:00-05:00"
    assert listed["SEC suspension until"] == "2024-01-04 00:00-05:00"
    assert listed["SEC order"] == source
    assert listed["Vendor delisted"] is listed["Suspended"] is None


def test_periods_are_hidden_in_simulations_without_reading_evidence(monkeypatch):
    from types import SimpleNamespace
    import dashboard.components.security_histories as ui
    monkeypatch.setattr(ui, "load_listing_evidence", lambda *_: pytest.fail("future status"))
    ui.show_periods(SimpleNamespace(simulation=object()), fixture_master(), [FIRST])
