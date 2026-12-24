"""Batch efficiency without sharing one ticker's adjustment state with another."""

from dataclasses import replace
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from data_pipeline.corporate_actions.models import ActionCoverage, ActionSnapshot, CorporateAction
from data_pipeline.exceptions import ProcessingError
from data_pipeline.processing import DataContract, Pipeline, load_pipeline
from data_pipeline.processing.processors.price_adjustment import AdjustCorporateActions, factors
from data_pipeline.schemas import OHLCV_SCHEMA

NY = ZoneInfo("America/New_York")


def snapshot():
    coverage = tuple(ActionCoverage(t, date(2024, 1, 1), date(2024, 1, 31),
                                    security_id=t, source_basis="unadjusted") for t in ("AAA", "BBB"))
    split = CorporateAction("split", "AAA", "forward_split", datetime(2024, 1, 3, tzinfo=NY),
                            security_id="AAA", share_ratio=2)
    dividend = CorporateAction("cash", "AAA", "cash_dividend", datetime(2024, 1, 4, tzinfo=NY),
                               security_id="AAA", price_factor=.98)
    return ActionSnapshot("verified", date(2024, 1, 31), datetime(2024, 2, 1, tzinfo=UTC),
                          coverage, (split, dividend))


def bars(symbol="AAA"):
    return pl.DataFrame([(datetime(2024, 1, day, tzinfo=UTC), symbol, 100., 110., 90., 100., 20.)
                         for day in (2, 3, 4)], schema=OHLCV_SCHEMA, orient="row")


def test_cached_indexes_checksum_and_pipeline_identity_are_outside_recipe(monkeypatch):
    snap = snapshot()
    pipe = Pipeline([AdjustCorporateActions(snap)])
    original = snap.to_dict()
    assert snap.events_for("AAA") == snap.events
    assert snap.events_for("BBB") == () and snap.coverage_for("BBB") == snap.coverage[1]
    assert not snap.events_for("OTHER") and snap.coverage_for("OTHER") is None
    checksum = snap.checksum
    assert snap.to_dict() == original
    assert pipe.identities[0]["config"]["snapshot"] == original
    assert load_pipeline(pipe.canonical_json).fingerprint == pipe.fingerprint
    modified = replace(snap, events=())
    assert modified.events_for("AAA") == () and modified.checksum != checksum

    def unexpected(*args):
        pytest.fail("A warm pipeline must not serialize the entire action snapshot per ticker.")

    monkeypatch.setattr(ActionSnapshot, "to_dict", unexpected)
    for symbol in ("AAA", "BBB", "AAA"):
        pipe.verify_identities()
        output = pipe.run(bars(symbol), DataContract("1d"))
        assert output.frame["close"][0] == (49. if symbol == "AAA" else 100.)
        assert checksum in output.contract.adjustment_json


def test_factor_schedule_reused_within_transform_and_scoped_by_ticker_range_and_convention(monkeypatch):
    real_terms = factors.event_factors
    calls = []

    def counted(events, convention):
        calls.append((tuple(event.event_id for event in events), convention))
        return real_terms(events, convention)

    monkeypatch.setattr(factors, "event_factors", counted)
    pipe = Pipeline([AdjustCorporateActions(snapshot())])
    daily = DataContract("1d")
    for _ in range(2):
        assert pipe.run(bars(), daily).frame["close"].to_list() == [49., 98., 100.]
    assert pipe.run(bars("BBB"), daily).frame["close"].to_list() == [100.] * 3
    # 00:00 UTC on an ex-date is still the previous evening in New York.
    assert pipe.run(bars(), DataContract("15m")).frame["close"].to_list() == [49., 49., 98.]
    assert pipe.run(bars().slice(1), daily).frame["close"].to_list() == [98., 100.]
    assert calls == [(("split", "cash"), "session_date"), ((), "session_date"),
                     (("split", "cash"), "bar_start"), (("cash",), "session_date")]


def test_reusing_factors_does_not_skip_input_validation():
    processor = AdjustCorporateActions(snapshot())
    processor.transform(bars(), DataContract("1d"))
    late = bars().with_columns(pl.col("timestamp").dt.offset_by("1mo"))
    with pytest.raises(ProcessingError, match="after the adjustment reference date"):
        processor.transform(late, DataContract("1d"))


def test_snapshot_cannot_retain_mutable_audit_fields_after_checksum():
    original = snapshot()
    with pytest.raises(ValueError, match="details must be a string"):
        replace(original.coverage[0], details=[])
    with pytest.raises(ValueError, match="details must be a string"):
        replace(original.events[0], details={})


def test_cached_identity_rejects_replaced_snapshot_and_does_not_trust_subclasses():
    original = snapshot()
    builtin = AdjustCorporateActions(original)
    pipe = Pipeline([builtin])
    object.__setattr__(builtin, "snapshot", replace(original, events=()))
    with pytest.raises(ProcessingError, match="identity/config changed"):
        pipe.verify_identities()

    class Custom(AdjustCorporateActions):
        settings = {"scale": 1.}

        @property
        def config(self):
            return {**super().config, "settings": self.settings}

    custom = Custom(original)
    pipe = Pipeline([custom])
    custom.settings["scale"] = 2.
    with pytest.raises(ProcessingError, match="identity/config changed"):
        pipe.verify_identities()
    with pytest.raises(ProcessingError, match="identity/config changed"):
        pipe.run(bars(), DataContract("1d"))
