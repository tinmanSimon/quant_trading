"""Retry only outstanding failures in a saved Massive price-adjustment batch."""

from datetime import date, datetime
import json

from .corporate_actions import ActionSnapshot
from .corporate_actions.cache import MassiveActionCache
from .corporate_actions.providers.massive import DEFAULT_ACTION_WORKERS, MassiveActionProvider
from .exceptions import ProcessingError, RequestDataMismatchError
from .massive_identities import require_vendor_tickers
from .models import DataQuery
from .processing import Pipeline
from .processing.processors.price_adjustment import AdjustCorporateActions
from .processing_batch import action_bounds_for_inputs
from .storage.recipes import validate_recipe


def _validate_report(report, timeframe):
    try:
        step, = report["processors"]
        created = datetime.fromisoformat(report["created_at"])
        rows = report["results"]
        symbols = [row["symbol"] for row in rows]
        if (not timeframe or created.tzinfo is None or step["name"] != AdjustCorporateActions.name
                or (rows and not any(row.get("input_timeframe") or row.get("input_ids") for row in rows))
                or step["version"] != AdjustCorporateActions.version
                or len(set(symbols)) != len(symbols)
                or symbols != report["requested_tickers"][:len(rows)]
                or any(row["status"] not in {"Failed", "Saved", "Already processed"}
                       or row.get("input_timeframe", timeframe) != timeframe
                       or (row["status"] == "Failed" and "dataset_id" in row)
                       or ("input_ids" in row and not isinstance(row["input_ids"], list)) for row in rows)):
            raise ValueError
        validate_recipe(report["pipeline_id"], json.dumps([step]))
        snapshot = ActionSnapshot.from_dict(step["config"]["snapshot"])
        if snapshot.source != "massive" or snapshot.methodology_version != "1":
            raise ValueError
    except (TypeError, KeyError, ValueError, AttributeError, RequestDataMismatchError) as error:
        raise ProcessingError(
            "Retry requires a saved Massive adjustment-only report for the specified timeframe."
        ) from error
    return created, snapshot


def _recovered(app, query, ids, created, reference):
    # A retry pins a new snapshot, so the original pipeline ID cannot identify it.
    for item in app.list_datasets(query):
        if item.created_at <= created or set(item.parent_ids) != set(ids) or not item.adjustment_json:
            continue
        metadata = json.loads(item.adjustment_json)
        if (metadata.get("source") != "massive" or metadata.get("methodology") != "1"
                or metadata.get("reference_date") != reference.isoformat()):
            continue
        steps = json.loads(item.processors_json)
        if (len(steps) == 1 and steps[0]["name"] == AdjustCorporateActions.name
                and steps[0]["version"] == AdjustCorporateActions.version
                and app.store._verified_output(query.symbol, ids, item.pipeline_id)):
            return True
    return False


def select_failed_inputs(app, report, *, timeframe):
    """Resolve failed rows only. Legacy reports need a single unambiguous active raw revision."""
    created, snapshot = _validate_report(report, timeframe)
    inputs = {}
    with app.read_session():
        for row in report["results"]:
            if row["status"] != "Failed":
                continue
            symbol = row["symbol"]
            coverage = snapshot.coverage_for(symbol)
            if (not coverage or coverage.end != snapshot.reference_date
                    or coverage.source_basis != "unadjusted"):
                raise ProcessingError(f"{symbol}: missing unadjusted Massive coverage in original report.")
            filters = dict(provider="massive", timeframe=timeframe, symbol=symbol)
            active = app.list_datasets(DataQuery(**filters))
            if "input_ids" in row:
                active = [item for item in active if item.dataset_id in row["input_ids"]]
                if not active or len(active) != len(row["input_ids"]):
                    raise ProcessingError(f"{symbol}: original raw inputs are missing or inactive.")
            elif len(active) != 1:
                raise ProcessingError(f"{symbol}: cannot identify a unique raw revision for this legacy report.")
            require_vendor_tickers(active)
            starts, last = action_bounds_for_inputs(active)
            if (starts[symbol] < coverage.start or last > snapshot.reference_date
                    or ("input_ids" not in row and starts[symbol] != coverage.start)
                    or any(item.created_at > created or item.adjustment_json
                           or item.source_basis == "vendor_adjusted" for item in active)):
                raise ProcessingError(f"{symbol}: raw revisions do not match the original adjustment coverage.")
            ids = [item.dataset_id for item in active]
            if not _recovered(app, DataQuery(layer="processed", **filters), ids, created, snapshot.reference_date):
                inputs[symbol] = ids
    return inputs


def prepare_failed_retry(app, report, *, timeframe, action_workers=DEFAULT_ACTION_WORKERS,
                         action_progress=None, provider=None):
    """Pin new evidence only for outstanding failures. Keep the original reference date."""
    from .corporate_actions.reference_closes import massive_reference_closes

    inputs = select_failed_inputs(app, report, timeframe=timeframe)
    if not inputs:
        return None
    original = report["processors"][0]["config"]["snapshot"]
    starts = {c["symbol"]: date.fromisoformat(c["start"]) for c in original["coverage"]
              if c["symbol"] in inputs}
    if provider is None:
        provider = MassiveActionProvider(client=app.providers.get("massive"))
    snapshot = provider.fetch(
        list(inputs), min(starts.values()), date.fromisoformat(original["reference_date"]),
        coverage_starts=starts, source_basis="unadjusted", workers=action_workers, progress=action_progress,
        cache=MassiveActionCache(app.store.data_dir), reference_closes=massive_reference_closes(app.store, inputs),
    )
    return inputs, Pipeline([AdjustCorporateActions(snapshot)])


def retry_failed(app, report, *, timeframe, action_workers=DEFAULT_ACTION_WORKERS,
                 action_progress=None, progress=None, provider=None):
    """Save a new batch for outstanding failures, or return None if done."""
    prepared = prepare_failed_retry(app, report, timeframe=timeframe, action_workers=action_workers,
                                    action_progress=action_progress, provider=provider)
    if prepared is None:
        return None
    inputs, pipeline = prepared
    return app.process_many(inputs, processors=pipeline,
                            adjust_corporate_actions=False, progress=progress)
