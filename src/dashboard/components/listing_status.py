"""Display retrospective listing dates only for the processed snapshot they describe."""

import csv
from datetime import date
import json
from pathlib import Path
import re

import streamlit as st


def snapshot_checksum(adjustment):
    """Read the small adjustment record without expanding the full saved recipe."""
    try:
        metadata = json.loads(adjustment)
    except (TypeError, ValueError):
        return None
    value = metadata.get("snapshot_checksum") if isinstance(metadata, dict) else None
    return value if isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) else None


def listing_dates(research, items):
    """Return known (delisting, first OTC) dates by local symbol for this selection."""
    # Simulation views, including archived runs, must not even read future listing evidence.
    if getattr(research, "simulation", None) is not None or not items:
        return {}
    if any(getattr(item, "layer", None) != "processed" or item.request.provider != "massive"
           or not getattr(item, "active", False)
           for item in items):
        return {}
    adjustments = {getattr(item, "adjustment_json", "") for item in items}
    if len(adjustments) != 1 or not (adjustment := adjustments.pop()):
        return {}
    try:
        if not (checksum := snapshot_checksum(adjustment)):
            return {}
        root = Path(research.pipeline.store.data_dir).resolve()
        path = root / "metadata" / "listing_status" / f"{checksum}.csv"
        if path.resolve() != path or not path.is_file():
            return {}
        symbols = {item.request.symbol for item in items}
        result = {}
        with path.open(encoding="utf-8", newline="") as file:
            for row in csv.DictReader(file):
                symbol = row["local_symbol"]
                if row["include"] != "1" or symbol not in symbols:
                    continue
                delisted = row["delisted_on"]
                otc = row["otc_start"]
                if delisted or otc:
                    if symbol in result:
                        raise ValueError("Duplicate listing dates.")
                    result[symbol] = (date.fromisoformat(delisted) if delisted else None,
                                      date.fromisoformat(otc) if otc else None)
        return result
    except (OSError, ValueError, KeyError, csv.Error):
        st.warning("Listing dates are unavailable for this snapshot.")
        return {}
