"""Interactive intersections of saved ticker classifications.

Analyses opt in by returning a ``Ticker classifications`` table. Reading that
table never imports the analysis or reruns its calculations.
"""

from copy import deepcopy

import polars as pl
import streamlit as st

from dashboard.components.security_histories import ticker_label, ticker_text
from research.analysis.batch.aggregation import aggregate_metrics


PATTERNS = {
    "newly_observed": "Newly observed tickers",
    "constant_price": "Constant recent price (possible suspension)",
    "extremely_low": "Extremely low price",
    "relatively_low": "Relatively low price",
    "remaining_price": "Remaining prices",
}
CHOICES = ("Ignore", "Keep matching tickers", "Exclude matching tickers")
_TABLE = "Ticker classifications"


def _classification_rows(table):
    rows = table.get("rows")
    if not isinstance(rows, list) or len(rows) != len(PATTERNS):
        raise ValueError("Expected one classification for each of the five patterns.")
    clean = []
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Classification rows must be objects.")
        pattern = row.get("pattern")
        if not isinstance(pattern, str) or pattern not in PATTERNS or pattern in seen:
            raise ValueError("Classification patterns must be known and unique.")
        if "matched" not in row or (row["matched"] is not None and type(row["matched"]) is not bool):
            raise ValueError("A classification must be true, false, or unknown.")
        if not all(isinstance(row.get(name), str) and row[name].strip() for name in ("label", "reason")):
            raise ValueError("Classification labels and reasons must be nonempty text.")
        clean.append({name: row[name] for name in ("pattern", "label", "matched", "reason")})
        seen.add(pattern)
    return clean


def load_classifications(store, manifest, instance_id, cache=None):
    """Read compact classifications without opening any ticker detail files.

    Old runs without compact classifications keep their ordinary results view.
    Scanning full reports here blocks the UI for large or unrelated saved runs.
    """
    classifications, errors = {}, {}
    for ticker in manifest["request"]["tickers"]:
        entry = manifest["tickers"][ticker]
        status = entry.get("analysis_status", {}).get(instance_id, entry["status"])
        table = entry.get("summaries", {}).get(instance_id, {}).get("classification_table")
        if status != "completed" or table is None:
            continue
        try:
            classifications[ticker] = _classification_rows(table)
        except (ValueError, TypeError, AttributeError) as error:
            classifications[ticker] = []
            errors[ticker] = str(error)
    return classifications, errors


def apply_filters(classifications, choices, tickers=None):
    """Intersect active conditions; unknown never passes keep or exclude."""
    if any(pattern not in PATTERNS or choice not in CHOICES for pattern, choice in choices.items()):
        raise ValueError("Unsupported pattern filter.")
    active = {pattern: choice for pattern, choice in choices.items() if choice != "Ignore"}
    selected = []
    for ticker in classifications if tickers is None else tickers:
        if ticker not in classifications:
            continue
        flags = {row["pattern"]: row.get("matched") for row in classifications[ticker]}
        if all(flags.get(pattern) is (choice == "Keep matching tickers")
               for pattern, choice in active.items()):
            selected.append(ticker)
    return selected


def _subset_table(tickers, values, *, reasons=None, labels=None):
    # Custom metrics may be named ticker/reason; avoid overwriting identity.
    names = dict.fromkeys(name for ticker in tickers for name in values.get(ticker, {}))
    used, display = {"ticker", "reason"}, {}
    for name in names:
        label = name
        while label in used:
            label = "metric: " + label
        display[name] = label
        used.add(label)
    rows = [{"ticker": ticker_label(ticker, labels),
             **({"reason": ticker_text(reasons[ticker], labels)} if reasons is not None else {}),
             **{display[name]: value for name, value in values.get(ticker, {}).items()}}
            for ticker in tickers]
    return pl.DataFrame(rows, infer_schema_length=None)


def _summary(tickers, values, specs, *, key):
    if not specs:
        return
    overall = aggregate_metrics({ticker: values.get(ticker, {}) for ticker in tickers}, specs)
    st.dataframe(pl.DataFrame([{"metric": name, **value} for name, value in overall.items()],
                              infer_schema_length=None), hide_index=True, width="stretch", key=key)


def render_pattern_filters(store, manifest, instance_id, values, specs, memory, prefix, *, labels=None):
    """Render independent cohorts and the applied intersection after stage one."""
    classifications, errors = load_classifications(store, manifest, instance_id)
    if not classifications:
        return
    st.subheader("Pattern results")
    st.caption("Each pattern below starts from all completed ticker results. Newly observed history "
               "does not establish an IPO date; constant closes indicate a possible suspension. "
               "Insufficient data is unknown and cannot pass an active keep or exclude filter.")
    by_pattern = {pattern: {ticker: next((row for row in rows if row["pattern"] == pattern),
                                       {"matched": None, "reason": "Classification unavailable."})
                            for ticker, rows in classifications.items()} for pattern in PATTERNS}
    for pattern, label in PATTERNS.items():
        rows = by_pattern[pattern]
        matches = [ticker for ticker, row in rows.items() if row["matched"] is True]
        unknown = [ticker for ticker, row in rows.items() if row["matched"] is None]
        with st.expander(f"{label}: {len(matches):,} matches · {len(unknown):,} unknown"):
            if matches:
                st.dataframe(_subset_table(matches, values, labels=labels,
                                          reasons={ticker: rows[ticker]["reason"] for ticker in matches}),
                             hide_index=True, width="stretch", key=f"{prefix}-pattern-{pattern}-matches")
            else:
                st.info("No matching tickers for this pattern.")
            _summary(matches, values, specs, key=f"{prefix}-pattern-{pattern}-summary")
            if unknown:
                st.caption("Tickers with insufficient data")
                st.dataframe(_subset_table(unknown, {}, labels=labels,
                                          reasons={ticker: rows[ticker]["reason"] for ticker in unknown}),
                             hide_index=True, width="stretch", key=f"{prefix}-pattern-{pattern}-unknown")
    unavailable = [ticker for ticker in manifest["request"]["tickers"] if ticker not in classifications or ticker in errors]
    if unavailable:
        with st.expander(f"Unavailable classification results ({len(unavailable):,})"):
            st.dataframe(pl.DataFrame([{
                "ticker": ticker_label(ticker, labels),
                "status": manifest["tickers"][ticker].get("analysis_status", {}).get(instance_id,
                           manifest["tickers"][ticker]["status"]),
                "reason": ticker_text(errors.get(ticker) or manifest["tickers"][ticker].get("error"), labels) or
                          "No saved classification table is available for this analysis.",
            } for ticker in unavailable]), hide_index=True, width="stretch", key=prefix + "-pattern-unavailable")

    st.subheader("Combine pattern filters")
    st.caption("All active conditions must hold (AND). Apply changes to update the combined results. "
               "These controls reuse the saved analysis; they do not run it again.")
    try:
        settings = manifest.get("aggregation", {})
        saved = settings.get("pattern_filters", {}).get(instance_id, {})
        applied = {pattern: saved.get(pattern, "Ignore") for pattern in PATTERNS}
        if any(choice not in CHOICES for choice in applied.values()):
            raise ValueError("Saved pattern selections are invalid.")
    except (OSError, ValueError, TypeError, AttributeError) as error:
        st.error(f"Could not load pattern filters: {error}")
        return
    drafts = {pattern: memory.widget(st.selectbox, label, options=CHOICES,
                                     index=CHOICES.index(applied[pattern]), key=f"{prefix}-pattern-{pattern}")
              for pattern, label in PATTERNS.items()}
    if st.button("Apply filters", key=prefix + "-apply-pattern-filters"):
        try:
            settings = deepcopy(store.load_manifest(manifest["run_id"]).get("aggregation", {}))
            settings.setdefault("pattern_filters", {})[instance_id] = drafts
            store.save_aggregation(manifest["run_id"], settings)
            manifest["aggregation"] = settings
            applied = drafts
            memory.save()
        except (OSError, ValueError, TypeError) as error:
            st.error(f"Could not save pattern filters: {error}")
    if drafts != applied:
        st.caption("Filter changes have not been applied. The combined results use the saved selections below.")
    active = [f"{PATTERNS[pattern]}: {choice}" for pattern, choice in applied.items() if choice != "Ignore"]
    st.caption("Applied: " + ("; ".join(active) if active else "No pattern filters"))
    price_keeps = [pattern for pattern in ("extremely_low", "relatively_low", "remaining_price")
                   if applied[pattern] == "Keep matching tickers"]
    if len(price_keeps) > 1:
        st.info("The price bands do not overlap. Keeping more than one price band with AND produces no matches.")
    selected = apply_filters(classifications, applied)
    # A malformed table is an unavailable result even when no filters are active.
    selected = [ticker for ticker in selected if ticker not in errors]
    st.subheader("Combined results")
    st.caption(f"{len(selected):,} tickers satisfy all {len(active):,} active conditions, in original ticker order.")
    if selected:
        st.dataframe(_subset_table(selected, values, labels=labels), hide_index=True,
                     width="stretch", key=prefix + "-pattern-combined-tickers")
    else:
        st.info("No tickers satisfy all applied pattern filters.")
    _summary(selected, values, specs, key=prefix + "-pattern-combined-summary")
    st.caption("Combined and pattern summaries use the same metric aggregation settings as stage one. "
               "Missing values do not contribute; an empty cohort has no aggregate observation.")
