"""Retrospective security selectors shared by the market data workspaces."""

from collections import Counter, defaultdict
from itertools import groupby
import re

import polars as pl
import streamlit as st

from data_pipeline.exceptions import DataIntegrityError
from data_pipeline.listing_events import load_listing_evidence
from data_pipeline.security_master import adjustment_master_id, is_security_id, load_master, raw_master_id


def raw_universe(memory, items, *, key):
    """Only one generation at a time. Never bulk-select both vendors and their derived ID copies."""
    histories = defaultdict(list)
    originals = []
    for item in items:
        master_id = raw_master_id(item)
        if master_id:
            histories[master_id].append(item)
        else:
            originals.append(item)
    if not histories:
        return items
    if originals and not memory.widget(
        st.checkbox, "Follow ticker changes", value=True, key=key,
        help="Carry each holding across ticker changes. Turn this off to use the original Massive "
             "symbols and older dated histories, including their saved processing pipelines.",
    ):
        return originals
    keys = sorted(histories)
    digest = keys[0] if len(keys) == 1 else memory.widget(
        st.selectbox, "Security master", options=keys, key=key + "-master", format_func=lambda k: k[:12],
    )
    return histories[digest]


def history_key(item):
    if getattr(item, "layer", None) == "processed" or getattr(item, "adjustment_json", ""):
        return adjustment_master_id(getattr(item, "adjustment_json", ""))
    return raw_master_id(item)


def selected_master(research, items):
    """Only expose paths in retrospective views with a consistent master."""
    if getattr(research, "simulation", None) is not None:
        return None
    return master_for_items(research.pipeline, items)


def master_for_items(pipeline, items):
    """Verify one retrospective security master shared by all selected revisions."""
    if not items:
        return None
    keys = {history_key(item) for item in items}
    if not keys - {None}:
        return None
    if len(keys) != 1:
        raise DataIntegrityError("Choose pipelines from one security history snapshot for all timeframes.")
    master = load_master(pipeline.store.data_dir, keys.pop())
    if any(item.request.symbol not in master.by_id for item in items):
        raise DataIntegrityError("A local history is missing from the selected security master.")
    return master


def alias_selection(master, requested, available):
    """Return all disjoint matches for processing. Never infer ticker case or join issuers."""
    selected, missing, reused, incomplete = {}, [], {}, []
    for name in requested:
        candidates = master.matching(name)
        found = [s for s in candidates if s in available]
        if not found:
            missing.append(name)
            continue
        selected.update(dict.fromkeys(found))
        if len(candidates) > 1:
            reused[name] = found
        incomplete.extend(s for s in candidates if s not in available)
    return list(selected), missing, reused, incomplete


def period_details(master, p, ledger):
    """Dates that describe a transition without changing the research position."""
    data = ledger.get((p.security_id, p.start))
    path = master.by_id[p.security_id]
    i = path.index(p)
    previous = path[i - 1] if i else None
    change = []
    if previous:
        if previous.market != p.market:
            change.append("Moved to OTC" if p.market == "otc" else "Moved to exchange")
        if previous.ticker != p.ticker:
            change.append(f"Formerly {previous.ticker}")
    row = {
        "Ticker": p.ticker, "Dated name": p.local_alias or None,
        "From": p.start, "Through": p.end, "Market": "OTC" if p.market == "otc" else "Listed",
        "Change": " · ".join(change) or None,
    }
    if data:
        row.update({
            "First trade": data.first_trade, "Last trade": data.last_trade,
            "Vendor delisted": data.vendor_delisted,
            "FINRA OTC from": data.finra_otc,
            "FINRA notice": data.finra_notice or None,
            "Suspended": data.suspended, "Timing": data.suspension_timing or None,
            "Form 25 filed": data.form_25, "Scheduled removal": data.scheduled_removal,
            "Filing": data.source or None, "Suspension source": data.suspension_source or None,
            "SEC suspension from": data.sec_start.isoformat(" ", "minutes") if data.sec_start else None,
            "SEC suspension until": data.sec_end_exclusive.isoformat(" ", "minutes") if data.sec_end_exclusive else None,
            "SEC order": data.sec_order or None,
        })
    else:
        row.update({"OTC from": p.left_exchange, "Reported terminal date": p.reported_end})
    row["Name"] = p.name
    return row


def show_periods(research, master, symbols, *, title="Symbol and exchange history"):
    """Keep actual venue transitions distinct from the retirement of a ticker name."""
    if getattr(research, "simulation", None) is not None:
        return
    periods = [p for sid in dict.fromkeys(symbols) for p in master.by_id.get(sid, ())]
    if not periods:
        return
    with st.expander(f"{title} · {len(periods):,} periods"):
        try:
            ledger = load_listing_evidence(research.pipeline.store.data_dir, master)
        except DataIntegrityError:
            st.warning("The supplementary listing dates could not be verified. Showing the saved master only.")
            ledger = {}
        st.caption("These dates are retrospective. A name change or a move to OTC keeps the same position. "
                   "The exchange's scheduled removal date can differ from suspension, filing, "
                   "the FINRA OTC addition and first OTC trade. "
                   "Temporary SEC orders are shown separately in Eastern time, excluding the end instant. "
                   "A blank date means no matching evidence was assigned.")
        links = {name: st.column_config.LinkColumn(display_text="Source" if name == "Suspension source" else "SEC")
                 for name in ("Filing", "Suspension source", "SEC order")} if ledger else {}
        st.dataframe([period_details(master, p, ledger) for p in periods], hide_index=True,
                     column_config=links)


def ticker_label(symbol, labels=None):
    """Keep the internal symbol as the widget value, even when its ticker is unavailable."""
    label = (labels or {}).get(symbol)
    if is_security_id(symbol):
        return label if label and symbol not in label else "Ticker unavailable"
    return label or symbol


def ticker_text(text, labels=None):
    """Translate security keys embedded in a message for display only."""
    if text is None:
        return None
    return re.sub(r"SID_[0-9A-F]{32}", lambda match: ticker_label(match.group(), labels), str(text))


def period_labels(symbols, periods):
    """Distinguish reused names and original vendor symbols in Streamlit's reverse lookup."""
    symbols = set(symbols)
    labels = {}
    for symbol in sorted(filter(is_security_id, symbols)):
        names = (name for _, _, name in periods.get(symbol, ()))
        # A move to OTC may keep the same ticker. Preserve actual changes, including A → B → A.
        labels[symbol] = " → ".join(name for name, _ in groupby(names)) or ticker_label(symbol)
    counts = Counter(labels.values())
    used = symbols.difference(labels)
    suffixes = Counter()
    for symbol, label in labels.items():
        if (counts[label] > 1 or label in used) and (path := periods.get(symbol)):
            label = f"{label} · {path[0][0]} – {path[-1][1]}"
        # Two unlabelled histories or separate snapshots can still collide.
        candidate = label
        while candidate in used:
            suffixes[label] += 1
            candidate = f"{label} ({suffixes[label] + 1})"
        used.add(candidate)
        labels[symbol] = candidate
    return labels


def master_periods(master, symbols):
    """Return each security's dated exchange tickers in chronological order."""
    return {s: tuple((p.start, p.end, p.ticker) for p in master.by_id.get(s, ())) for s in symbols}


def master_labels(master, symbols, *, dated=False):
    """Show the exchange ticker path for each selected security in a retrospective view."""
    symbols = set(symbols)
    if dated:
        # Processing also accepts the exact dated aliases as pasted input.
        return {s: master.describe(s).removesuffix(f" · {s}") for s in symbols if s in master.by_id}
    return period_labels(symbols, master_periods(master, symbols))


def catalog_labels(research, items):
    """Market data can contain original vendor symbols alongside full security histories."""
    symbols = {item.request.symbol for item in items}
    if not any(map(is_security_id, symbols)):
        return {}
    if getattr(research, "simulation", None) is not None:
        # Only the pinned pipeline knows which periods are visible at this clock.
        periods = research.pipeline.ticker_periods(symbols)
    else:
        groups = defaultdict(set)
        for item in items:
            if key := history_key(item):
                groups[key].add(item.request.symbol)
        periods = {}
        for key, group in groups.items():
            master = load_master(research.pipeline.store.data_dir, key)
            periods.update(master_periods(master, group))
    return period_labels(symbols, periods)


def dated_names(page, manifest):
    """Annotate only the visible page. Preserve durable portfolio keys and reported fill dates."""
    histories = manifest.get("security_history")
    if not histories or "symbol" not in page.columns:
        return page
    labels = []
    for col, title in (("entry_timestamp", "entry_ticker"), ("exit_timestamp", "exit_ticker"),
                       ("timestamp", "ticker")):
        if col not in page.columns or title in page.columns:
            continue
        names = []
        for sid, stamp in page.select("symbol", col).iter_rows():
            day = stamp.date().isoformat() if stamp is not None else ""
            names.append(next((p["ticker"] for p in histories.get(sid, ())
                               if p["start"] <= day <= p["end"]), None))
        labels.append(pl.Series(title, names, dtype=pl.String))
    return page.with_columns(labels).select(*(s.name for s in labels), *page.columns) if labels else page
