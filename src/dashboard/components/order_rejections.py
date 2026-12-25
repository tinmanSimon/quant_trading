"""Rejection summaries and paged inspection of the selected strategy's orders."""

from collections import Counter
from datetime import date

import polars as pl

from dashboard.backtest_tables import paged_table
from dashboard.components.decision_audit import order_evidence
from research.backtesting.metrics import order_summary


def rejection_columns(ui):
    percent = ui.column_config.NumberColumn
    return {
        "order_count": "Orders",
        "rejected_order_count": "Rejected orders",
        "order_rejection_rate_pct": percent("Order rejection (%)", format="%.2f%%"),
        "entry_rejection_rate_pct": percent("Entry rejection (%)", format="%.2f%%"),
        "exit_rejection_rate_pct": percent("Exit rejection (%)", format="%.2f%%"),
    }


def _label(reason):
    if not reason:
        return "Unspecified"
    if reason == "no_available_holdings":
        return "Portfolio full"
    return reason.replace("_", " ").capitalize()


def _breakdown(groups, metrics):
    reasons = {}
    for group in groups:
        counts = reasons.setdefault(group["reason"] or "", Counter())
        counts[group["position_action"]] += group["count"]
    rows = []
    for reason, counts in reasons.items():
        total = counts.total()
        rows.append({
            "reason": reason,
            **({"entries": counts["entry"], "exits": counts["exit"]} if "entry_order_count" in metrics else {}),
            "rejected_orders": total,
            "of_rejections_pct": 100 * total / metrics["rejected_order_count"],
            "of_orders_pct": 100 * total / metrics["order_count"],
        })
    return pl.DataFrame(rows).sort(["rejected_orders", "reason"], descending=[True, False])


def show_rejections(ui, result, orders, *, key):
    metrics, groups = result.metrics, result.metadata.get("order_rejections")
    if groups is None or "order_count" not in metrics:
        metrics, groups = order_summary(orders)
    if "order_count" not in metrics:
        return  # A custom ledger may not record order statuses.
    ui.subheader("Order rejections")
    if not metrics["order_count"]:
        ui.caption("No orders were submitted.")
        return
    sections = [("Order", "order_count", "rejected_order_count")]
    if "entry_order_count" in metrics:
        sections.extend([("Entry", "entry_order_count", "rejected_entry_count"),
                         ("Exit", "exit_order_count", "rejected_exit_count")])
    for col, (title, count, rejected) in zip(ui.columns(len(sections)), sections):
        rate = metrics[f"{title.lower()}_rejection_rate"]
        col.metric(f"{title} rejection rate", f"{rate:.2%}" if rate is not None else "—")
        col.caption(f"{metrics[rejected]:,} of {metrics[count]:,} rejected" if metrics[count] else "No attempts")
    if not groups:
        return
    summary = _breakdown(groups, metrics)
    counts = dict(summary.select("reason", "rejected_orders").iter_rows())
    ui.dataframe(summary.with_columns(reason=pl.Series([_label(reason) for reason in counts])),
                 hide_index=True, column_config={
                     "reason": "Rejection reason", "entries": "Entries", "exits": "Exits",
                     "rejected_orders": "Rejected orders",
                     "of_rejections_pct": ui.column_config.NumberColumn("Of rejections (%)", format="%.2f%%"),
                     "of_orders_pct": ui.column_config.NumberColumn("Of all orders (%)", format="%.2f%%"),
                 })
    ui.caption("Each order attempt counts separately. A signal repeated on later bars can lead to multiple rejections.")
    mode = result.metadata.get("report_mode", "full")
    if mode == "research":
        ui.caption("Research mode saved totals by reason. Choose Standard or Full audit to keep individual rejections.")
        return
    if mode == "standard" and "signal_evidence" in orders.collect_schema():
        ui.caption("Standard mode keeps signal evidence for executed orders only.")
        orders = orders.drop("signal_evidence")
    # Defer the extra filtered page scan until the user expands this section.
    with ui.expander("Rejected orders", key=f"rejections-{key}", on_change="rerun") as panel:
        if panel.open:
            _rejected_orders(ui, orders, counts, key)


def _rejected_orders(ui, orders, counts, key):
    schema = orders.collect_schema()
    symbol, why, first, last = ui.columns(4)
    ticker = reason = start = end = None
    if "symbol" in schema and schema["symbol"].base_type() in (pl.String, pl.Enum, pl.Categorical):
        ticker = symbol.text_input("Ticker", placeholder="All tickers", key=f"reject-ticker-{key}").strip().upper()
    if "reason" in schema and schema["reason"].base_type() in (pl.String, pl.Enum, pl.Categorical):
        reason = why.selectbox("Rejection reason", list(counts), index=None, placeholder="All reasons",
                               format_func=_label, key=f"reject-reason-{key}")
    stamp = schema.get("timestamp")
    if stamp == pl.Date or isinstance(stamp, pl.Datetime):
        start = first.date_input("From (UTC)", value=None, min_value=date(1900, 1, 1), key=f"reject-from-{key}")
        end = last.date_input("Through (UTC)", value=None, min_value=date(1900, 1, 1), key=f"reject-to-{key}")
        if start and end and start > end:
            ui.warning("The first date must be on or before the last date.")
            return

    match = pl.col("status") == "rejected"
    if ticker:
        match &= pl.col("symbol").cast(pl.String).str.to_uppercase() == ticker
    if reason is not None:
        match &= pl.col("reason").cast(pl.String).fill_null("") == reason
    if start or end:
        day = pl.col("timestamp")
        if isinstance(stamp, pl.Datetime):
            if stamp.time_zone and stamp.time_zone != "UTC":
                day = day.dt.convert_time_zone("UTC")
            day = day.dt.date()
        if start:
            match &= day >= start
        if end:
            match &= day <= end
    # Keep large JSON evidence out of the scan until the user requests one
    # specific order from the original ledger.
    fields = ("order_number", "timestamp", "symbol", "position_action", "side", "reason", "price",
              "requested_quantity", "entry_budget", "cash", "decision_timestamp", "exit_reason", "rebalance_id")
    rows = orders.filter(match).select([name for name in fields if name in schema])
    height = None
    if not (ticker or start or end):
        height = sum(counts.values()) if reason is None else counts[reason]
    page_key = f"reject-page-{key}-{ticker!r}-{reason!r}-{start}-{end}"
    page = paged_table(ui, rows, key=page_key, label="Rejected orders", height=height,
                       empty_caption="No rejected orders match these filters.",
                       column_config={"order_number": "Order #", "timestamp": "Time (UTC)", "symbol": "Ticker",
                                      "position_action": "Action", "side": "Side", "reason": "Reason"})
    if page is not None and page.height and "signal_evidence" in schema:
        number = ui.selectbox("Inspect rejected order", page["order_number"].to_list(), index=None,
                              placeholder="Select an order number on this page",
                              key=f"evidence-{page_key}-{page['order_number'][0]}")
        if number is not None:
            order_evidence(ui, orders, key=key, number=number)
