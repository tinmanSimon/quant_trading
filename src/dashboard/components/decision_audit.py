"""Details of factor scores, portfolio decisions and signal orders."""

import json

import polars as pl

from dashboard.backtest_tables import paged_table, table_height, table_slice


def rebalance_evidence(ui, result, run_id, *, transform=None):
    ui.subheader("Rebalance decisions")
    rebalances = result.scan_table("rebalances")
    if not table_height(rebalances):
        ui.caption("No rebalances occurred during this interval.")
        return
    paged_table(ui, rebalances, key=f"rebalance-page-{run_id}", label="Rebalances", transform=transform)
    if "rebalance_id" not in rebalances.collect_schema():
        # A strategy hook may supply its own audit tables without join keys.
        return
    ids = rebalances.select(pl.col("rebalance_id").unique(maintain_order=True)).collect().to_series().to_list()
    selected = ui.selectbox("Inspect rebalance", ids, key=f"factor-rebalance-{run_id}")
    for title, table in (("Factor values and scores", "factor_values"),
                         ("Proposed and accepted targets", "targets"),
                         ("Requested orders and outcomes", "orders"),
                         ("Executed trades", "trades"),
                         ("Holdings at execution and subsequent closes", "positions")):
        ui.write(title)
        frame = result.scan_table(table)
        if "rebalance_id" in frame.collect_schema():
            frame = frame.filter(pl.col("rebalance_id") == selected)
        paged_table(ui, frame, key=f"{run_id}-{selected}-{title}", label=title,
                    empty_caption="No records.", transform=transform)


def order_evidence(ui, orders, *, key, number=None, transform=None):
    if "signal_evidence" not in orders.collect_schema():
        return
    if number is None:
        height = table_height(orders)
        if not height:
            return
        number = ui.number_input("Inspect order number", min_value=1, max_value=height, step=1, key=key)
    row = table_slice(orders, number - 1, 1)
    order = (transform(row) if transform else row).row(0, named=True)
    ui.caption(" · ".join(str(order[k]) for k in ("symbol", "side", "timestamp", "position_action",
                                                   "exit_reason", "status", "reason") if order.get(k)))
    if not order["signal_evidence"]:
        ui.caption("No signal evidence was saved for this order.")
        return
    if order.get("exit_reason") == "trailing_stop":
        ui.caption(f"Trailing stop {order['stop_price_exact']} · last updated {order['stop_updated_at']}. "
                   "The table shows the original entry signal.")
    elif order.get("exit_reason") in {"session_close", "max_holding_days", "stop_loss", "take_profit"}:
        ui.caption("This standing exit was set at entry. The table shows the original entry signal.")
    evidence = json.loads(order["signal_evidence"])
    if not evidence:
        return
    rules, factors = [], []
    for name, details in evidence.items():
        for observation in [details, *details.get("other_observations", [])]:
            rules.append({"rule": name, **{k: v for k, v in observation.items()
                                           if k not in ("factors", "other_observations")}})
            for alias, item in observation.get("factors", {}).items():
                factors.append({"rule": name, "factor": alias, **item})
    ui.dataframe(pl.DataFrame(rules, infer_schema_length=None), hide_index=True)
    if factors:
        ui.write("Factor observations at the decision")
        ui.dataframe(pl.DataFrame(factors, infer_schema_length=None), hide_index=True)
