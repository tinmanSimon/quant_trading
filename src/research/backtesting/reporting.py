"""Order retention policies. Never infer attempt counts from a reduced ledger."""

import polars as pl


REPORT_MODES = ("full", "standard", "research")


def validate_report_mode(mode):
    if not isinstance(mode, str) or mode not in REPORT_MODES:
        raise ValueError("report_mode must be 'full', 'standard' or 'research'.")
    return mode


def apply_custom_report(result, mode):
    """User-owned engines return eager ledgers. Apply retention only after simulation.

    BacktestResult has already summarized the complete set of attempts. Leave
    unrecognized custom columns and tables without an order status alone.
    """
    result.metadata["report_mode"] = mode
    if mode == "full":
        return
    orders = result.orders
    if "status" in orders.schema and "order_count" in result.metrics:
        rejected = pl.col("status").cast(pl.String).eq("rejected").fill_null(False)
        if mode == "research":
            orders = orders.filter(~rejected)
        elif "signal_evidence" in orders.schema:
            orders = orders.with_columns(pl.when(~rejected).then("signal_evidence").alias("signal_evidence"))
    result.orders = orders
    if mode == "research":
        for name in ("orders", "trades"):
            table = getattr(result, name)
            if "signal_evidence" in table.schema:
                setattr(result, name, table.with_columns(
                    pl.lit(None, dtype=table.schema["signal_evidence"]).alias("signal_evidence")))
