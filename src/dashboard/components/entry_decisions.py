"""Preview entry policies and inspect one account's saved funding decisions."""

from datetime import date

import polars as pl

from dashboard.backtest_tables import paged_table
from research.backtesting.entry_audit import entry_summary


ENTRY_REPORT_HELP = {
    "full": "Full audit saves each entry candidate, its outcome, alpha values and account snapshot.",
    "standard": "Standard saves candidate ranks, scores, reasons and outcomes without the decision inputs.",
    "research": "Research saves entry totals and counts by skip reason only.",
}
_SKIPS = {
    "policy_excluded": "Excluded by policy", "missing_alpha": "Missing alpha",
    "max_fills": "Fill limit reached", "no_available_holdings": "No free slots",
    "insufficient_cash_for_fixed_allocation": "Insufficient cash for fixed allocation",
    "insufficient_cash": "Insufficient cash",
}


def entry_policy(spec):
    """Only file-rule signal workers reserve the entry_policy configuration key."""
    if spec.get("name") == "file_strategy":
        spec = spec["config"].get("worker", {})
    if not isinstance(spec, dict) or spec.get("name") not in ("structured_rules", "python_rules"):
        return None
    config = spec.get("config")
    if not isinstance(config, dict) or config.get("mode") != "signals":
        return None
    policy = config.get("entry_policy")
    if not isinstance(policy, dict) or not isinstance(policy.get("id"), str) or not policy["id"]:
        return None
    alphas, params = policy.get("alphas"), policy.get("parameters", {})
    if not isinstance(alphas, list) or not all(isinstance(a, str) for a in alphas) or not isinstance(params, dict):
        return None
    if policy.get("kind") == "rank_by_alpha" and any(
            params.get(k) is not None and type(params[k]) is not int for k in ("top_n", "max_fills")):
        return None
    return policy


def policy_fields(policy):
    fields = {"Entry policy": policy["id"], "Policy alphas": ", ".join(policy.get("alphas", ())) or "None"}
    params = policy.get("parameters", {})
    if policy.get("kind") == "rank_by_alpha":
        fields["Entry policy"] += " (built-in)"
        settings = ["Lower values first" if params.get("prefer") == "lower" else "Higher values first"]
        if limit := params.get("top_n"):
            settings.append(f"Shortlist limit {limit:,}")
        if fills := params.get("max_fills"):
            settings.append(f"Fill limit {fills:,}")
        fields["Policy parameters"] = " · ".join(settings)
    elif params:
        fields["Policy parameters"] = ", ".join(f"{k}={v!r}" for k, v in sorted(params.items()))
    return fields


def policy_caption(policy):
    fields = policy_fields(policy)
    text = f"Entry policy · {fields['Entry policy']} · Required alphas · {fields['Policy alphas']}"
    if "Policy parameters" in fields:
        text += " · " + fields["Policy parameters"]
    return text


def show_entry_decisions(ui, result, *, key, histories, transform):
    policy = entry_policy(result.strategy_spec)
    summary = entry_summary(result.metadata)
    if not policy and not summary:
        return
    ui.subheader("Entry decisions")
    if policy:
        ui.caption(policy_caption(policy))
    if not summary:
        ui.caption("This run did not save candidate decisions.")
        return
    if not summary["candidates"]:
        ui.caption("No eligible entry signals occurred during this interval.")
        return

    candidates, attempts, skipped = ui.columns(3)
    candidates.metric("Candidates", f"{summary['candidates']:,}")
    candidates.caption(f"{summary['selected']:,} selected by the policy")
    attempts.metric("Entry orders attempted", f"{summary['attempted']:,}")
    attempts.caption(f"{summary['filled']:,} filled, including reduced fills · {summary['rejected']:,} rejected")
    skipped.metric("Skipped entries", f"{summary['skipped']:,}")
    skipped.caption("No order submitted")
    reasons = summary["skip_reasons"]
    if reasons:
        ui.caption(" · ".join(f"{_SKIPS.get(k, k)} {n:,}" for k, n in sorted(reasons.items(), key=lambda p: -p[1])))
    mode = result.metadata.get("report_mode", "full")
    ui.caption(ENTRY_REPORT_HELP[mode])
    if mode == "research":
        return
    with ui.expander("Inspect entry candidates", key=f"entry-decisions-{key}", on_change="rerun") as panel:
        if panel.open:
            _inspect(ui, result.scan_table("entry_decisions"), summary, key, histories, transform)


def _inspect(ui, rows, summary, key, histories, transform):
    schema = rows.collect_schema()
    if not schema:
        ui.caption("No individual entry decisions were saved.")
        return
    ui.caption("Rank is the funding order at each decision close. A blank rank means the candidate was "
               "not selected. Exits can release cash or slots at the next open.")
    reasons = summary["skip_reasons"]
    symbol, outcome, *why, first, last = ui.columns(5 if reasons else 4)
    ticker = symbol.text_input("Ticker", placeholder="All tickers", key=f"entry-ticker-{key}",
                               help="A matching ticker includes the security's full history." if histories else None)
    ticker = ticker.strip().upper()
    status = outcome.selectbox("Outcome", ["filled", "reduced", "rejected", "skipped"], index=None,
                               format_func=str.capitalize, placeholder="All outcomes", key=f"entry-outcome-{key}")
    reason = None
    if reasons and status in (None, "skipped"):
        reason = why[0].selectbox("Skip reason", list(reasons), index=None, placeholder="All reasons",
                                  format_func=lambda k: _SKIPS.get(k, k), key=f"entry-reason-{key}")
    start = first.date_input("Decision from (UTC)", value=None, min_value=date(1900, 1, 1), key=f"entry-from-{key}")
    end = last.date_input("Through (UTC)", value=None, min_value=date(1900, 1, 1), key=f"entry-to-{key}")
    if start and end and start > end:
        ui.warning("The first date must be on or before the last date.")
        return
    height = summary["candidates"]
    if reason:
        rows = rows.filter((pl.col("status") == "skipped") & (pl.col("reason") == reason))
        height = reasons[reason]
    elif status:
        rows = rows.filter(pl.col("status") == status)
        # Summary fills include reduced orders, which have their own row status.
        height = summary[status] if status in ("skipped", "rejected") else None
    if ticker:
        ids = [sid for sid, periods in histories.items() if any(p["ticker"].upper() == ticker for p in periods)]
        rows = rows.filter(pl.col("symbol").str.to_uppercase().is_in([ticker, *ids]))
    day = pl.col("decision_timestamp").dt.date()
    if start:
        rows = rows.filter(day >= start)
    if end:
        rows = rows.filter(day <= end)

    columns = {
        "decision_timestamp": ui.column_config.DatetimeColumn("Decision (UTC)", timezone="UTC"),
        "rank": "Rank", "symbol": "Security" if histories else "Ticker",
        "direction": "Direction", "score": "Score", "policy_reason": "Policy reason",
        "status": "Outcome", "reason": "Outcome reason",
        "timestamp": ui.column_config.DatetimeColumn("Next open (UTC)", timezone="UTC"),
        "record_id": "Trade ID", "max_fills": "Fill limit",
    }
    if "alpha_values" in schema and ui.checkbox("Show decision inputs", key=f"entry-inputs-{key}"):
        columns.update(alpha_values=ui.column_config.JsonColumn("Alpha values"), cash_before="Cash at close ($)",
                       equity_before="Equity at close ($)", available_slots="Slots at close")
    # Project out large JSON inputs by default. Label only the current page.
    rows = rows.select([name for name in columns if name in schema])
    if histories:
        columns["ticker"] = "Ticker at open"
    paged_table(ui, rows, key=f"entry-page-{key}-{ticker!r}-{status}-{reason}-{start}-{end}",
                label="Entry candidates", height=None if ticker or start or end else height,
                empty_caption="No entry candidates match these filters.", transform=transform, column_config=columns)
