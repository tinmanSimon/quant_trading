"""Metrics use the initial cash baseline, including all entry costs."""

from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal, localcontext
import math

import polars as pl


@dataclass(slots=True)
class OrderTotals:
    """Count attempts as they are written, including retries and reduced fills."""

    by_action: bool
    attempts: Counter = field(default_factory=Counter)
    rejected: Counter = field(default_factory=Counter)

    def add(self, status, reason, action=None, count=1):
        self.attempts[action] += count
        if status == "rejected":
            self.rejected[action, reason] += count

    def summary(self):
        total, rejected = self.attempts.total(), self.rejected.total()
        metrics = dict(order_count=total, rejected_order_count=rejected,
                       order_rejection_rate=rejected / total if total else None)
        # A buy can cover a short. Only an explicit position action identifies
        # entry/exit attempts. Target-weight adjustments have no such split.
        if self.by_action:
            for action in ("entry", "exit"):
                total = self.attempts[action]
                rejected = sum(n for (a, _), n in self.rejected.items() if a == action)
                metrics[f"{action}_order_count"] = total
                metrics[f"rejected_{action}_count"] = rejected
                metrics[f"{action}_rejection_rate"] = rejected / total if total else None
        reasons = [dict(position_action=action, reason=reason, count=count)
                   for (action, reason), count in self.rejected.items()]
        reasons.sort(key=lambda r: (-r["count"], r["reason"] or "", r["position_action"] or ""))
        return metrics, reasons


def order_summary(orders: pl.LazyFrame) -> tuple[dict, list[dict]]:
    """Summarize custom or older ledgers without reading prices, evidence or trade details."""
    schema = orders.collect_schema()

    def text_column(name):
        return name in schema and schema[name].base_type() in (pl.String, pl.Enum, pl.Categorical, pl.Null)

    if not text_column("status"):
        return {}, []
    totals = OrderTotals(by_action=text_column("position_action"))
    keys = ["status"]
    if totals.by_action:
        keys.append("position_action")
    if text_column("reason"):
        keys.append("reason")
    counts = orders.group_by(keys).len().collect(engine="streaming")
    for row in counts.iter_rows(named=True):
        totals.add(row["status"], row.get("reason"), row.get("position_action"), row["len"])
    return totals.summary()


@dataclass
class TradeTotals:
    """Accumulate each fill under the ledger's 800-digit decimal context."""

    count: int = 0
    fees: Decimal = Decimal(0)

    def add(self, trade):
        self.count += 1
        self.fees += Decimal(trade["fees_exact"])


def calculate_metrics(equity: pl.DataFrame, trades: pl.DataFrame | TradeTotals) -> dict:
    with localcontext() as context:
        context.prec = 800
        values = [Decimal(value) for value in equity["equity_exact"]]
        initial, final = values[0], values[-1]
        peak = trough = initial
        drawdown = Decimal(0)
        # With one positive running peak, only its lowest subsequent value
        # can set the maximum drawdown. Retain the original Decimal division
        # at each peak boundary, including the final unfinished decline.
        for value in values:
            if value > peak:
                if trough < peak:
                    drawdown = max(drawdown, (peak - trough) / peak)
                peak = trough = value
            elif value < trough:
                trough = value
        drawdown = max(drawdown, (peak - trough) / peak)
        if isinstance(trades, TradeTotals):
            fees, count = trades.fees, trades.count
        else:
            fees = sum((Decimal(value) for value in trades["fees_exact"]), Decimal(0))
            count = trades.height
        result = {
            "initial_cash": float(initial),
            "final_equity": float(final),
            "final_equity_exact": str(final),
            "total_return": float(final / initial - 1),
            "max_drawdown": float(drawdown),
            "trade_count": count,
            "total_fees": float(fees),
            "total_fees_exact": str(fees),
            "open_shares": equity["holdings"][-1],
            "return_basis": "price_return_excluding_dividends",
        }
        if any(isinstance(value, float) and not math.isfinite(value) for value in result.values()):
            raise ValueError("Backtest metrics exceed the supported Float64 display range.")
        return result
