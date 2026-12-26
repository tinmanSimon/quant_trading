"""Reconcile each entry policy decision with its next-open execution."""

from collections import Counter
import json

import polars as pl

from .engine import TIMESTAMP
from .streaming import LedgerTable


DECISION_SCHEMA = {
    "decision_timestamp": TIMESTAMP, "timestamp": TIMESTAMP,
    "symbol": pl.String, "direction": pl.String, "rank": pl.Int64,
    "score": pl.Float64, "policy_reason": pl.String,
    "status": pl.String, "reason": pl.String, "record_id": pl.Int64, "max_fills": pl.Int64,
}
FULL_DECISION_SCHEMA = {
    **DECISION_SCHEMA, "alpha_values": pl.String, "cash_before": pl.Float64,
    "equity_before": pl.Float64, "available_slots": pl.Int64,
}
ENTRY_COUNTS = ("candidates", "selected", "attempted", "filled", "rejected", "skipped")


def entry_summary(metadata):
    """Recognize saved engine totals without claiming unrelated custom metadata."""
    if metadata.get("simultaneous_entry_priority") != "entry_policy":
        return None
    summary = metadata.get("entry_summary")
    if not isinstance(summary, dict) or not isinstance(summary.get("skip_reasons"), dict):
        return None
    if any(type(summary.get(k)) is not int or summary[k] < 0 for k in ENTRY_COUNTS):
        return None
    if any(type(n) is not int or n < 0 for n in summary["skip_reasons"].values()):
        return None
    return summary


class EntryAudit:
    """One account's totals and optional streamed decision rows.

    The attempted orders are always a prefix of the policy's chosen order.
    Stream that prefix directly, then account for the unused choices and
    omissions without inspecting any additional opening prices.
    """

    def __init__(self, destination, report_mode):
        self.full = report_mode == "full"
        self.table = None
        if report_mode != "research":
            schema = FULL_DECISION_SCHEMA if self.full else DECISION_SCHEMA
            self.table = LedgerTable(destination, "entry_decisions", schema)
        self.candidates = self.selected = self.attempted = self.filled = 0
        self.skips = Counter()

    def begin(self, candidates, plan, closed, opened, snapshot):
        self.candidates += len(candidates)
        self.selected += len(plan.ordered)
        self._candidates, self._plan, self._rank = candidates, plan, 0
        if self.table is not None:
            self._common = dict(decision_timestamp=closed, timestamp=opened, max_fills=plan.max_fills)
            if self.full:
                self._common.update(cash_before=snapshot["cash"], equity_before=snapshot["equity"],
                                    available_slots=snapshot.get("available_holdings"))

    def _row(self, item, rank, status, reason, record_id=None):
        symbol, _, direction = item
        plan = self._plan
        row = dict(self._common, symbol=symbol, direction=direction, rank=rank,
                   score=plan.scores.get(symbol), policy_reason=plan.reasons.get(symbol),
                   status=status, reason=reason, record_id=record_id)
        if self.full:
            row["alpha_values"] = json.dumps(plan.alpha_values[symbol], sort_keys=True,
                                             allow_nan=False, separators=(",", ":"))
        self.table.append(row)

    def attempt(self, fill, record_id):
        self._rank += 1
        self.attempted += 1
        if fill.quantity:
            self.filled += 1
        if self.table is not None:
            self._row(self._plan.ordered[self._rank - 1], self._rank, fill.status, fill.reason, record_id)

    def end(self, stop_reason):
        candidates, plan = self._candidates, self._plan
        remaining = len(plan.ordered) - self._rank
        omitted = len(candidates) - len(plan.ordered)
        if remaining:
            if not stop_reason:
                raise ArithmeticError("Entry policy choices missing an execution outcome.")
            self.skips[stop_reason] += remaining
        if plan.missing:
            self.skips["missing_alpha"] += len(plan.missing)
        if omitted > len(plan.missing):
            self.skips["policy_excluded"] += omitted - len(plan.missing)
        if self.table is not None:
            for i in range(self._rank, len(plan.ordered)):
                self._row(plan.ordered[i], i + 1, "skipped", stop_reason)
            if omitted:
                # The signal clock supplies candidates in ticker order.
                selected = {item[0] for item in plan.ordered}
                for item in candidates:
                    if item[0] not in selected:
                        reason = "missing_alpha" if item[0] in plan.missing else "policy_excluded"
                        self._row(item, None, "skipped", reason)
        self._candidates = self._plan = None

    def summary(self):
        return dict(candidates=self.candidates, selected=self.selected, attempted=self.attempted,
                    filled=self.filled, rejected=self.attempted - self.filled, skipped=self.skips.total(),
                    skip_reasons=dict(sorted(self.skips.items())))

    def finish(self):
        return self.table.finish() if self.table is not None else pl.DataFrame()
