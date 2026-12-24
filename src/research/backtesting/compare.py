"""Compare separate strategy simulations, including shared portfolios."""

from collections import Counter
from decimal import Decimal, InvalidOperation, localcontext
import json
import math

import polars as pl

from .models import BacktestResult


def strategy_name(spec: dict) -> str:
    """Distinguish strategies from the same Python library in run summaries."""
    if spec["name"] == "file_strategy":
        return spec["config"]["strategy_id"]
    return spec["name"]


def strategy_labels(specs: list[dict]) -> list[str]:
    """Keep distinct IDs short. Qualify collisions by file, then by variant."""
    labels = [strategy_name(spec) for spec in specs]
    for key in ("strategy_file", "alpha_file"):
        counts = Counter(labels)
        for i, spec in enumerate(specs):
            if counts[labels[i]] > 1 and spec["name"] == "file_strategy" and key in spec["config"]:
                labels[i] += f" · {spec['config'][key]}"
    counts = Counter(labels)
    seen = Counter()
    for i, label in enumerate(labels):
        if counts[label] > 1:
            while True:
                seen[label] += 1
                labels[i] = f"{label} · {seen[label]}"
                if labels[i] not in counts:
                    break
    return labels


def total_pnl(result: BacktestResult) -> Decimal:
    """Use the full account value, including open positions and execution costs."""
    metrics = result.metrics
    with localcontext() as context:
        context.prec = 800  # Same precision as the cash ledgers.
        for suffix in ("_exact", ""):
            key = "equity" + suffix
            final = metrics.get("final_" + key)
            if final is None:
                # Legacy and custom accounts may omit final equity. Maintain
                # the original exact-value precedence, reading only the tail.
                equity = result.scan_table("equity")
                if key in equity.collect_schema():
                    last = equity.select(key).tail(1).collect()
                    if last.height:
                        final = last[key][-1]
            metric = metrics.get("total_pnl" + suffix)
            if final is None and metric is None:
                continue
            try:
                value = (Decimal(str(final)) - result.settings.initial_cash if final is not None
                         else Decimal(str(metric)))
            except InvalidOperation:
                break
            if value.is_finite() and math.isfinite(float(value)):
                return value
            break
    raise ValueError(f"{strategy_name(result.strategy_spec)} needs finite final equity or total P&L for ranking.")


def compare_results(results: list[BacktestResult]) -> pl.DataFrame:
    """Rank independent strategy accounts without reordering the saved ledgers."""
    rows = [
        {"symbol": result.symbol, "strategy": strategy_name(result.strategy_spec),
         "version": result.strategy_spec["version"], "config": json.dumps(result.strategy_spec["config"], sort_keys=True),
         **dict(sorted(result.metrics.items()))}
        for result in results
    ]
    # Older runs may have one result per ticker. Those are not strategy variants.
    if len(results) > 1 and all(r.symbol == "PORTFOLIO" for r in results):
        pnl = [total_pnl(r) for r in results]
        labels = strategy_labels([r.strategy_spec for r in results])
        order = sorted(range(len(results)), key=pnl.__getitem__, reverse=True)
        ranked = []
        for position, i in enumerate(order):
            if not position or pnl[i] != pnl[order[position - 1]]:
                rank = position + 1
            ranked.append({**rows[i], "rank": rank, "result_index": i,
                           "strategy": results[i].metadata.get("strategy_label", labels[i]),
                           "total_pnl": float(pnl[i]), "total_pnl_exact": str(pnl[i])})
        return pl.DataFrame(ranked, infer_schema_length=None).select(
            "rank", "strategy", "total_pnl", pl.exclude("rank", "strategy", "total_pnl"))
    return pl.DataFrame(rows, infer_schema_length=None)
