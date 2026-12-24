"""Per-ticker summaries of completed trades, keeping strategy variants separate."""

import json

import polars as pl


def most_traded_tickers(results) -> pl.DataFrame:
    groups = {}
    chunks = []
    for result in results:
        frame = (result.scan_table("completed_trades") if hasattr(result, "scan_table")
                 else result.completed_trades.lazy())
        if not {"symbol", "net_pnl"}.issubset(frame.collect_schema()):
            continue
        # Only the two summary columns are required, even for long histories.
        frame = frame.select("symbol", "net_pnl").collect(engine="streaming")
        if not frame.height:
            continue
        identity = json.dumps(result.strategy_spec, sort_keys=True)
        if identity not in groups:
            spec = result.strategy_spec
            groups[identity] = f"{spec['name']} (v{spec.get('version', '1')}) · {len(groups) + 1}"
        chunks.append(frame.select(
            pl.lit(groups[identity]).alias("strategy"), "symbol",
            pl.col("net_pnl").cast(pl.Float64),
        ))
    if not chunks:
        return pl.DataFrame(schema={"strategy": pl.String, "symbol": pl.String,
                                    "completed_trades": pl.UInt32, "profit": pl.Float64,
                                    "loss": pl.Float64, "net_pnl": pl.Float64})
    return (pl.concat(chunks).group_by("strategy", "symbol").agg(
        pl.len().alias("completed_trades"),
        pl.col("net_pnl").clip(lower_bound=0).sum().alias("profit"),
        pl.col("net_pnl").clip(upper_bound=0).sum().alias("loss"),
        pl.col("net_pnl").sum(),
    ).sort(["completed_trades", "symbol", "strategy"], descending=[True, False, False]))
