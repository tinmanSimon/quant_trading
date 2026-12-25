"""Percentage presentation for existing and newly saved backtest results."""

import polars as pl


def completed_trade_returns(frame: pl.DataFrame) -> pl.DataFrame:
    required = {"quantity", "entry_price", "entry_fees", "net_pnl"}
    if required.issubset(frame.columns):
        invested = pl.col("quantity").abs() * pl.col("entry_price") + pl.col("entry_fees")
        frame = frame.with_columns(
            pl.when(invested > 0).then(100 * pl.col("net_pnl") / invested)
            .otherwise(None).alias("net_return_pct")
        )
    if "outcome" in frame.columns:
        if "net_pnl" in frame.columns:
            # Present historical exit-reason labels without rewriting saved runs.
            profitable = pl.col("net_pnl") >= 0
            frame = frame.with_columns(
                pl.when(pl.col("outcome") == "close")
                .then(pl.when(profitable).then(pl.lit("close_win")).otherwise(pl.lit("close_lose")))
                .when(pl.col("outcome").is_in(["target", "stop", "win", "lose", "loss"]))
                .then(pl.when(profitable).then(pl.lit("win")).otherwise(pl.lit("lose")))
                .otherwise(pl.col("outcome")).alias("outcome")
            )
        frame = frame.select(pl.exclude("outcome"), "outcome")
    return frame


def account_returns(frame: pl.DataFrame, initial_cash: float) -> pl.DataFrame:
    if "equity" not in frame.columns:
        return frame
    previous = pl.col("equity").shift(1).fill_null(initial_cash)
    return frame.with_columns(
        pl.when(previous > 0).then(100 * (pl.col("equity") / previous - 1))
        .otherwise(None).alias("period_change_pct"),
        (100 * (pl.col("equity") / initial_cash - 1)).alias("total_change_pct"),
    )


def summary_returns(frame: pl.DataFrame) -> pl.DataFrame:
    rates = [key for key in ("order_rejection_rate", "entry_rejection_rate", "exit_rejection_rate")
             if key in frame.columns]
    shown = [*rates, "total_return"] if "total_return" in frame.columns else rates
    return frame.with_columns((100 * pl.col(key)).alias(key + "_pct") for key in shown).drop(rates)
