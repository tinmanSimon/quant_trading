"""Causal per-symbol factors and cross-sectional ranks at each timestamp."""

import polars as pl

from .models import FactorBacktestSpec


def weighted_score_expr(inputs, *, group="timestamp"):
    """Weighted mean of within-group percentile ranks on complete eligible rows."""
    inputs = tuple(inputs)
    total = sum(weight for _, weight, _ in inputs)
    return sum(
        (pl.col(column) * direction).rank(method="average").over(group)
        / pl.len().over(group) * (weight / total)
        for column, weight, direction in inputs
    )


def score_factor_panel(panel: pl.DataFrame, spec: FactorBacktestSpec) -> pl.DataFrame:
    """Rank already calculated factors within the supplied eligible universe.

    The caller filters history/warm-up eligibility before calling this helper.
    Existing scores are replaced; factor values and sizing-only features remain
    unchanged. Rows with incomplete/nonfinite factors retain a null score.
    """
    if not isinstance(spec, FactorBacktestSpec):
        raise ValueError("spec must be a FactorBacktestSpec.")
    required = {"timestamp", "symbol", *(factor.name for factor in spec.factors)}
    if not isinstance(panel, pl.DataFrame) or not required.issubset(panel.columns):
        raise ValueError("Factor panel requires timestamp, symbol, and every configured factor column.")
    if panel["timestamp"].null_count() or panel["symbol"].null_count() or panel.select(
        pl.struct("timestamp", "symbol").is_duplicated().any()
    ).item():
        raise ValueError("Factor panel requires unique, nonnull timestamp/symbol pairs.")
    if "score" in panel.columns:
        panel = panel.drop("score")
    complete = panel.filter(pl.all_horizontal(
        pl.col(factor.name).is_not_null() & pl.col(factor.name).is_finite() for factor in spec.factors))
    score = weighted_score_expr((f.name, f.weight, f.direction) for f in spec.factors)
    scored = complete.select("timestamp", "symbol", score.alias("score"))
    return panel.join(scored, on=["timestamp", "symbol"], how="left").sort(["timestamp", "symbol"])
