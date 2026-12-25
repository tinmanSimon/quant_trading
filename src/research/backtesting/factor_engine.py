"""Causal factor decisions and a chronological, shared-cash portfolio ledger."""

import json
from datetime import datetime
from decimal import Decimal, localcontext

import polars as pl

from research.factors import FactorBacktestSpec, score_factor_panel
from research.progress import report_progress
from research.strategies.base import strategy_spec
from research.portfolio import PortfolioRegistry, build_targets, should_rebalance, validate_schedule

from .engine import TIMESTAMP, _bound, _display_number, _execution_frame
from .factor_execution import execute_targets
from .metrics import OrderTotals, TradeTotals, calculate_metrics
from .models import BacktestResult, ExecutionSettings
from .reporting import validate_report_mode
from .streaming import LedgerTable, claim_tables

ZERO = Decimal(0)
EQUITY_SCHEMA = {"timestamp": TIMESTAMP, "valuation_time": TIMESTAMP, "phase": pl.String,
                 "cash": pl.Float64, "cash_exact": pl.String, "holdings": pl.Float64,
                 "holdings_exact": pl.String, "equity": pl.Float64, "equity_exact": pl.String}
ORDER_SCHEMA = {"rebalance_id": pl.String, "timestamp": TIMESTAMP, "decision_timestamp": TIMESTAMP,
                "bar_timestamp": TIMESTAMP, "decision_bar_timestamp": TIMESTAMP,
                "symbol": pl.String, "side": pl.String,
                **{key: dtype for name in ("requested_quantity", "quantity", "price", "fees", "cash", "holdings")
                   for key, dtype in ((name, pl.Float64), (name + "_exact", pl.String))},
                "target_weight": pl.Float64, "status": pl.String, "reason": pl.String}
REBALANCE_SCHEMA = {"rebalance_id": pl.String, "decision_timestamp": TIMESTAMP,
                    "decision_bar_timestamp": TIMESTAMP, "execution_timestamp": TIMESTAMP,
                    "status": pl.String, "reason": pl.String, "cash_before": pl.Float64,
                    "cash_after": pl.Float64, "equity_before": pl.Float64, "turnover": pl.Float64,
                    "fees": pl.Float64, "selected_count": pl.Int64}
TARGET_SCHEMA = {"rebalance_id": pl.String, "symbol": pl.String, "score": pl.Float64,
                 "decision_weight": pl.Float64, "proposed_weight": pl.Float64,
                 "target_weight": pl.Float64, "execution_target_weight": pl.Float64,
                 "achieved_weight": pl.Float64, "frozen": pl.Boolean, "reason": pl.String}
POSITION_SCHEMA = {"rebalance_id": pl.String, "timestamp": TIMESTAMP, "valuation_time": TIMESTAMP,
                   "phase": pl.String, "symbol": pl.String, "quantity": pl.Float64,
                   "quantity_exact": pl.String, "price": pl.Float64, "value": pl.Float64,
                   "value_exact": pl.String, "weight": pl.Float64}


class _FixedTarget:
    """Recheck constraints at the fill open without rerunning stock selection."""
    def __init__(self, target):
        self.target = target

    def propose(self, scores, snapshot):
        return self.target


def portfolio_configuration(strategy, portfolio_registry=None):
    """Policies consume named factor columns, including unscored sizing inputs."""
    settings = FactorBacktestSpec.from_dict({
        **strategy.portfolio,
        "factors": [dict(name=w["factor"], lookback=strategy.factor_specs[w["factor"]].lookback,
                         weight=w["weight"], direction=w["direction"]) for w in strategy.weights],
    })
    validate_schedule(settings.schedule)
    registry = PortfolioRegistry() if portfolio_registry is None else portfolio_registry
    registry.load(settings.portfolio)
    return settings


class _Timeline:
    """One common grid with suffix offsets instead of one Python dict per bar."""

    def __init__(self, frames, calendars):
        if not frames or not calendars:
            raise ValueError("Target portfolios require frames and calendar intervals.")
        self.times, self.columns, self.offsets = {}, {}, {}
        calendar_cache = {}
        for symbol in sorted(frames):
            frame = _execution_frame(frames, symbol)
            if set(frame["symbol"]) != {symbol}:
                raise ValueError(f"Factor frame must contain exactly its declared symbol: {symbol}.")
            calendar = calendars[symbol]
            if id(calendar) not in calendar_cache:
                labels = []
                for bar in calendar:
                    label, opened, closed = bar.timestamp, bar.open, bar.close
                    if opened >= closed:
                        raise ValueError("Calendar bars must have positive duration and must not overlap.")
                    if self.times.setdefault(label, (opened, closed)) != (opened, closed):
                        raise ValueError("Factor portfolios require a common session calendar and bar grid.")
                    labels.append(label)
                calendar_cache[id(calendar)] = pl.Series(labels, dtype=TIMESTAMP)
            if not frame["timestamp"].cast(TIMESTAMP).equals(calendar_cache[id(calendar)]):
                raise ValueError(f"Missing calendar times for {symbol}.")
            self.columns[symbol] = tuple(frame[k].to_numpy() for k in ("open", "close", "volume"))
        self.labels = sorted(self.times)
        if any(self.times[a][1] > self.times[b][0] for a, b in zip(self.labels, self.labels[1:])):
            raise ValueError("Factor portfolios require one non-overlapping session grid.")
        self.indices = {label: i for i, label in enumerate(self.labels)}
        full = pl.Series(self.labels, dtype=TIMESTAMP)
        for symbol in self.columns:
            labels = calendar_cache[id(calendars[symbol])]
            offset = len(full) - len(labels)
            self.offsets[symbol] = offset if labels.equals(full.slice(offset)) else {
                self.indices[t]: i for i, t in enumerate(labels)
            }

    def rows(self, label, symbols=None):
        # Between rebalances only held tickers need a mark. A full-universe
        # scan on every intraday close is costly even for a small portfolio.
        index = self.indices[label]
        for symbol in self.offsets if symbols is None else symbols:
            offset = self.offsets[symbol]
            i = index - offset if isinstance(offset, int) else offset.get(index, -1)
            if i >= 0:
                yield symbol, i

    def prices(self, label, column, symbols=None):
        return {s: float(self.columns[s][column][i]) for s, i in self.rows(label, symbols)}


def run_target_portfolio(frames, spec, *, strategy, features, start: datetime, end: datetime,
                         settings=None, bar_times=None, effective_starts=None, portfolio_registry=None,
                         session_timezone="America/New_York", progress=None, observed=None, report_mode="full"):
    """Rank eligible graph outputs at decision time and fill at the following open."""
    validate_report_mode(report_mode)
    destination = claim_tables()
    start, end = _bound(start, "start"), _bound(end, "end")
    if start >= end:
        raise ValueError("start must precede end.")
    settings = ExecutionSettings(fractional_shares=True) if settings is None else settings
    if not isinstance(settings, ExecutionSettings):
        raise TypeError("settings must be ExecutionSettings.")
    validate_schedule(spec.schedule)
    registry = PortfolioRegistry() if portfolio_registry is None else portfolio_registry
    policy = registry.load(spec.portfolio)
    clock = _Timeline(frames, bar_times)
    labels, times = clock.labels, clock.times
    effective = {s: _bound(t, "effective start") for s, t in (effective_starts or {}).items()}
    first_execution = min(max(start, effective.get(s, start)) for s in frames)
    selected = [index for index, label in enumerate(labels) if first_execution <= times[label][0] < end]
    if not selected:
        raise ValueError("No bars in the requested factor backtest interval.")
    if selected[0] == 0:
        raise ValueError("Factor backtesting requires completed warm-up bars before execution.")
    if any(times[labels[i]][1] > end for i in selected):
        raise ValueError("Factor interval includes an incomplete or out-of-range execution bar.")
    feature_schema = {"timestamp": TIMESTAMP, "symbol": pl.String, **{alias: pl.Float64 for alias in strategy.factor_specs},
                      "__selected": pl.Boolean, "__closed_at": pl.String}
    factor_schema = {**feature_schema, "score": pl.Float64, "rebalance_id": pl.String, "decision_timestamp": TIMESTAMP}

    def factor_rows(label, execution_label):
        cutoff = times[execution_label][0] if execution_label is not None else times[label][1]
        for symbol, index in clock.rows(label):
            if index + 1 < strategy.lookback or effective.get(symbol, start) > cutoff:
                continue
            row = features(symbol, index)
            yield {**row, "timestamp": label, "symbol": symbol,
                   "__closed_at": json.dumps(row.get("__closed_at", {}), separators=(",", ":"), sort_keys=True)}

    def scored(label, execution_label):
        rows = pl.DataFrame(list(factor_rows(label, execution_label)), schema=feature_schema)
        passed = rows.filter(pl.col("__selected"))
        scores = score_factor_panel(passed, spec)
        # Explicit exclusions target zero weight. Unavailable inputs freeze
        # holdings. Neither participates in the cross-sectional denominator.
        excluded = rows.filter(~pl.col("__selected").fill_null(False)).with_columns(
            pl.lit(None, dtype=pl.Float64).alias("score"))
        return pl.concat([scores, excluded]).sort("symbol")

    equity_rows, final_positions = [], []
    orders = LedgerTable(destination, "orders", ORDER_SCHEMA)
    trades = LedgerTable(destination, "trades", ORDER_SCHEMA)
    target_rows = LedgerTable(destination, "targets", TARGET_SCHEMA)
    position_rows = LedgerTable(destination, "positions", POSITION_SCHEMA)
    factor_parts = LedgerTable(destination, "factor_values", factor_schema)
    rebalance_rows = LedgerTable(destination, "rebalances", REBALANCE_SCHEMA)
    fills = TradeTotals()
    order_totals = OrderTotals(by_action=False)
    turnovers, executed = [], 0
    cash, holdings, last_rebalance = settings.initial_cash, {}, None

    def mark(prices):
        if set(holdings) - set(prices):
            raise ValueError("A held ticker is missing its current valuation bar.")
        return cash + sum((quantity * Decimal(str(prices[symbol])) for symbol, quantity in holdings.items()), ZERO)

    def snapshot(prices):
        equity = mark(prices)
        return {symbol: float(quantity * Decimal(str(prices[symbol])) / equity) if equity else 0.0
                for symbol, quantity in holdings.items()}

    def record_positions(label, at, phase, prices, rebalance_id):
        equity = mark(prices)
        for symbol, quantity in sorted(holdings.items()):
            price = Decimal(str(prices[symbol]))
            value = quantity * price
            row = {"rebalance_id": rebalance_id, "timestamp": label, "valuation_time": at,
                   "phase": phase, "symbol": symbol, "quantity": _display_number(quantity),
                   "quantity_exact": str(quantity), "price": _display_number(price),
                   "value": _display_number(value), "value_exact": str(value),
                   "weight": float(value / equity) if equity else 0.0}
            position_rows.append(row)
            if label == labels[selected[-1]] and phase == "close":
                final_positions.append(row)

    def decision(label, execution_label, event_index):
        closed_at = times[label][1]
        following_close = times[execution_label][1] if execution_label is not None else None
        # A truncated series does not prove a day/week/month has ended.
        if following_close is None and spec.schedule.name != "every_n_bars":
            return None
        if not should_rebalance(spec.schedule, index=event_index, closed_at=closed_at,
                                next_closed_at=following_close, session_timezone=session_timezone):
            return None
        scores = scored(label, execution_label)
        weights = snapshot(clock.prices(label, 1, holdings))
        target = build_targets(scores, weights, spec, registry, policy=policy)
        rebalance_id = f"rebalance-{len(turnovers) + 1:06d}"
        factor_parts.append(scores.with_columns(pl.lit(rebalance_id).alias("rebalance_id"),
                                               pl.lit(closed_at, dtype=TIMESTAMP).alias("decision_timestamp")))
        score_map = {row["symbol"]: row["score"] for row in scores.iter_rows(named=True) if row["score"] is not None}
        audit = {"rebalance_id": rebalance_id, "decision_timestamp": closed_at,
                 "decision_bar_timestamp": label, "execution_timestamp": None,
                 "status": "no_change" if target.no_change else "expired",
                 "reason": "policy requested no change" if target.no_change else "no next execution bar in interval",
                 "cash_before": float(cash), "cash_after": float(cash), "equity_before": None,
                 "turnover": 0.0, "fees": 0.0,
                 "selected_count": sum(weight > 0 for weight in target.weights.values())}
        audits = []
        for symbol in sorted(set(target.weights) | set(weights)):
            item = {"rebalance_id": rebalance_id, "symbol": symbol, "score": score_map.get(symbol),
                    "decision_weight": weights.get(symbol, 0.0),
                    "proposed_weight": target.proposed_weights.get(symbol, 0.0),
                    "target_weight": target.weights.get(symbol, 0.0), "execution_target_weight": None,
                    "achieved_weight": weights.get(symbol, 0.0) if target.no_change else None,
                    "frozen": symbol in target.frozen_symbols, "reason": target.reasons.get(symbol, "")}
            audits.append(item)
        return target, scores, score_map, audit, audits

    def save_decision(audit, audits):
        nonlocal executed
        # These rows can only be written once the opening risk check and fills
        # have updated the proposed targets. Preserve Python's float sum order.
        executed += audit["status"] == "executed"
        turnovers.append(audit["turnover"])
        rebalance_rows.append(audit)
        for item in audits:
            target_rows.append(item)

    with localcontext() as context:
        context.prec = 800
        equity_rows.append({"timestamp": start, "valuation_time": start, "phase": "initial",
                            "cash": float(cash), "cash_exact": str(cash), "holdings": 0.0,
                            "holdings_exact": "0", "equity": float(cash), "equity_exact": str(cash)})
        if observed is not None:
            equity_rows[0]["stale_position_count"] = 0
        for event_index, index in enumerate(selected):
            label, previous = labels[index], labels[index - 1]
            opened, closed = times[label]
            report_progress(progress, "simulation", completed=event_index, total=len(selected),
                            current_date=opened.date(), strategy=strategy.name, unit="bars")
            pending = decision(previous, label, event_index)
            if pending is not None:
                target, scores, score_map, audit, audits = pending
                last_rebalance = audit["rebalance_id"]
                if not target.no_change:
                    opening_prices = clock.prices(label, 0)
                    # Keep selection fixed, but enforce risk limits against the
                    # common opening snapshot after overnight price gaps.
                    execution_target = build_targets(scores, snapshot(opening_prices), spec, registry,
                                                     policy=_FixedTarget(target))
                    result = execute_targets(cash, holdings, opening_prices, execution_target,
                                             settings=settings, spec=spec, scores=score_map,
                                             unavailable=[s for s, i in clock.rows(label) if clock.columns[s][2][i] == 0])
                    cash, holdings = result.cash, result.holdings
                    for order in result.orders:
                        row = {**order, "rebalance_id": last_rebalance, "timestamp": opened,
                               "decision_timestamp": times[previous][1], "bar_timestamp": label,
                               "decision_bar_timestamp": previous}
                        order_totals.add(row["status"], row["reason"])
                        if report_mode != "research" or row["status"] != "rejected":
                            orders.append(row)
                        if row["quantity"] > 0:
                            fills.add(row)
                            trades.append(row)
                    audit.update(execution_timestamp=opened, status="executed", reason="",
                                 cash_after=float(cash), equity_before=float(result.equity_before),
                                 turnover=float(result.turnover), fees=sum(order["fees"] for order in result.orders))
                    for item in audits:
                        symbol = item["symbol"]
                        item["execution_target_weight"] = execution_target.weights.get(symbol, 0.0)
                        item["achieved_weight"] = result.achieved_weights.get(symbol, 0.0)
                        if abs(item["execution_target_weight"] - item["target_weight"]) > 1e-12:
                            item["reason"] += "; opening risk check: " + execution_target.reasons.get(symbol, "")
                    record_positions(label, opened, "rebalance", opening_prices, last_rebalance)
                save_decision(audit, audits)
            closing_prices = clock.prices(label, 1, holdings)
            equity = mark(closing_prices)
            quantity = sum(holdings.values(), ZERO)
            equity_rows.append({"timestamp": label, "valuation_time": closed, "phase": "close",
                                "cash": _display_number(cash), "cash_exact": str(cash),
                                "holdings": _display_number(quantity), "holdings_exact": str(quantity),
                                "equity": _display_number(equity), "equity_exact": str(equity)})
            if observed is not None:
                # Count held tickers at their own row offsets, even while the
                # allocation remains frozen waiting for fresh factor history.
                equity_rows[-1]["stale_position_count"] = sum(
                    not observed[s][i] for s, i in clock.rows(label, holdings)
                )
            record_positions(label, closed, "close", closing_prices, last_rebalance)
        # Record a scheduled final decision without inventing a future fill.
        pending = decision(labels[selected[-1]], None, len(selected))
        if pending is not None:
            save_decision(*pending[-2:])
    report_progress(progress, "simulation", completed=len(selected), total=len(selected), unit="bars")
    equity_schema = EQUITY_SCHEMA if observed is None else {**EQUITY_SCHEMA, "stale_position_count": pl.Int64}
    equity_frame = pl.DataFrame(equity_rows, schema=equity_schema)
    metrics = calculate_metrics(equity_frame, fills)
    order_metrics, rejections = order_totals.summary()
    metrics.update(order_metrics)
    metrics.update(rebalance_count=executed, gross_turnover=sum(turnovers),
                   final_cash=float(cash), open_position_count=len(holdings))
    return BacktestResult(
        symbol="PORTFOLIO", strategy_spec=strategy_spec(strategy),
        settings=settings, equity=equity_frame, trades=trades.finish(), orders=orders.finish(), metrics=metrics,
        metadata={"flow": "unified", "mode": "portfolio", "account_model": "shared_cash_long_only_factor",
                  "order_rejections": rejections, "report_mode": report_mode,
                  "start": start.isoformat(), "end": end.isoformat(), "settings": settings.to_dict(),
                  "execution": "next_bar_open", "decision_timestamp_semantics": "actual_calendar_bar_close",
                  "cash_arithmetic": "Decimal_800_significant_digits", "sale_proceeds": spec.sale_proceeds,
                  "funding": spec.funding, "unfilled_orders": "expire_at_intended_open",
                  "end_position_policy": "mark_to_market_at_last_close", "dividends": "excluded",
                  "liquidity_model": "unlimited_at_slipped_open_on_positive_volume_bars"},
        open_positions=pl.DataFrame(final_positions, schema=POSITION_SCHEMA), factor_values=factor_parts.finish(),
        rebalances=rebalance_rows.finish(), targets=target_rows.finish(), positions=position_rows.finish(),
    )
