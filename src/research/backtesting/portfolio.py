"""Shared cash, next-open entries and protective exits across tickers."""

from bisect import bisect_right
from collections import Counter, defaultdict, deque
from copy import deepcopy
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_FLOOR, localcontext

import numpy as np
import polars as pl

from research.strategies.base import strategy_spec
from research.strategies.bracket import BracketStrategy
from research.profiling import measure, timed

from . import native_backend
from .engine import TIMESTAMP, _bound, _display_number, _execution_frame, quantity_fields, result_schemas
from .entry_audit import EntryAudit
from .execution import MAX_SHARES, SHARE_QUANTUM, ZERO, Fill, affordable_units, fee, rebalance
from .metrics import OrderTotals, TradeTotals, calculate_metrics
from .reporting import validate_report_mode
from .streaming import LedgerTable, OrderLedger, claim_tables
from research.progress import report_progress
from .models import BacktestResult, ExecutionSettings, as_decimal

DEFAULT_HOLDING_SLOTS = 25


def validate_holding_slots(value):
    if type(value) is not int or value < 1:
        raise ValueError("initial_available_holdings must be a positive integer.")
    return value


ENTRY_SCHEMA = {
    "record_id": pl.Int64, "symbol": pl.String, "direction": pl.String,
    "signal_index": pl.Int64, "signal_timestamp": TIMESTAMP,
    "entry_index": pl.Int64, "entry_timestamp": TIMESTAMP,
    "entry_bar_timestamp": TIMESTAMP, "quantity": pl.Int64,
}
ENTRY_MONEY = ("entry_open", "entry_price", "stop_price", "win_price", "entry_budget", "entry_fees",
               "reserved_margin", "short_proceeds")
EXIT_MONEY = ("exit_price", "exit_fees", "fees", "gross_pnl", "net_pnl")
OPEN_MONEY = ("last_price", "market_value", "unrealized_pnl")


def _money_schema(names):
    return {key: dtype for name in names for key, dtype in
            ((name, pl.Float64), (name + "_exact", pl.String))}


COMPLETED_SCHEMA = {
    **ENTRY_SCHEMA, **_money_schema(ENTRY_MONEY), "outcome": pl.String,
    "exit_index": pl.Int64, "exit_timestamp": TIMESTAMP, "exit_bar_timestamp": TIMESTAMP,
    **_money_schema(EXIT_MONEY),
}
OPEN_SCHEMA = {**ENTRY_SCHEMA, **_money_schema(ENTRY_MONEY), **_money_schema(OPEN_MONEY)}
FILL_EXTRA = {"record_id": pl.Int64, "outcome": pl.String, "direction": pl.String,
              "position_action": pl.String, **_money_schema(("entry_budget",))}


def _display_pair(value):
    if value is None:
        return None, None
    # Decimal's float conversion also formats the coefficient. Reuse the
    # ledger text, particularly for repeating budgets with up to 800 digits.
    exact = str(value)
    return _display_number(exact), exact


def _money(values):
    result = {}
    for name, value in values.items():
        result[name], result[name + "_exact"] = _display_pair(value)
    return result


@dataclass(slots=True)
class _Holding:
    """Keep the original numbers private, separate from callback and report fields."""

    quantity: int | Decimal
    price: Decimal
    fees: Decimal
    short: bool
    margin: Decimal
    proceeds: Decimal


def _schedule(frames, strategy, start, end, bar_times, effective_starts):
    """Validate all inputs before execution and group opening/closing events."""
    data, rows, times, events, warmup = {}, {}, {}, defaultdict(list), {}
    if not frames:
        raise ValueError("A shared portfolio requires at least one ticker.")
    for symbol in sorted(frames):
        canonical = _execution_frame(frames, symbol)
        if canonical["symbol"].n_unique() != 1 or canonical["symbol"][0] != symbol:
            raise ValueError("Portfolio frame must contain exactly its keyed ticker.")
        data[symbol] = canonical
        rows[symbol] = list(canonical.iter_rows(named=True))
        times[symbol] = []
        for row in rows[symbol]:
            label = row["timestamp"]
            if bar_times is None:
                opened = closed = label
            else:
                try:
                    opened, closed = bar_times[symbol][label]
                except KeyError:
                    raise ValueError(f"Missing calendar times for {symbol}: {label.isoformat()}.") from None
                opened, closed = _bound(opened, "bar open"), _bound(closed, "bar close")
                if opened >= closed:
                    raise ValueError("Bar open must precede bar close.")
                if times[symbol] and times[symbol][-1][1] > opened:
                    raise ValueError("Calendar bars overlap: preceding bar is incomplete at the next open.")
            times[symbol].append((opened, closed))
        effective_start = _bound(effective_starts.get(symbol, start), "effective start")
        if not start <= effective_start < end:
            raise ValueError("Effective ticker start must lie within the backtest interval.")
        selected = [i for i, row in enumerate(rows[symbol]) if effective_start <= row["timestamp"] < end]
        if not selected:
            raise ValueError(f"No bars in the requested backtest interval for {symbol}.")
        warmup[symbol] = selected[0]
        if selected[0] < strategy.lookback:
            raise ValueError(f"Backtest requires {strategy.lookback} completed warm-up bars for {symbol}.")
        for index in selected:
            opened, closed = times[symbol][index]
            if not start <= opened < end or closed > end:
                raise ValueError("Backtest interval includes an incomplete or out-of-range execution bar.")
            # Real calendars: completed exits precede simultaneous next opens.
            # Without a calendar, each timestamp denotes a discrete whole bar.
            events[(opened, 1 if bar_times is not None else 0, "open")].append((symbol, index))
            events[(closed, 0 if bar_times is not None else 1, "close")].append((symbol, index))
    return data, rows, times, events, warmup


def validate_entry_percentage(value):
    value = as_decimal(value, "entry_percentage")
    if not 0 < value <= 100:
        raise ValueError("entry_percentage must be greater than 0 and at most 100.")
    return value


def _short_entry(budget, opened, settings):
    """Reserve one dollar of collateral per dollar of raw entry notional.

    Sale proceeds remain restricted until cover. Size against collateral plus
    actual rounded entry fees, with the same precision/minimum as long entries.
    """
    unit = SHARE_QUANTUM if settings.fractional_shares else Decimal(1)
    requested = (budget / opened).quantize(unit, rounding=ROUND_FLOOR)
    if requested > MAX_SHARES:
        raise ValueError("Requested share count exceeds supported Int64 range.")
    price = opened * (1 - settings.slippage_bps / 10000)
    reason = "insufficient_cash"
    high = int(requested / unit)
    if settings.fractional_shares and budget < settings.minimum_trade_budget:
        high, reason = 0, "below_minimum_trade_budget"
    units = affordable_units(high, unit, budget, opened, price, settings)
    quantity = units * unit if settings.fractional_shares else units
    requested = requested if settings.fractional_shares else int(requested)
    fees = fee(quantity * price, settings) if quantity else Decimal(0)
    status = "rejected" if not quantity else "filled" if quantity == requested else "reduced"
    return Fill("sell", requested, quantity, price, fees, budget - quantity * opened - fees,
                -quantity, status, reason if not quantity else "affordability_limit" if status == "reduced" else "")


def _prepare_directions(worker, frame, spec):
    both = getattr(worker, "prepare_directional_signals", None)
    if both is not None:
        signals, shorts = both(frame.clone())
    else:
        signals = worker.prepare_entry_signals(frame.clone())
        shorts = worker.prepare_short_entry_signals(frame.clone())
    if shorts is None and type(worker).short_entry_signal is BracketStrategy.short_entry_signal:
        shorts = pl.repeat(False, frame.height, eager=True)
    for series, side in ((signals, ""), (shorts, "short ")):
        if series is not None and (not isinstance(series, pl.Series) or series.dtype != pl.Boolean
                                   or series.null_count() or len(series) != frame.height):
            raise ValueError(f"Prepared {side}entry signals must be one non-null boolean per source bar.")
    if strategy_spec(worker) != spec:
        raise ValueError("Strategy changed its declared configuration during signal preparation.")
    return (signals.to_list() if signals is not None else None, shorts.to_list() if shorts is not None else None)


def _prepare_entries(strategy, data, spec, progress, availability):
    """Give each contiguous stretch its own worker, including for non-vectorized hooks."""
    prepared = {}
    for number, (symbol, frame) in enumerate(data.items()):
        report_progress(progress, "preparation", completed=number, total=len(data),
                        strategy=strategy.name, symbol=symbol, unit="tickers")
        parts = prepared[symbol] = deque()
        ranges = [(0, frame.height)]
        if availability:
            edges = np.flatnonzero(np.diff(availability[symbol], prepend=False, append=False))
            ranges = edges.reshape(-1, 2).tolist()
        for start, end in ranges:
            if end - start >= strategy.lookback:
                worker = deepcopy(strategy)
                segment = frame.slice(start, end - start)
                parts.append((start, worker, *_prepare_directions(worker, segment, spec)))
    return prepared


def _bracket_signals(parts, frame, index, spec):
    # The decision at index - 1 has already passed its native warm-up check.
    while len(parts) > 1 and parts[1][0] < index:
        parts.popleft()
    start, worker, longs, shorts = parts[0]
    offset = index - start - 1
    signal = longs[offset] if longs is not None else worker.entry_signal(frame.slice(start, index - start))
    short_signal = shorts[offset] if shorts is not None else worker.short_entry_signal(frame.slice(start, index - start))
    if type(signal) is not bool or type(short_signal) is not bool:
        raise ValueError("Entry signal must be a boolean.")
    if (longs is None or shorts is None) and strategy_spec(worker) != spec:
        raise ValueError("Strategy changed its declared configuration during simulation.")
    return signal, short_signal


def _ready_counts(readiness, warmup):
    """Count eligible names at each open using only the preceding close.

    The validated execution calendars are suffixes of one common grid.
    Candidate-only events skip most tickers, so count once on that full grid.
    """
    counts = np.zeros(max(map(len, readiness.values())), dtype=np.int64)
    for symbol, ready in readiness.items():
        first = warmup[symbol]
        counts[len(counts) - len(ready) + first:] += ready[first - 1:-1]
    return counts


def _free_names(item, counts, readiness, warmup, positions, closed_now):
    symbol, index = item
    remaining = len(readiness[symbol]) - index
    free = int(counts[-remaining])
    for name in positions.keys() | closed_now:
        ready = readiness[name]
        i = len(ready) - remaining
        if i >= warmup[name] and ready[i - 1]:
            free -= 1
    return free


def _advance_trailing_stop(position, row, fraction, stamp):
    """Tighten only after the completed bar has survived its previous stop."""
    short = position["direction"] == "short"
    extreme = Decimal(str(row["low" if short else "high"]))
    candidate = extreme * (1 + fraction if short else 1 - fraction)
    current = Decimal(position["stop_price_exact"])
    if (short and candidate < current) or (not short and candidate > current):
        position.update(_money({"stop_price": candidate}), stop_type="trailing_stop", stop_updated_at=stamp)


def _exit_trigger(position, row, phase, stamp, index, schedule, decisions, *, observed=True):
    """Existing bracket exits use strict crossings. Signal portfolios also
    check gap prices before deciding whether a position can remain open.
    """
    short = position["direction"] == "short"
    stop, target = (Decimal(position[name]) if position[name] is not None else None
                    for name in ("stop_price_exact", "win_price_exact"))
    opening = phase == "open"
    high = Decimal(str(row["open" if opening else "high"]))
    low = high if opening else Decimal(str(row["low"]))
    hit_stop = stop is not None and (high > stop if short else low < stop)
    hit_target = target is not None and (low < target if short else high > target)
    if observed and (hit_stop or hit_target):
        # A gap through an outstanding threshold fills at the available open.
        price = high if opening else stop if hit_stop else target
        outcome = "inconclusive" if hit_stop and hit_target else "loss" if hit_stop else "win"
        reason = position.get("stop_type", "stop_loss") if hit_stop else "take_profit"
        return price, reason, outcome
    if schedule is not None:
        due = schedule.holding_exit(position, stamp)
        if due:
            return Decimal(str(row[phase])), due, None
        if opening:
            if hasattr(decisions, "exit_reason"):
                return (high, decisions.exit_reason, None) if decisions.exit_reason else None
            if (position["entry_timestamp"].date() != stamp.date()
                    and hasattr(decisions, "screen_exit") and decisions.screen_exit[index]):
                return high, "screen_failure", None
            if (decisions.exit_short if short else decisions.exit_long)[index - 1]:
                return high, "signal", None
    return None


def run_portfolio_backtest(frames, strategy, *, start, end, settings=None, bar_times=None, effective_starts=None,
                           allocation_mode="per_entry", entry_percentage=10,
                           initial_available_holdings=DEFAULT_HOLDING_SLOTS, progress=None, signals=None,
                           entry_readiness=None, availability=None, observed=None, report_mode="full",
                           execution_engine="auto", engine_diagnostics=None):
    """Run one shared account with free-cash, fixed-capital or holding-slot budgets.

    Initial thresholds use the raw entry open. Trailing stops tighten after
    each surviving execution bar. Fills apply configured adverse slippage.
    Intrabar exits are recognized at bar close because OHLC cannot establish
    their exact time. Proceeds cannot finance earlier or same-bar open entries.
    With prepared multi-timeframe signals, next-open exits settle before new
    entries and protective orders remain active across sessions. An optional
    entry policy ranks candidates at the preceding close, before those exits.
    """
    from research.files.library import entry_policy_for

    validate_report_mode(report_mode)
    native_backend.validate_engine(execution_engine)
    destination = claim_tables()
    if allocation_mode not in ("per_entry", "fixed_tenth", "holding_slots"):
        raise ValueError("Shared portfolios support per_entry, fixed_tenth or holding_slots allocation.")
    initial_available_holdings = validate_holding_slots(initial_available_holdings)
    entry_percentage = validate_entry_percentage(entry_percentage)
    start, end = _bound(start, "start"), _bound(end, "end")
    if start >= end:
        raise ValueError("start must precede end.")
    if not isinstance(strategy, BracketStrategy):
        raise TypeError("Shared portfolio execution requires a BracketStrategy.")
    settings = settings if settings is not None else ExecutionSettings()
    if not isinstance(settings, ExecutionSettings):
        raise TypeError("settings must be ExecutionSettings.")
    equity_schema, trade_schema, order_schema = result_schemas(settings)
    position_fields = ({"quantity": pl.Float64, "quantity_exact": pl.String}
                       if settings.fractional_shares else {})
    spec = strategy_spec(strategy)
    entry_manager = None
    if entry_policy_for(strategy) is not None:
        from research.portfolio.entries import ManagedSignals

        if not isinstance(signals, ManagedSignals) or signals.entry_manager.factors.strategy is not strategy:
            raise ValueError("An entry policy requires managed signals prepared for this strategy.")
        entry_manager, signals = signals.entry_manager, signals.signals
    schedule = None
    trail = None
    initial_stop_type = "stop_loss"
    fill_extra, completed_schema = FILL_EXTRA, COMPLETED_SCHEMA
    if signals is None:
        stop = as_decimal(strategy.stop_percentage, "stop_percentage")
        win = as_decimal(strategy.win_percentage, "win_percentage")
        if not 0 < stop < 1 < win:
            raise ValueError("Require 0 < stop_percentage < 1 < win_percentage.")
        data, rows, times, events, warmup = _schedule(frames, strategy, start, end, bar_times, effective_starts or {})
        prepared = _prepare_entries(strategy, data, spec, progress, availability)
    else:
        from .signal_schedule import SignalSchedule

        with measure("schedule"):
            schedule = SignalSchedule(frames, strategy, signals, start, end, bar_times, effective_starts or {})
        data, rows, times, events, warmup = frames, schedule.rows, schedule.times, schedule, schedule.warmup
        fill_extra = {**FILL_EXTRA, "signal_evidence": pl.String, "exit_reason": pl.String}
        completed_schema = {**COMPLETED_SCHEMA, "exit_reason": pl.String}
        stop = None if strategy.stop_loss is None else as_decimal(strategy.stop_loss, "stop_loss")
        win = None if strategy.take_profit is None else as_decimal(strategy.take_profit, "take_profit")
        if strategy.trailing_stop is not None:
            trail = as_decimal(strategy.trailing_stop, "trailing_stop")
            if stop is None or trail < stop:
                stop = trail
                initial_stop_type = "trailing_stop"
            fill_extra = {**fill_extra, **_money_schema(("stop_price",)), "stop_updated_at": TIMESTAMP}
            position_fields.update(_money_schema(("initial_stop_price",)), stop_type=pl.String,
                                   stop_updated_at=TIMESTAMP)
    # Decide the entire account before opening any writers. Unsupported native
    # inputs can safely use the reference path without replaying partial output.
    with localcontext() as context:
        context.prec = 800
        if entry_manager is not None and entry_manager.ranking is None:
            native = native_backend.python_only(execution_engine, engine_diagnostics,
                                                "Custom entry policies require Python execution.")
        else:
            ranking = (dict(ranking=entry_manager.ranking, scores=entry_manager.native_scores)
                       if entry_manager is not None else {})
            native = native_backend.prepare(
                execution_engine, engine_diagnostics, schedule, signals, settings, allocation_mode,
                initial_available_holdings, stop, win, trail, initial_stop_type == "trailing_stop",
                entry_readiness, observed, **ranking)
    eligible_from = {symbol: times[symbol][warmup[symbol]][0] for symbol in data}
    eligibility = sorted(eligible_from.values())
    counts = _ready_counts(entry_readiness, warmup) if entry_readiness and allocation_mode == "per_entry" else None
    stale = set()
    cash, positions, prices = settings.initial_cash, {}, {}
    records = []
    trades = LedgerTable(destination, "trades", {**trade_schema, **fill_extra})
    orders = OrderLedger(destination, {**order_schema, **fill_extra})
    completed = LedgerTable(destination, "completed_trades", {**completed_schema, **position_fields})
    entry_audit = EntryAudit(destination, report_mode) if entry_manager is not None else None
    fills, outcomes, directions = TradeTotals(), Counter(), Counter()
    order_totals = OrderTotals(by_action=True)
    realized = Decimal(0)
    next_id = 1
    has_shorts = bool(getattr(strategy, "enable_shorts", False))

    holdings_by_symbol = {}

    # A full account can reject thousands of entries without a cash change.
    # Decimal equality would conflate different scales in the exact ledger.
    last_cash = last_cash_fields = None

    def cash_fields(value):
        nonlocal last_cash, last_cash_fields
        if value is not last_cash:
            last_cash = value
            display, exact = _display_pair(value)
            last_cash_fields = {"cash": display, "cash_exact": exact}
        return last_cash_fields

    def record_equity(stamp, phase):
        margin = proceeds = market_value = ZERO
        gross_holdings = holdings = ZERO if settings.fractional_shares else 0
        for symbol, holding in holdings_by_symbol.items():
            quantity = holding.quantity
            gross_holdings += quantity
            if holding.short:
                margin += holding.margin
                proceeds += holding.proceeds
                holdings -= quantity
                market_value -= quantity * prices[symbol]
            else:
                holdings += quantity
                market_value += quantity * prices[symbol]
        equity = cash + margin + proceeds + market_value
        if not has_shorts and (cash < 0 or equity < 0):
            raise ArithmeticError("Negative cash or equity in shared portfolio.")
        if gross_holdings > MAX_SHARES:
            raise ValueError("Aggregate portfolio share count exceeds supported Int64 range.")
        records.append({"timestamp": stamp, "valuation_time": stamp, "phase": phase,
                        **cash_fields(cash),
                        **_money({"equity": equity, "reserved_margin": margin, "short_proceeds": proceeds}),
                        **quantity_fields(settings, holdings=holdings),
                        "position_count": len(positions), "price": None,
                        **({"stale_position_count": len(stale)} if observed else {}),
                        **({"available_holdings": initial_available_holdings - len(positions)}
                           if allocation_mode == "holding_slots" else {})})

    live = hasattr(signals, "decide")
    decisions, standing, pending_exits = {}, {}, {}

    def on_decision(previous_close, opening):
        nonlocal decisions
        decisions = signals.decide(previous_close, opening, positions, prices, cash,
                                   records[-1]["equity"])
        return decisions.keys()

    def policy_candidates(items):
        # A policy needs the entire eligible set before opening exits settle.
        # Only signal strategies can opt in, so no bracket rules run here.
        for symbol, index in items:
            if symbol in positions or symbol in closed_now:
                continue
            if entry_readiness and not entry_readiness[symbol][index - 1]:
                continue
            if live:
                signal, short_signal = decisions[symbol].buy, decisions[symbol].short
            else:
                source = signals[symbol]
                signal, short_signal = source.long_entry[index - 1], source.short_entry[index - 1]
            if signal and short_signal:
                raise ValueError("Long and short entry signals cannot both be true on one bar.")
            if signal or short_signal:
                yield symbol, index, "short" if short_signal else "long"

    def funded_entries(plan, native_orders=None):
        # Iteration starts after open exits settle. Only fills increase the
        # position count, so a failed attempt leaves room for the next choice.
        starting_count = len(positions)
        for item in plan.ordered:
            if plan.max_fills is not None and len(positions) - starting_count >= plan.max_fills:
                reason = "max_fills"
                break
            if allocation_mode == "holding_slots" and len(positions) >= initial_available_holdings:
                reason = "no_available_holdings"
                break
            if allocation_mode == "fixed_tenth" and cash < budget:
                reason = "insufficient_cash_for_fixed_allocation"
                break
            if cash <= 0:
                reason = "insufficient_cash"
                break
            if native_orders is not None:
                # The native account decides the attempted prefix. Verify its
                # identity and funding against the ledger before publishing.
                order = next(native_orders, None)
                if order is None or order[:3] != (item[0], item[1], item[2] == "short"):
                    raise ArithmeticError("Native entry order differs from the ranked selection.")
                yield order
            else:
                yield item
        else:
            reason = None
        if native_orders is not None and next(native_orders, None) is not None:
            raise ArithmeticError("Native execution exceeded the ranked selection.")
        entry_audit.end(reason)

    def managed_entries(items, opened):
        if native is None:
            candidates = tuple(policy_candidates(items))
        else:
            candidates, plan = entry_manager.replay(native.ranked_candidates(), include_alphas=entry_audit.full)
        if not candidates:
            if native is not None and items:
                raise ArithmeticError("Native entry order without a ranked candidate.")
            return ()
        symbol, index, _ = candidates[0]
        closed = times[symbol][index - 1][1]
        snapshot = records[-1]
        if native is None:
            with localcontext():
                plan = entry_manager.select(candidates, closed=closed, positions=positions, prices=prices,
                                            snapshot=snapshot, include_alphas=entry_audit.full)
        entry_audit.begin(candidates, plan, closed, opened, snapshot)
        return funded_entries(plan, iter(items) if native is not None else None)

    def label(symbol, index):
        # SignalSchedule already verified every label against the calendar.
        # Avoid materializing another OHLCV row per order just for the label.
        if schedule is None:
            return rows[symbol][index]["timestamp"]
        opened = times[symbol][index][0]
        if strategy.execution_timeframe == "1d":
            return opened.replace(hour=0, minute=0, second=0, microsecond=0)
        return opened

    # Capacity rejections have no requested size, budget or execution cost.
    # Build these identical columns once, keeping the decision evidence per order.
    no_slots = {**quantity_fields(settings, quantity=0, holdings=0),
                **_money({"fees": ZERO, "entry_budget": ZERO})}
    no_request = quantity_fields(settings, requested_quantity=0)
    no_margin = _money({"reserved_margin": ZERO, "short_proceeds": ZERO})

    action_evidence = getattr(strategy, "action_evidence", False)
    shared_explanation = getattr(signals, "explain", None)

    def evidence(source, index, direction, exit_reason):
        if live:
            return source.explain()
        if action_evidence:
            # Only the triggering action and its prerequisite chain authorize
            # this order. A standing exit uses the original entry decision.
            role = "exit" if exit_reason == "signal" else "entry"
            if direction == "short":
                role = "short_" + role
            if shared_explanation is not None:
                return shared_explanation(source, index, role)
            return source.explain(index, role=role)
        return source.explain(index)

    evidence = timed("signal_evidence", evidence)

    def record_fill(fill, symbol, index, stamp, decision_index, record_id, budget=None, outcome=None,
                    direction="long", position_action="entry", exit_reason=None, entry_stop=None):
        rejected = fill.status == "rejected"
        order_totals.add(fill.status, fill.reason, position_action)
        if entry_audit is not None and position_action == "entry":
            entry_audit.attempt(fill, record_id)
        # A zero-volume signal exit can still fill later. Keep its original
        # decision in memory for that fill, even with no rejected-order audit.
        retry = (entry_readiness and fill.reason == "no_reported_volume"
                 and exit_reason in ("signal", "screen_failure"))
        if rejected and report_mode == "research" and not retry:
            return None
        explain = report_mode == "full" or (report_mode == "standard" and (not rejected or retry))
        trade = {"timestamp": stamp, "decision_timestamp": times[symbol][decision_index][1],
                 "bar_timestamp": label(symbol, index),
                 "decision_bar_timestamp": label(symbol, decision_index),
                 "symbol": symbol, "side": fill.side, "target_weight": None,
                 "record_id": record_id, "outcome": outcome,
                 "direction": direction, "position_action": position_action,
                 **cash_fields(fill.cash)}
        trade["price"], trade["price_exact"] = _display_pair(fill.price)
        if fill.reason == "no_available_holdings":
            trade.update(no_slots)
        else:
            if settings.fractional_shares:
                trade["quantity"], trade["quantity_exact"] = _display_pair(fill.quantity)
                trade["holdings"], trade["holdings_exact"] = _display_pair(fill.holdings)
            else:
                trade["quantity"], trade["holdings"] = fill.quantity, fill.holdings
            trade["fees"], trade["fees_exact"] = _display_pair(fill.fees)
            if position_action == "exit":
                position = positions[symbol]
                trade["entry_budget"] = position["entry_budget"]
                trade["entry_budget_exact"] = position["entry_budget_exact"]
            else:
                trade["entry_budget"], trade["entry_budget_exact"] = _display_pair(budget)
        if trail is not None:
            if position_action == "exit":
                trade.update({key: positions[symbol][key] for key in ("stop_price", "stop_price_exact", "stop_updated_at")})
            elif fill.quantity:
                trade["stop_price"], trade["stop_price_exact"] = entry_stop
                trade["stop_updated_at"] = stamp
        if symbol in pending_exits and exit_reason in ("signal", "screen_failure"):
            trade.update(pending_exits[symbol])
        elif live:
            trade["exit_reason"] = exit_reason
            if position_action == "entry" or exit_reason in ("signal", "screen_failure"):
                decision = decisions[symbol]
                trade["signal_evidence"] = evidence(decision, decision_index, direction, exit_reason) if explain else None
                if exit_reason == "screen_failure":
                    trade.update(decision_timestamp=decision.screen_close,
                                 decision_bar_timestamp=decision.screen_close.replace(
                                     hour=0, minute=0, second=0, microsecond=0))
                if position_action == "entry" and fill.quantity:
                    standing[symbol] = trade["signal_evidence"]
            else:
                trade["signal_evidence"] = standing[symbol] if explain else None
        elif signals is not None:
            prepared_signal = signals[symbol]
            trade["exit_reason"] = exit_reason
            if exit_reason == "screen_failure":
                # Only the preceding session's daily decision is known at open.
                prior_close = prepared_signal.screen_exit_close(index)
                trade.update(decision_timestamp=prior_close,
                             decision_bar_timestamp=prior_close.replace(hour=0, minute=0, second=0, microsecond=0),
                             signal_evidence=prepared_signal.explain_screen_exit(index) if explain else None)
            else:
                trade["signal_evidence"] = (evidence(prepared_signal, decision_index, direction, exit_reason)
                                            if explain else None)
        if not rejected or report_mode != "research":
            order = {**trade, "status": fill.status, "reason": fill.reason}
            if fill.status == "filled":
                # Both sizes are whole shares or have the same 8-place quantum.
                order["requested_quantity"] = trade["quantity"]
                if settings.fractional_shares:
                    order["requested_quantity_exact"] = trade["quantity_exact"]
            elif fill.reason == "no_available_holdings":
                order.update(no_request)
            else:
                order.update(quantity_fields(settings, requested_quantity=fill.requested_quantity))
            if rejected and report_mode == "standard" and signals is not None:
                order["signal_evidence"] = None
            orders.append(order)
        if fill.quantity:
            fills.add(trade)
            trades.append(trade)
            if position_action == "exit":
                standing.pop(symbol, None)
                pending_exits.pop(symbol, None)
        return trade

    def capacity_fields(symbol, index, stamp):
        # The validated calendar is a suffix of the common clock.
        return {
            "timestamp": stamp, "decision_timestamp": times[symbol][index - 1][1],
            "bar_timestamp": label(symbol, index), "decision_bar_timestamp": label(symbol, index - 1),
            "status": "rejected", "reason": "no_available_holdings", "position_action": "entry",
            **no_request, **no_slots, **cash_fields(cash),
        }

    def record_capacity(common, symbol, index, stamp, direction):
        if common is None:
            common = capacity_fields(symbol, index, stamp)
        opened = rows[symbol].opening_price(index)
        # Retain Decimal's exact spelling even when the float uses an exponent.
        exact = Decimal(str(opened))
        if live:
            prices[symbol] = exact
        orders.append_capacity(common, symbol, direction, opened, str(exact))
        return common

    def python_triggers(items, phase, stamp):
        for symbol, index in items:
            position = positions.get(symbol)
            if position is None:
                continue
            if phase == "open" and schedule is None and symbol not in stale:
                continue
            row = rows[symbol][index]
            real = not observed or observed[symbol][index]
            if phase == "close":
                prices[symbol] = Decimal(str(row["close"]))
                if observed:
                    if real:
                        stale.discard(symbol)
                    else:
                        stale.add(symbol)
            trigger = _exit_trigger(position, row, phase, stamp, index, schedule,
                                    decisions.get(symbol) if live else
                                    signals[symbol] if signals is not None else None, observed=real)
            if (phase == "open" and symbol in pending_exits
                    and (trigger is None or trigger[1] in ("signal", "screen_failure"))):
                if not row["volume"]:
                    continue
                trigger = Decimal(str(row["open"])), pending_exits[symbol]["exit_reason"], None
            if trigger is None:
                # The bar's high and low have no known intrabar order.
                # A tighter stop first becomes executable at the next open.
                if trail is not None and phase == "close" and real and row["volume"] > 0:
                    _advance_trailing_stop(position, row, trail, stamp)
                continue
            threshold, reason, outcome = trigger
            yield symbol, index, position, threshold, reason, outcome, (
                "no_reported_volume" if not row["volume"] else "")

    record_fill = timed("order_records", record_fill)
    record_capacity = timed("order_records", record_capacity)
    compact_capacity = report_mode == "standard" and schedule is not None
    count_capacity = allocation_mode == "holding_slots" and (compact_capacity or report_mode == "research")
    on_decision = timed("callbacks", on_decision)
    managed_entries = timed("callbacks", managed_entries)
    with localcontext() as context:
        context.prec = 800
        allocation_context = context.copy()
        allocation_context.rounding = ROUND_FLOOR
        slippage = settings.slippage_bps / 10000
        buy_factor, sell_factor = 1 + slippage, 1 - slippage
        fixed_fee = fee(ZERO, settings) if not settings.commission_bps else None
        if allocation_mode == "fixed_tenth":
            with localcontext(allocation_context):
                budget = settings.initial_cash * entry_percentage / 100
        record_equity(start, "initial")
        stream = (native.events() if native is not None else
                  schedule.events(positions, on_decision if live else None)
                  if schedule is not None else sorted(events.items()))
        last_stamp, closed_now = None, set()
        for event_index, ((stamp, _, phase), items) in enumerate(stream):
            report_progress(progress, "simulation", completed=event_index, total=len(events),
                            current_date=stamp.date(), strategy=strategy.name, unit="events")
            if stamp != last_stamp:
                last_stamp = stamp
                closed_now.clear()
            if phase == "open":
                # Native replay can have skipped candidates even with no orders.
                entries = items if entry_manager is None else managed_entries(items, stamp)
            if phase == "close" or schedule is not None or stale:
                triggers = (native.triggers(positions, phase) if native is not None
                            else python_triggers(items, phase, stamp))
                exits = []
                for symbol, index, position, threshold, reason, outcome, rejection in triggers:
                    holding = holdings_by_symbol[symbol]
                    price = threshold * (buy_factor if holding.short else sell_factor)
                    notional = holding.quantity * price
                    exit_fee = fixed_fee if fixed_fee is not None else fee(notional, settings)
                    proceeds = holding.margin + holding.proceeds - notional if holding.short else notional
                    exits.append((symbol, index, position, outcome, price, proceeds - exit_fee,
                                  reason, rejection, exit_fee))
                if native is None:
                    # Same-time exits form one funding pool. Short covers are
                    # mandatory even at a deficit. Cash-consuming long sales keep
                    # the existing all-or-none fee policy within the funding pool.
                    executable = [item for item in exits if not item[7]]
                    sale_cash = cash + sum((item[5] for item in executable if item[5] >= 0), Decimal(0))
                    exit_cost = -sum((item[5] for item in executable if item[5] < 0), Decimal(0))
                    cover_exit_costs = sale_cash >= exit_cost
                    exits.sort(key=lambda item: (item[5] < 0, item[0]))
                for symbol, index, position, outcome, price, net_proceeds, reason, rejection, exit_fee in exits:
                    holding = holdings_by_symbol[symbol]
                    short, quantity = holding.short, holding.quantity
                    side = "buy" if short else "sell"
                    if not rejection and native is None and not short and net_proceeds < 0 and not cover_exit_costs:
                        rejection = "sale_proceeds_cannot_cover_fees"
                    if rejection:
                        fill = Fill(side, quantity, 0, price, ZERO, cash, -quantity if short else quantity,
                                    "rejected", rejection)
                        if signals is not None:
                            outcome = None
                    else:
                        cash += net_proceeds
                        fill = Fill(side, quantity, quantity, price, exit_fee, cash, 0, "filled", "")
                        gross = (price - holding.price) * quantity * (-1 if short else 1)
                        fees = exit_fee + holding.fees
                        if signals is not None and outcome != "inconclusive":
                            outcome = "win" if gross > fees else "loss" if gross < fees else "breakeven"
                    # Signal exits have their own decision bar. Standing protective
                    # and close orders were authorized with the entry decision.
                    decision_index = index - 1 if reason == "signal" else position["signal_index"]
                    exit_record = record_fill(fill, symbol, index, stamp, decision_index,
                                              position["record_id"], outcome=outcome,
                                              direction=position["direction"], position_action="exit", exit_reason=reason)
                    if not fill.quantity:
                        if entry_readiness and rejection == "no_reported_volume" and reason in ("signal", "screen_failure"):
                            # Preserve the original causal decision, including file callback evidence.
                            pending_exits[symbol] = {key: exit_record[key] for key in
                                                     ("exit_reason", "decision_timestamp",
                                                      "decision_bar_timestamp", "signal_evidence")}
                        continue
                    stale.discard(symbol)
                    if signals is not None or phase == "open":
                        closed_now.add(symbol)
                    if signals is not None:
                        position["exit_reason"] = reason
                    net = gross - fees
                    realized += net
                    outcomes[outcome] += 1
                    directions[position["direction"]] += 1
                    completed.append({**position, "outcome": outcome, "exit_index": index,
                                      "exit_timestamp": stamp, "exit_bar_timestamp": exit_record["bar_timestamp"],
                                      "exit_price": exit_record["price"], "exit_price_exact": exit_record["price_exact"],
                                      "exit_fees": exit_record["fees"], "exit_fees_exact": exit_record["fees_exact"],
                                      **_money({"fees": fees, "gross_pnl": gross, "net_pnl": net})})
                    del positions[symbol]
                    del holdings_by_symbol[symbol]
                if phase == "close":
                    if native is not None:
                        # Only survivors need a mark. A rejected protective
                        # exit does not tighten the stop on that same close.
                        attempted = {e[0] for e in exits} if trail is not None else None
                        for symbol, position in positions.items():
                            index = native.step + schedule.offsets[symbol]
                            prices[symbol] = Decimal(str(native.grid.closes[symbol].item(index)))
                            real = not observed or observed[symbol][index]
                            if observed:
                                (stale.discard if real else stale.add)(symbol)
                            if trail is not None and real and symbol not in attempted:
                                row = rows[symbol][index]
                                if row["volume"]:
                                    _advance_trailing_stop(position, row, trail, stamp)
                    record_equity(stamp, "close")

            if phase == "open" and entries:
                capacity_row = None
                capacity_count = 0
                # per_entry uses a single pre-entry snapshot. holding_slots
                # instead recomputes its budget at each signal below.
                if allocation_mode == "per_entry":
                    available = (_free_names(items[0], counts, entry_readiness, warmup, positions, closed_now)
                                 if counts is not None else
                                 bisect_right(eligibility, stamp) - len(positions) - len(closed_now))
                    budget = allocation_context.divide(max(cash, ZERO), available) if available else ZERO
                for item in entries:
                    if native is not None:
                        symbol, index, short_signal = item[:3]
                    elif entry_manager is not None:
                        symbol, index, direction = item
                        short_signal = direction == "short"
                    else:
                        # The default path consumes the original schedule in place.
                        # Avoid allocating and yielding a candidate per signal,
                        # especially when most entries will hit the slot limit.
                        symbol, index = item
                        if symbol in positions or symbol in closed_now:
                            continue
                        if entry_readiness and not entry_readiness[symbol][index - 1]:
                            continue
                        if live:
                            decision = decisions[symbol]
                            signal, short_signal = decision.buy, decision.short
                        elif signals is not None:
                            source = signals[symbol]
                            signal = source.long_entry[index - 1]
                            short_signal = bool(source.short_entry[index - 1])
                        else:
                            signal, short_signal = _bracket_signals(prepared[symbol], data[symbol], index, spec)
                        if signal and short_signal:
                            raise ValueError("Long and short entry signals cannot both be true on one bar.")
                        if not signal and not short_signal:
                            continue
                    has_shorts = has_shorts or short_signal
                    direction = "short" if short_signal else "long"
                    # Once the last slot is filled, no remaining entry can
                    # change cash or release a slot at this open. Research
                    # needs the count alone. Standard retains every quote.
                    if count_capacity and len(positions) == initial_available_holdings:
                        if compact_capacity:
                            capacity_row = record_capacity(capacity_row, symbol, index, stamp, direction)
                        capacity_count += 1
                        continue
                    if native is None:
                        row = rows[symbol][index]
                        prices[symbol] = Decimal(str(row["open"]))
                    else:
                        prices[symbol] = Decimal(str(native.grid.opens[symbol].item(index)))
                    entry_open = prices[symbol]
                    if allocation_mode == "holding_slots":
                        # Derive the counter from filled positions: failed entries
                        # and failed exits never consume or release a slot.
                        available_holdings = initial_available_holdings - len(positions)
                        if available_holdings == 0:
                            fill = Fill("sell" if short_signal else "buy", 0, 0, entry_open,
                                        ZERO, cash, 0, "rejected", "no_available_holdings")
                            record_fill(fill, symbol, index, stamp, index - 1, None, ZERO, direction=direction)
                            continue
                        budget = allocation_context.divide(max(cash, ZERO), available_holdings)
                    if signals is not None:
                        side = -1 if short_signal else 1
                        stop_price = entry_open * (1 - side * stop) if stop is not None else None
                        win_price = entry_open * (1 + side * win) if win is not None else None
                    elif short_signal:
                        # Bound repeating reciprocals so later cash arithmetic
                        # remains exact within the ledger's 800-digit context.
                        with localcontext() as price_context:
                            price_context.prec = 28
                            stop_price, win_price = entry_open / stop, entry_open / win
                    else:
                        stop_price, win_price = entry_open * stop, entry_open * win
                    stop_fields, win_fields = _display_pair(stop_price), _display_pair(win_price)
                    if cash <= 0 or (allocation_mode == "fixed_tenth" and cash < budget):
                        # Skip this signal, without queuing it or borrowing. At
                        # simultaneous opens the existing sorted ticker order
                        # determines which affordable entries execute first.
                        fill = Fill("sell" if short_signal else "buy", 0, 0, entry_open, Decimal(0), cash, 0,
                                    "rejected", "insufficient_cash_for_fixed_allocation" if allocation_mode == "fixed_tenth" else "insufficient_cash")
                        record_fill(fill, symbol, index, stamp, index - 1, None, budget, direction=direction)
                        continue
                    if native is not None:
                        fill = native_backend.entry_fill(item, cash, budget, entry_open, settings,
                                                         sell_factor if short_signal else buy_factor, fixed_fee)
                    else:
                        fill = _short_entry(budget, entry_open, settings) if short_signal else rebalance(budget, 0, entry_open, 1.0, settings)
                        if fill is None:
                            fill = Fill("buy", 0, 0, entry_open, Decimal(0), budget, 0,
                                        "rejected", "insufficient_cash")
                        if row["volume"] == 0:
                            fill = replace(fill, quantity=0, fees=Decimal(0), cash=budget,
                                           holdings=0, status="rejected", reason="no_reported_volume")
                        fill = replace(fill, cash=cash - (budget - fill.cash))
                    cash = fill.cash
                    entry = record_fill(fill, symbol, index, stamp, index - 1, next_id if fill.quantity else None,
                                        budget, direction=direction, entry_stop=stop_fields)
                    if not fill.quantity:
                        continue
                    margin = fill.quantity * entry_open if short_signal else ZERO
                    proceeds = fill.quantity * fill.price if short_signal else ZERO
                    holdings_by_symbol[symbol] = _Holding(fill.quantity, fill.price, fill.fees,
                                                          short_signal, margin, proceeds)
                    # The order, position and eventual exit share the original
                    # price, quantity, fee and budget, including their scales.
                    position = positions[symbol] = {
                        "record_id": next_id, "symbol": symbol, "direction": direction, "signal_index": index - 1,
                        "signal_timestamp": entry["decision_bar_timestamp"],
                        "entry_index": index, "entry_timestamp": stamp,
                        "entry_bar_timestamp": entry["bar_timestamp"], "quantity": entry["quantity"],
                        "entry_price": entry["price"], "entry_price_exact": entry["price_exact"],
                        "entry_budget": entry["entry_budget"], "entry_budget_exact": entry["entry_budget_exact"],
                        "entry_fees": entry["fees"], "entry_fees_exact": entry["fees_exact"],
                        **(_money({"reserved_margin": margin, "short_proceeds": proceeds}) if short_signal else no_margin),
                    }
                    if settings.fractional_shares:
                        position["quantity_exact"] = entry["quantity_exact"]
                    position["entry_open"], position["entry_open_exact"] = _display_pair(entry_open)
                    position["stop_price"], position["stop_price_exact"] = stop_fields
                    position["win_price"], position["win_price_exact"] = win_fields
                    if trail is not None:
                        position["initial_stop_price"], position["initial_stop_price_exact"] = stop_fields
                        position.update(stop_type=initial_stop_type, stop_updated_at=stamp)
                    next_id += 1
                if capacity_count:
                    order_totals.add("rejected", "no_available_holdings", "entry", capacity_count)

            if native is not None and phase == "open" and native.capacity:
                with measure("order_records"):
                    has_shorts = has_shorts or min(native.capacity) < 0
                    if report_mode == "full":
                        for symbol, index, direction in native.capacity_orders():
                            price = Decimal(str(native.grid.opens[symbol].item(index)))
                            fill = Fill("sell" if direction == "short" else "buy", 0, 0, price,
                                        ZERO, cash, 0, "rejected", "no_available_holdings")
                            record_fill(fill, symbol, index, stamp, index - 1, None, ZERO, direction=direction)
                    else:
                        if report_mode == "standard":
                            symbol, index, _ = next(native.capacity_orders())
                            orders.extend_capacity(capacity_fields(symbol, index, stamp), list(native.quotes()))
                        order_totals.add("rejected", "no_available_holdings", "entry", len(native.capacity))

        open_records = []
        for symbol, position in sorted(positions.items()):
            holding = holdings_by_symbol[symbol]
            signed_quantity = (-1 if holding.short else 1) * holding.quantity
            market_value = signed_quantity * prices[symbol]
            unrealized = market_value - signed_quantity * holding.price - holding.fees
            open_records.append({**position, **_money({"last_price": prices[symbol],
                                                      "market_value": market_value, "unrealized_pnl": unrealized})})
        equity_frame = pl.DataFrame(records, schema={**equity_schema, "position_count": pl.Int64,
                                                    **({"stale_position_count": pl.Int64} if observed else {}),
                                                    **({"available_holdings": pl.Int64} if allocation_mode == "holding_slots" else {}),
                                                    **_money_schema(("reserved_margin", "short_proceeds"))})
        metrics = calculate_metrics(equity_frame, fills)
        order_metrics, rejections = order_totals.summary()
        metrics.update(order_metrics)
        unrealized = sum((Decimal(p["unrealized_pnl_exact"]) for p in open_records), Decimal(0))
        total = Decimal(records[-1]["equity_exact"]) - settings.initial_cash
        if total != realized + unrealized:
            raise ArithmeticError("Portfolio profit does not reconcile to its cash ledger.")
        metrics.update(wins=outcomes["win"], losses=outcomes["loss"], inconclusive=outcomes["inconclusive"],
                       completed_trade_count=outcomes.total(), open_positions=len(positions),
                       **_money({"realized_pnl": realized, "unrealized_pnl": unrealized, "total_pnl": total}))
        if signals is not None:
            metrics["breakeven"] = outcomes["breakeven"]
        if has_shorts:
            metrics.update(long_trades=directions["long"], short_trades=directions["short"],
                           open_long_positions=sum(p["direction"] == "long" for p in positions.values()),
                           open_short_positions=sum(p["direction"] == "short" for p in positions.values()),
                           cash_deficit=max(0.0, -_display_number(cash)))
    report_progress(progress, "simulation", completed=len(events), total=len(events),
                    current_date=stamp.date(), strategy=strategy.name, unit="events")
    return BacktestResult(
        symbol="PORTFOLIO", strategy_spec=spec, settings=settings, equity=equity_frame,
        trades=trades.finish(), orders=orders.finish(), metrics=metrics, completed_trades=completed.finish(),
        open_positions=pl.DataFrame(open_records, schema={**OPEN_SCHEMA, **position_fields}),
        entry_decisions=entry_audit.finish() if entry_audit is not None else pl.DataFrame(),
        metadata={"start": start.isoformat(), "end": end.isoformat(), "tickers": sorted(data),
                  "order_rejections": rejections, "report_mode": report_mode,
                  **({"entry_summary": entry_audit.summary()} if entry_audit is not None else {}),
                  "warmup_bars": warmup, "account_model": ("shared_cash_long_short" if has_shorts else "shared_cash_long_only")
                                                        + ("_fractional_shares" if settings.fractional_shares else "_whole_shares"),
                  "short_accounting": "reserve_raw_entry_notional_and_lock_sale_proceeds_until_cover",
                  "short_borrow_costs": "not_modeled", "short_borrow_availability": "assumed",
                  "margin_calls": "not_modeled", "short_cover_deficit": "honor_full_exit_and_block_unfunded_entries",
                  "short_threshold_significant_digits": 28,
                  "share_precision": 8 if settings.fractional_shares else 0,
                  "effective_starts": {symbol: eligible_from[symbol].isoformat() for symbol in data},
                  "allocation_mode": allocation_mode,
                  **({"initial_available_holdings": initial_available_holdings,
                      "available_holdings": initial_available_holdings - len(positions)} if allocation_mode == "holding_slots" else {}),
                  "entry_percentage": format(entry_percentage.normalize(), "f") if allocation_mode == "fixed_tenth" else None,
                  "allocation": ("fixed_percentage_initial_capital_per_entry_skip_if_unfunded" if allocation_mode == "fixed_tenth"
                                 else "current_cash_divided_by_available_holdings" if allocation_mode == "holding_slots"
                                 else "cash_divided_by_eligible_nonheld_tickers_at_open"),
                  "simultaneous_entry_priority": "entry_policy" if entry_manager is not None else "ticker_ascending",
                  "execution": "next_bar_open_entry_strict_intrabar_threshold_exit",
                  "exit_price_model": ("recovery_open_if_crossed_else_intrabar_threshold" if observed
                                       else "stop_or_target_threshold_with_adverse_slippage_including_gaps"),
                  "exit_timestamp_semantics": ("recovery_open_or_bar_close" if observed
                                               else "bar_close_recognition_intrabar_time_unknown"),
                  "ambiguous_exit_policy": "inconclusive_stop_at_stop_price",
                  "simultaneous_exit_fees": ("pool_exits_mandatory_short_covers_then_all_or_none_cash_consuming_long_sales" if has_shorts
                                             else "pool_positive_volume_sale_proceeds_then_all_or_none_cash_consuming_exits"),
                  "threshold_basis": ("raw_entry_open_then_completed_execution_bar_extremes"
                                      if trail is not None else "raw_entry_open"),
                  "end_position_policy": "mark_to_market_at_last_close",
                  "dividends": "excluded", "liquidity_model": "unlimited_on_positive_volume_bars",
                  "cash_arithmetic": "Decimal_800_significant_digits", "settings": settings.to_dict(),
                  **({"trailing_stop": strategy.trailing_stop,
                      "trailing_stop_basis": "completed_execution_bar_high_long_low_short",
                      "trailing_stop_effective": "next_bar_open"} if trail is not None else {}),
                  **({"execution": "completed_bar_signals_next_open_exits_before_entries",
                      "exit_price_model": "next_open_signal_or_gap_intrabar_threshold_or_session_close",
                      "exit_timestamp_semantics": "open_for_signal_and_gap_close_for_intrabar_and_session",
                      "entry_expiry": ("next_session_open" if strategy.execution_timeframe == "1d"
                                       else "same_session_adjacent_open_only"),
                      "holding_period": "XNYS_sessions_including_entry_day",
                      "exit_order": "protective_then_mandatory_then_screen_then_signal",
                      "allow_overnight": strategy.allow_overnight,
                      "max_holding_days": strategy.max_holding_days} if signals is not None else {})},
    )
