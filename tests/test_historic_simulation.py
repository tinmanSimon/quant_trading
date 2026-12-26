"""Replay invariants, execution rules, valuation and durability over local fixtures."""

from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
import json
import sqlite3

import polars as pl
import pytest

from data_pipeline import DataIntegrityError, DataRequest
from data_pipeline.processing import ResampleIntraday, ScalePrices, TradingSession
from data_pipeline.processing.processors.time_window import TimeWindowFilter
from data_pipeline.processing.processors.intraday import ResamplingWarning
from research import Research
from research.simulation import SimulationError, Simulator


OPEN = datetime(2024, 1, 2, 14, 30, tzinfo=UTC)
MINUTE = timedelta(minutes=1)


def save(base, rows, *, symbol="ABC", provider="yahoo", timeframe="1m"):
    frame = pl.DataFrame([
        dict(timestamp=stamp, symbol=symbol, open=o, high=h, low=l, close=c, volume=v)
        for stamp, o, h, l, c, v in rows
    ])
    request = DataRequest(symbol, rows[0][0], rows[-1][0] + timedelta(days=1), timeframe, provider)
    return base.pipeline.ingest_frame(request, frame).raw


@pytest.fixture
def base(tmp_path):
    return Research(tmp_path / "data", tmp_path / "runs")


@pytest.fixture
def exchange(base):
    save(base, [
        (OPEN, 90, 100, 80, 90, 100),
        (OPEN + MINUTE, 105, 108, 99, 104, 100),
        (OPEN + 2 * MINUTE, 110, 125, 70, 111, 100),
        (OPEN + 3 * MINUTE, 109, 112, 99, 108, 100),
        (OPEN + 4 * MINUTE, 80, 84, 70, 78, 100),
        (OPEN + 5 * MINUTE, 82, 98, 80, 96, 100),
        (OPEN + 7 * MINUTE, 110, 120, 110, 118, 100),
    ])
    save(base, [(OPEN, 10, 10, 10, 10, 1), (OPEN + 5 * MINUTE, 12, 12, 12, 12, 1)],
         timeframe="5m")
    save(base, [(OPEN + MINUTE, 20, 20, 20, 20, 1), (OPEN + 6 * MINUTE, 23, 24, 21, 21, 1)],
         timeframe="5m", symbol="XYZ")
    return Simulator(base)


def begin(sim, start=OPEN, **kwargs):
    return sim.start(start=start, layer="raw", provider="yahoo", **kwargs)


def buy(sim, run, limit=120, quantity=10, **kwargs):
    return sim.place(run, symbol="ABC", side="buy", quantity=quantity, limit=limit, **kwargs)


def sell(sim, run, limit, quantity=10, **kwargs):
    return sim.place(run, symbol="ABC", side="sell", quantity=quantity, limit=limit, **kwargs)


def test_screen_clock_check_tracks_advances_and_replacement_without_loading_pins(exchange, monkeypatch):
    assert exchange.active_clock() is None
    run = begin(exchange)
    with monkeypatch.context() as patch:
        patch.setattr(exchange, "_current", lambda *_: pytest.fail("Reloaded simulation universe"))
        assert exchange.active_clock() == (run.run_id, OPEN)
    run = exchange.advance(run, 1, "minute")
    assert exchange.active_clock() == (run.run_id, OPEN + MINUTE)
    replacement = begin(exchange, start=run.now)
    assert exchange.active_clock() == (replacement.run_id, run.now)
    exchange.finish(replacement)
    assert exchange.active_clock() is None


def test_strict_next_open_first_touch_and_mark_to_market(exchange):
    sim = exchange
    run = begin(sim)
    assert set(run.by_symbol) == {"ABC", "XYZ"}
    assert run.execution_feed("ABC") == "1m" and run.execution_feed("XYZ") == "5m"
    assert run.cash == run.equity == 10000
    run = buy(sim, run, limit=101)
    assert run.orders[0].status == "Queued" and run.orders[0].placed_at is None
    assert run.cash == 10000 and run.available_cash == 8990
    run = sim.advance(run, 59, "second")
    assert not run.positions and run.orders[0].placed_at is None
    run = sim.advance(run, 1, "second")
    assert run.orders[0].placed_at == OPEN + MINUTE
    assert not run.trades  # Opening 105 cannot use this bar's later low of 99.
    run = sim.advance(run, 59, "second")
    assert run.orders[0].status == "Working" and run.cash == 10000
    run = sim.advance(run, 1, "second")
    trade, = run.trades
    assert trade.price == 101 and trade.filled_at == OPEN + 2 * MINUTE
    assert run.cash == 8990 and run.equity == 10090  # next opening quote 110
    run = sell(sim, run, 110)
    assert run.available_shares("ABC") == 0
    with pytest.raises(SimulationError, match="shares"):
        sell(sim, run, 110, quantity=1)
    run = sim.advance(run, 1, "minute")
    assert run.orders[-1].status == "Working"  # ignored high of 125 on the submission bar
    run = sim.advance(run, 1, "minute")
    assert run.trades[-1].price == 110 and run.realized == 90
    assert not run.positions and run.cash == run.equity == 10090
    assert [point.when for point in run.curve] == sorted(set(point.when for point in run.curve))
    assert run.curve[0].equity == 10000 and run.curve[-1].equity == run.equity


def test_partial_sales_cost_basis_and_open_price_improvement(exchange):
    sim = exchange
    run = sim.advance(buy(sim, begin(sim), limit=110), 1, "minute")
    assert not run.trades and run.available_cash == 8900
    run = sim.advance(buy(sim, run, limit=110), 1, "minute")
    assert run.trades[0].price == 105 and run.available_cash == 7850
    run = sim.advance(run, 1, "minute")
    assert run.positions["ABC"].average_cost == Decimal("107.5")
    run = sim.advance(sell(sim, run, 70, 5), 2, "minute")
    assert run.trades[-1].price == 80 and run.realized == Decimal("-137.5")
    holding = run.positions["ABC"]
    assert holding.quantity == 15 and holding.average_cost == Decimal("107.5")
    assert run.equity - run.initial_cash == run.realized + holding.value - holding.cost
    run = sim.advance(sell(sim, run, 70, 15), 1, "hour")
    assert run.trades[-1].price == 110 and run.realized == -100
    assert run.equity == 9900 and not run.positions


@pytest.mark.parametrize("side", ["buy", "sell"])
def test_fractional_minimum_is_strict_and_uses_unrounded_limit_value(exchange, side):
    sim = exchange
    run = begin(sim)
    if side == "sell":
        run = sim.advance(buy(sim, run, quantity=1), 2, "minute")
    for quantity in ("0.04999999", "0.05", "0.050000011"):  # below, exactly $5, excess precision
        with pytest.raises(SimulationError):
            sim.place(run, symbol="ABC", side=side, quantity=Decimal(quantity), limit=100)
    assert sim.active() == run
    smallest = Decimal("0.05000001")
    run = sim.place(run, symbol="ABC", side=side, quantity=smallest, limit=100)
    assert run.orders[-1].quantity == smallest
    run = sim.advance(run, 2, "minute")
    assert run.trades[-1].side == side and run.trades[-1].quantity == smallest


def test_fractional_minimum_allows_price_improvement_and_exempts_whole_shares(exchange):
    sim = exchange
    run = buy(sim, begin(sim), quantity=1, limit=4)
    run = buy(sim, run, quantity=0.04, limit=126, stop=103)
    assert run.available_cash == Decimal("9990.96")
    run = sim.advance(run, 1, "minute")
    assert run.orders[-1].triggered_at == OPEN + MINUTE and not run.trades
    run = sim.advance(run, 1, "minute")
    trade, = run.trades
    assert trade.triggered_at == trade.placed_at == OPEN + MINUTE
    assert trade.filled_at == OPEN + 2 * MINUTE
    assert trade.quantity * trade.price == Decimal("4.20")  # submitted at $5.04
    assert run.cash == Decimal("9995.80") and run.available_cash == Decimal("9991.80")


def test_fractional_reservations_cost_basis_and_realized_pnl_survive_reload(base, exchange):
    sim = exchange
    run = buy(sim, begin(sim, cash=20), quantity=Decimal("0.125"), limit=120)
    assert run.available_cash == 5
    with pytest.raises(SimulationError, match="cash"):
        buy(sim, run, quantity=0.05, limit=120)
    run = sim.advance(run, 2, "minute")
    half = Decimal("0.0625")
    run = sell(sim, run, limit=100, quantity=half)
    assert run.available_shares("ABC") == half
    with pytest.raises(SimulationError, match="shares"):
        sell(sim, run, limit=100, quantity=Decimal("0.06250001"))
    sim = Simulator(base)
    assert sim.active() == run
    run = sim.advance(run, 2, "minute")
    assert run.realized == Decimal("0.25")  # half sold at 109, basis 105
    assert run.positions["ABC"].quantity == half and run.positions["ABC"].average_cost == 105
    run = sell(sim, run, limit=81, stop=103, quantity=half)
    assert run.available_shares("ABC") == 0
    run = sim.advance(run, 2, "minute")
    assert run.trades[-1].realized == Decimal("-1.4375")  # gap open at 82
    assert not run.positions and run.cash == run.equity == Decimal("18.8125")
    finished = sim.finish(run)
    assert sim.result(run.run_id) == finished
    assert sim.history()[0]["pnl"] == finished.realized == Decimal("-1.1875")


def test_one_volume_budget_across_sides_open_matches_then_intrabar_fifo(base):
    save(base, [
        (OPEN, 10, 10, 10, 10, 2.0),
        (OPEN + 2 * MINUTE, 11, 14, 8, 12, 3.5),
        (OPEN + 3 * MINUTE, 12, 13, 9, 12, 1.0),
        (OPEN + 4 * MINUTE, 9, 10, 9, 9, 1.0),
    ])
    sim = Simulator(base)

    def submit():
        run = buy(sim, begin(sim, start=OPEN - MINUTE), quantity=2, limit=10)
        run = sim.advance(run, 2, "minute")
        # Orders 2 and 3 need a move away from the open. Orders 4 and 5 match at the open.
        run = sell(sim, run, limit=13, quantity=1)
        run = buy(sim, run, limit=10, quantity=1)
        run = buy(sim, run, limit=12, quantity=2)
        return sell(sim, run, limit=11, quantity=1)

    run = sim.advance(submit(), 119, "second")
    assert len(run.trades) == 1 and run.available_shares("ABC") == 0
    run = sim.advance(run, 1, "second")
    half = Decimal("0.5")
    assert [(t.number, t.quantity, t.price) for t in run.trades[1:]] == [
        (4, 2, 11), (5, 1, 11), (2, half, 13),
    ]
    assert run.orders[1].status == "Partially filled" and run.orders[1].pending
    assert run.orders[1].remaining == run.orders[1].filled_quantity == half
    assert run.orders[2].filled_quantity == 0 and run.cash - run.available_cash == 10
    assert run.available_shares("ABC") == 2 and run.realized == Decimal("1.75")
    run = sim.advance(run, 1, "minute")
    assert [(t.number, t.quantity) for t in run.trades[-2:]] == [(2, half), (3, half)]
    run = sim.advance(run, 1, "minute")
    assert run.orders[2].price == Decimal("9.5") and run.orders[2].remaining == 0
    assert all(o.status == "Filled" for o in run.orders)
    fast = sim.advance(submit(), 4, "minute")
    assert fast.trades == run.trades and fast.positions == run.positions
    assert fast.cash == run.cash and fast.equity == run.equity


def test_exhausted_volume_still_triggers_stop_and_never_rounds_capacity_up(base):
    save(base, [(OPEN, 10, 12, 9, 10, 1.000000009), (OPEN + MINUTE, 10, 10, 10, 10, 1.0)])
    sim = Simulator(base)
    run = buy(sim, begin(sim, start=OPEN - MINUTE), quantity=1, limit=10)
    run = buy(sim, run, quantity=1, stop=11, limit=12)
    run = sim.advance(run, 119, "second")
    assert not run.trades and run.orders[1].triggered_at is None
    run = sim.advance(run, 1, "second")
    assert len(run.trades) == 1 and run.orders[1].triggered_at == OPEN + MINUTE
    assert run.orders[1].remaining == 1 and run.cash - run.available_cash == 12
    run = sim.advance(run, 1, "minute")
    assert run.trades[-1].number == 2 and run.trades[-1].price == 10
    assert run.trades[-1].quantity == 1 and run.trades[-1].filled_at == OPEN + 2 * MINUTE


@pytest.mark.parametrize("cancel", [True, False])
def test_partial_buy_reserves_only_remainder_and_preserves_tiny_final_fill(base, cancel):
    save(base, [(OPEN, 100, 101, 100, 101, 1), (OPEN + MINUTE, 120, 120, 119, 120, 1)])
    sim = Simulator(base)
    quantity = Decimal("1.00000001")
    tail = Decimal("0.00000001")
    run = buy(sim, begin(sim, start=OPEN - MINUTE, cash=150), quantity=quantity, limit=125)
    run = sim.advance(run, 2, "minute")
    assert run.orders[0].filled_quantity == 1 and run.orders[0].remaining == tail
    assert run.cash == 50 and run.available_cash == 50 - tail * 125
    with pytest.raises(SimulationError, match="cash"):
        buy(sim, run, quantity=1, limit=50)
    sim = Simulator(Research(base.pipeline.store.data_dir, base.runs_dir))
    assert sim.active() == run
    if cancel:
        run = sim.cancel(run, 1)
        assert run.available_cash == run.cash and not run.orders[0].pending
        assert run.orders[0].status == "Remainder cancelled"
    run = sim.advance(run, 1, "minute")
    if cancel:
        assert len(run.trades) == 1 and run.positions["ABC"].quantity == 1
        assert run.orders[0].filled_quantity == 1 and run.cash == 50
    else:
        assert [t.quantity for t in run.trades] == [1, tail]
        assert run.orders[0].price == (100 + 120 * tail) / quantity
        assert run.positions["ABC"].quantity == quantity and run.available_cash == 50 - 120 * tail
    finished = sim.finish(run)
    assert sim.result(run.run_id) == finished and sim.history()[0]["fills"] == len(run.trades)


@pytest.mark.parametrize("cancel", [True, False])
def test_partial_stop_sale_stays_triggered_and_preserves_realized_pnl_on_cancel(base, cancel):
    save(base, [
        (OPEN, 100, 100, 100, 100, 3),
        (OPEN + 2 * MINUTE, 120, 125, 90, 99, 1),
        (OPEN + 3 * MINUTE, 101, 110, 99, 105, 2),
    ])
    sim = Simulator(base)
    run = buy(sim, begin(sim, start=OPEN - MINUTE), quantity=3)
    run = sim.advance(run, 2, "minute")
    run = sell(sim, run, quantity=3, stop=95, limit=90)
    run = sim.advance(run, 2, "minute")
    assert run.trades[-1].price == 95 and run.trades[-1].realized == -5
    assert run.orders[-1].remaining == 2 and run.available_shares("ABC") == 0
    with pytest.raises(SimulationError, match="shares"):
        sell(sim, run, quantity=1, limit=100)
    if cancel:
        run = sim.cancel(run, 2)
        assert run.available_shares("ABC") == 2
    run = sim.advance(run, 1, "minute")
    if cancel:
        assert len(run.trades) == 2 and run.realized == -5
        assert run.positions["ABC"].cost == 200 and run.equity == 10005
    else:
        assert run.trades[-1].triggered_at == OPEN + 3 * MINUTE  # no second crossing required
        assert run.trades[-1].price == 101 and run.trades[-1].realized == 2
        assert run.orders[-1].price == 99 and run.realized == -3
        assert not run.positions and run.equity == 9997


@pytest.mark.parametrize("limit, fills", [(2, [2]), (2.5, [2]), (2.51, [1, 1])])
def test_whole_share_orders_at_or_below_five_dollars_require_a_single_fill(base, limit, fills):
    save(base, [(OPEN, 2, 2, 2, 2, 1), (OPEN + MINUTE, 2, 2, 2, 2, 2)])
    sim = Simulator(base)
    run = buy(sim, begin(sim, start=OPEN - MINUTE), quantity=2, limit=limit)
    run = sim.advance(run, 2, "minute")
    if limit <= 2.5:
        assert not run.trades and run.orders[0].remaining == 2
        assert run.available_cash == run.initial_cash - 2 * Decimal(str(limit))
    run = sim.advance(run, 1, "minute")
    assert [t.quantity for t in run.trades] == fills
    assert run.orders[0].status == "Filled" and run.cash == run.available_cash == 9996


def test_stop_gap_waits_for_limit_recovery_and_never_uses_an_earlier_high(exchange):
    sim = exchange
    run = sim.advance(buy(sim, begin(sim)), 2, "minute")
    run = sell(sim, run, limit=95, stop=98)
    run = sim.advance(run, 2, "minute")
    stop = run.orders[-1]
    assert stop.placed_at == OPEN + 3 * MINUTE
    assert stop.triggered_at == OPEN + 4 * MINUTE  # gap open of 80 below both prices
    assert stop.pending and run.available_shares("ABC") == 0
    run = sim.advance(run, 119, "second")
    assert run.orders[-1].pending
    run = sim.advance(run, 1, "second")
    assert run.trades[-1].price == 95 and run.realized == -100


def test_intrabar_stop_crossings_buy_and_sell(exchange):
    sim = exchange
    run = buy(sim, begin(sim), stop=107, limit=108)
    run = sim.advance(run, 1, "minute")
    assert run.orders[0].status == "Waiting for stop"
    run = sim.advance(run, 1, "minute")
    assert run.trades[0].price == 107
    run = sell(sim, run, stop=103, limit=100)
    run = sim.advance(run, 119, "second")
    assert run.orders[1].status == "Waiting for stop"
    run = sim.advance(run, 1, "second")
    assert run.trades[-1].price == 103 and run.realized == -40


def test_same_results_across_step_sizes_and_distinct_symbol_clocks(exchange):
    sim = exchange
    results = []
    for steps in [[600], [1, 59, 12, 48, 120, 107, 253]]:
        run = begin(sim, start=OPEN - timedelta(seconds=1))
        run = sim.place(run, symbol="XYZ", side="buy", limit=22, quantity=100)
        run = buy(sim, run, limit=106)
        for seconds in steps:
            run = sim.advance(run, seconds, "second")
        results.append((run.trades, run.positions, run.equity))
        assert [o.symbol for o in run.trades] == ["ABC", "XYZ"]
        assert [o.price for o in run.trades] == [90, 20]
        assert [o.placed_at for o in run.trades] == [OPEN, OPEN + MINUTE]
        assert [o.filled_at for o in run.trades] == [OPEN + MINUTE, OPEN + 6 * MINUTE]
        assert run.positions["XYZ"].quantity == 1 and run.orders[0].remaining == 99
        assert run.positions["XYZ"].mark == 23 and run.positions["ABC"].mark == 118
    assert results[0] == results[1]


def test_zero_volume_missing_bars_and_end_of_data(base):
    save(base, [(OPEN, 7, 9, 6, 8, 0), (OPEN + 8 * MINUTE, 10, 13, 10, 11, 100)])
    sim = Simulator(base)
    run = buy(sim, begin(sim, start=OPEN - MINUTE), limit=12)
    run = sim.advance(run, 8, "minute")
    assert run.orders[0].placed_at == OPEN and not run.trades
    run = sim.advance(run, 1, "minute")
    assert not run.trades
    run = sim.advance(run, 1, "minute")
    assert run.trades[0].price == 10 and run.trades[0].filled_at == OPEN + 9 * MINUTE
    run = sim.advance(sell(sim, run, 10), 2, "day")
    assert run.equity == 10010 and run.positions["ABC"].marked_at == OPEN + 9 * MINUTE
    assert run.orders[-1].status == "Queued"
    finished = sim.finish(run)
    assert finished.equity == 10010 and finished.orders[-1].cancelled_at == finished.now
    assert len(finished.trades) == 1


@pytest.mark.parametrize("filter_open", [False, True])
def test_partial_aggregate_waits_for_its_first_input_and_does_not_remark_early(base, filter_open):
    rows = []
    for i in range(60):
        if (not filter_open and i < 5) or 30 <= i < 35:
            continue
        price = 10 if i < 30 else 20
        rows.append((OPEN + i * MINUTE, price, price, price, price, 1))
    raw = save(base, rows)
    session = TradingSession(OPEN.date(), OPEN, OPEN + 60 * MINUTE)
    steps = [TimeWindowFilter(start_time=time(9, 35))] if filter_open else []
    steps.append(ResampleIntraday((session,), target_timeframe="30m", incomplete="aggregate_available"))
    with pytest.warns(ResamplingWarning, match="Aggregated available"):
        base.pipeline.process(raw.dataset_id, processors=steps)
    sim = Simulator(base)

    def submit():
        run = sim.start(start=OPEN - timedelta(seconds=1), layer="processed", provider="yahoo")
        return buy(sim, run, stop=9)

    run = sim.advance(submit(), 1, "second")
    assert run.orders[0].placed_at == OPEN and not run.trades
    run = sim.advance(run, 299, "second")
    assert run.orders[0].triggered_at is None and not sim.research(run).pipeline.choices()
    run = sim.advance(run, 1, "second")
    assert run.orders[0].triggered_at == OPEN + 5 * MINUTE and not run.trades
    run = sim.advance(run, 25, "minute")
    assert run.trades[0].filled_at == OPEN + 30 * MINUTE and run.trades[0].price == 10
    assert run.positions["ABC"].mark == 10 and run.equity == 10000
    run = sim.advance(run, 5, "minute")
    assert run.positions["ABC"].mark == 20 and run.equity == 10100
    fast = sim.advance(submit(), 35 * 60 + 1, "second")
    assert fast.trades == run.trades and fast.positions == run.positions


def test_replacement_is_atomic_and_stale_tabs_cannot_modify_new_account(base, exchange):
    sim = exchange
    first = begin(sim, tickers=["abc"], cash="1000.27")
    queued = buy(sim, first, quantity=5)
    with pytest.raises(SimulationError, match="another tab"):
        sim.advance(first, 1, "minute")
    with pytest.raises(SimulationError):
        begin(sim, tickers=["UNKNOWN"])
    assert sim.active() == queued and not sim.history()
    run = begin(sim, tickers=["XYZ"], cash=3000)
    reloaded = Simulator(Research(base.pipeline.store.data_dir, base.runs_dir))
    assert reloaded.active() == run
    assert run.cash == 3000 and not run.orders and list(run.by_symbol) == ["XYZ"]
    assert [h["run_id"] for h in sim.history()] == [first.run_id]
    with pytest.raises(SimulationError):
        sim.finish(queued)
    with pytest.raises(SimulationError):
        buy(sim, run)
    assert sim.finish(run).ended
    assert sim.active() is None
    assert [h["run_id"] for h in sim.history()] == [run.run_id, first.run_id]
    previous = reloaded.result(first.run_id)
    assert previous.orders[0].status == "Cancelled" and previous.cash == Decimal("1000.27")
    assert not base.list_runs()


def test_previous_whole_share_ledger_can_resume_and_archive_fractional_trades(exchange):
    sim = exchange
    run = buy(sim, begin(sim), limit=50, quantity=3)
    run = buy(sim, run, limit=110, quantity=2)
    run = sim.advance(run, 2, "minute")
    run = sell(sim, run, limit=108, quantity=1)
    run = sim.advance(run, 2, "minute")
    assert run.realized == 4 and run.orders[0].pending

    # Recreate the original persisted format with single executions embedded
    # in orders, including an unfilled order and a profitable sale.
    with sqlite3.connect(sim.path) as db:
        state = json.loads(db.execute("SELECT state FROM simulations").fetchone()[0])
        fills = {t["number"]: t for t in state.pop("trades")}
        for order in state["orders"]:
            order["quantity"] = int(order["quantity"]["$amount"])
            del order["filled_value"], order["filled_quantity"]
            fill = fills.get(order["number"], {})
            for key in ("fill_number", "cash_after", "realized", "price"):
                order[key] = fill.get(key)
        state["positions"]["ABC"]["quantity"] = 1
        db.execute("UPDATE simulations SET state=?", (json.dumps(state),))
    assert sim.active() == run
    run = sim.advance(sell(sim, sim.active(), limit=80, quantity=0.25), 2, "minute")
    assert [t.fill_number for t in run.trades] == [1, 2, 3]
    assert run.realized == Decimal("-1.75")
    assert sim.finish(run) == sim.result(run.run_id)


def test_reject_invalid_commands_without_partial_state(exchange):
    sim = exchange
    run = buy(sim, begin(sim, cash=500), limit=100, quantity=5)
    with pytest.raises(SimulationError, match="cash"):
        buy(sim, run, limit=.01, quantity=1)
    for kwargs in ({"quantity": -1}, {"quantity": 0.000000001}, {"quantity": True}, {"limit": 0},
                   {"limit": float("nan")}, {"limit": float("inf")}, {"stop": -1}, {"stop": 122}):
        with pytest.raises(SimulationError):
            buy(sim, run, **kwargs)
    with pytest.raises(SimulationError, match="stop"):
        sell(sim, run, 10, stop=9)
    with pytest.raises(SimulationError, match="shares"):
        sell(sim, run, 10)
    with pytest.raises(SimulationError, match="buy or sell"):
        sim.place(run, symbol="ABC", side="short", quantity=10, limit=1)
    for count, unit in ((0, "day"), (1.5, "hour"), (1, "year"), (-1, "minute"), (10**30, "day")):
        with pytest.raises(SimulationError):
            sim.advance(run, count, unit)
    for value in (0, -12, "invalid", "NaN", "Infinity", "1e1000000", "1e-1000000"):
        with pytest.raises(SimulationError):
            begin(sim, cash=value)
    for start in (OPEN.replace(microsecond=1), OPEN.replace(tzinfo=None), datetime(2999, 1, 1, tzinfo=UTC)):
        with pytest.raises(SimulationError):
            begin(sim, start=start)
    assert sim.active() == run
    run = sim.cancel(run, 1)
    assert run.available_cash == 500
    with pytest.raises(SimulationError, match="no longer open"):
        sim.cancel(run, 1)
    run = sim.advance(run, 5, "minute")
    assert not run.trades


def test_processed_choice_and_rollback_on_integrity_failure(base):
    raw = save(base, [(OPEN, 10, 11, 9, 10, 1)])
    twice = base.pipeline.process(raw.dataset_id, processors=[ScalePrices(2)])
    base.pipeline.process(raw.dataset_id, processors=[ScalePrices(3)])
    sim = Simulator(base)
    options = dict(layer="processed", provider="yahoo", start=OPEN - MINUTE)
    with pytest.raises(SimulationError, match="pipeline"):
        sim.start(**options)
    run = buy(sim, sim.start(**options, pipelines={"1m": twice.pipeline_id}))
    path = base.pipeline.store.data_dir / twice.relative_path
    original = path.read_bytes()
    path.write_bytes(b"damaged")
    with pytest.raises(DataIntegrityError):
        sim.advance(run, 2, "minute")
    assert sim.active() == run
    path.write_bytes(original)
    run = sim.advance(run, 2, "minute")
    assert run.trades[0].price == 20
