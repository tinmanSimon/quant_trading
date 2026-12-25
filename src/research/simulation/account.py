"""Long-only manual account. Only the advance operation consumes market events."""

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
from functools import cached_property
from itertools import groupby
import math
from operator import attrgetter

from data_pipeline.storage.models import DatasetRef
from research.backtesting.execution import MAX_SHARES, SHARE_QUANTUM
from research.errors import ResearchError

from .clock import interval_size


PARTIAL_THRESHOLD = Decimal("5")


class SimulationError(ResearchError):
    """A rejected simulation command leaves the saved account unchanged."""


def positive_amount(value, label):
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        raise SimulationError(f"{label} must be a positive number.") from None
    if not amount.is_finite() or not math.isfinite(float(amount)) or float(amount) <= 0:
        raise SimulationError(f"{label} must be a positive, finite number.")
    return amount


@dataclass
class Order:
    number: int
    symbol: str
    side: str
    quantity: Decimal
    limit: Decimal
    stop: Decimal | None
    submitted_at: datetime
    placed_at: datetime | None = None
    triggered_at: datetime | None = None
    cancelled_at: datetime | None = None
    filled_at: datetime | None = None
    filled_quantity: Decimal = Decimal(0)
    filled_value: Decimal = Decimal(0)

    @property
    def remaining(self):
        return self.quantity - self.filled_quantity

    @property
    def price(self):
        return self.filled_value / self.filled_quantity if self.filled_quantity else None

    @property
    def pending(self):
        return self.cancelled_at is None and self.filled_at is None

    @property
    def status(self):
        if self.cancelled_at:
            return "Remainder cancelled" if self.filled_quantity else "Cancelled"
        if self.filled_at:
            return "Filled"
        if self.filled_quantity:
            return "Partially filled"
        if not self.placed_at:
            return "Queued"
        if self.stop and not self.triggered_at:
            return "Waiting for stop"
        return "Working"

    def observe_open(self, event):
        """Activation and stop quotes are visible before volume is known."""
        if self.placed_at is None:
            self.placed_at = event.opened
        if event.price is None or self.stop is None or self.triggered_at is not None:
            return
        if (event.price >= self.stop if self.side == "buy" else event.price <= self.stop):
            self.triggered_at = event.when

    def match(self, event):
        """Return the opening or intrabar match and its price for a completed bar."""
        buy = self.side == "buy"
        if self.stop is not None and self.triggered_at is None:
            if (event.high < self.stop if buy else event.low > self.stop):
                return None
            self.triggered_at = event.when
            # A continuous crossing through the stop, never a pre-trigger extreme.
            return False, self.stop
        if (event.opening <= self.limit if buy else event.opening >= self.limit):
            return True, event.opening
        if (event.low <= self.limit if buy else event.high >= self.limit):
            return False, self.limit
        return None


@dataclass(frozen=True)
class Trade:
    """A single execution. Several fills can reference the same order number."""

    fill_number: int
    number: int
    symbol: str
    side: str
    stop: Decimal | None
    placed_at: datetime
    triggered_at: datetime | None
    filled_at: datetime
    quantity: Decimal
    price: Decimal
    realized: Decimal | None
    cash_after: Decimal


@dataclass
class Position:
    quantity: Decimal
    cost: Decimal
    mark: Decimal
    marked_at: datetime

    @property
    def value(self):
        return self.mark * self.quantity

    @property
    def average_cost(self):
        return self.cost / self.quantity


@dataclass(frozen=True)
class Valuation:
    when: datetime
    cash: Decimal
    equity: Decimal


@dataclass
class Run:
    run_id: str
    layer: str
    provider: str
    sources: tuple[DatasetRef, ...]
    start: datetime
    now: datetime
    initial_cash: Decimal
    cash: Decimal
    positions: dict[str, Position] = field(default_factory=dict)
    orders: list[Order] = field(default_factory=list)
    trades: list[Trade] = field(default_factory=list)
    curve: list[Valuation] = field(default_factory=list)
    version: int = 0
    ended: bool = False

    @cached_property
    def by_symbol(self):
        groups = {}
        for source in self.sources:
            groups.setdefault(source.symbol, []).append(source)
        return groups

    def execution_feed(self, symbol):
        if symbol not in self.by_symbol:
            raise SimulationError("Choose a ticker in this simulation.")
        return min((item.timeframe for item in self.by_symbol[symbol]), key=interval_size)

    @property
    def equity(self):
        return self.cash + sum(position.value for position in self.positions.values())

    @property
    def realized(self):
        return sum((t.realized for t in self.trades if t.realized is not None), Decimal(0))

    @property
    def available_cash(self):
        return self.cash - sum(o.limit * o.remaining for o in self.orders if o.pending and o.side == "buy")

    def available_shares(self, symbol):
        held = self.positions[symbol].quantity if symbol in self.positions else Decimal(0)
        return held - sum(o.remaining for o in self.orders if o.pending and o.side == "sell" and o.symbol == symbol)

    def place(self, *, symbol, side, quantity, limit, stop=None):
        if self.ended or symbol not in self.by_symbol:
            raise SimulationError("Choose a ticker in the active simulation.")
        if side not in ("buy", "sell"):
            raise SimulationError("Choose buy or sell.")
        quantity = positive_amount(quantity, "Shares")
        if quantity > MAX_SHARES or quantity != quantity.quantize(SHARE_QUANTUM):
            raise SimulationError(f"Enter at most {MAX_SHARES:,} shares with up to 8 decimal places.")
        quantity = quantity.normalize()
        limit = positive_amount(limit, "Limit price")
        if quantity != quantity.to_integral_value() and quantity * limit <= PARTIAL_THRESHOLD:
            raise SimulationError("Fractional orders must total more than $5 at the limit price.")
        if stop is not None:
            stop = positive_amount(stop, "Stop price")
            if side == "sell" and limit > stop:
                raise SimulationError("A sell stop-limit needs a limit at or below the stop.")
            if side == "buy" and limit < stop:
                raise SimulationError("A buy stop-limit needs a limit at or above the stop.")
        if side == "buy" and quantity * limit > self.available_cash:
            raise SimulationError("Insufficient available cash after reserving other buy orders.")
        if side == "sell" and quantity > self.available_shares(symbol):
            raise SimulationError("Insufficient available shares. Short selling is disabled.")
        # Do not look up the next timestamp, or even disclose whether one exists.
        self.orders.append(Order(len(self.orders) + 1, symbol, side, quantity, limit, stop, self.now))

    def cancel(self, number):
        if self.ended or type(number) is not int or not 1 <= number <= len(self.orders):
            raise SimulationError("Choose an open order in the active simulation.")
        order = self.orders[number - 1]
        if not order.pending:
            raise SimulationError("This order is no longer open.")
        order.cancelled_at = self.now

    def _fill(self, order, when, price, quantity):
        position = self.positions.get(order.symbol)
        value = price * quantity
        realized = None
        if order.side == "buy":
            self.cash -= value
            if position is None:
                self.positions[order.symbol] = Position(quantity, value, price, when)
            else:
                position.cost += value
                position.quantity += quantity
        else:
            self.cash += value
            basis = position.cost if quantity == position.quantity else position.cost * quantity / position.quantity
            realized = value - basis
            position.quantity -= quantity
            position.cost -= basis
            if not position.quantity:
                del self.positions[order.symbol]
        order.filled_quantity += quantity
        order.filled_value += value
        if not order.remaining:
            order.filled_at = when
        self.trades.append(Trade(len(self.trades) + 1, order.number, order.symbol, order.side, order.stop,
                                 order.placed_at, order.triggered_at, when, quantity, price, realized, self.cash))

    def _execute(self, event, orders):
        if not event.is_close:
            for order in orders:
                if event.opened > order.submitted_at:
                    order.observe_open(event)
            return
        if event.volume <= 0:
            return

        opening, intrabar = [], []
        for order in orders:
            if event.opened <= order.submitted_at:
                continue
            match = order.match(event)
            if match is not None:
                at_open, price = match
                (opening if at_open else intrabar).append((order, price))
        if not opening and not intrabar:
            return
        # Both sides share a single volume budget. Even orders behind a large
        # fill need to observe stop crossings before we allocate that budget.
        volume = min(event.volume, Decimal(MAX_SHARES)).quantize(SHARE_QUANTUM, rounding=ROUND_FLOOR)
        for order, price in opening + intrabar:
            if not volume:
                break
            if order.remaining > volume and order.quantity * order.limit <= PARTIAL_THRESHOLD:
                continue
            quantity = min(order.remaining, volume)
            self._fill(order, event.when, price, quantity)
            volume -= quantity

    def record(self, when):
        point = Valuation(when, self.cash, self.equity)
        if self.curve and self.curve[-1].when == when:
            self.curve[-1] = point
        else:
            self.curve.append(point)

    def advance(self, target, events):
        """Settle in time order, including bars that straddle two advances."""
        if self.ended or target <= self.now:
            raise SimulationError("Advance the active simulation to a later time.")
        pending = {}
        for order in self.orders:
            if order.pending:
                pending.setdefault(order.symbol, []).append(order)
        previous = self.now
        for when, group in groupby(events, key=attrgetter("when")):
            if not previous < when <= target:
                raise SimulationError("Invalid execution clock. The account was left unchanged.")
            if when.date() != previous.date():
                self.record(previous)
            previous = when
            before = len(self.trades)
            for event in group:
                orders = pending.get(event.symbol, ())
                if orders:
                    self._execute(event, orders)
                    pending[event.symbol] = [o for o in orders if o.pending]
                position = self.positions.get(event.symbol)
                if position and event.price is not None:
                    position.mark, position.marked_at = event.price, when
            if len(self.trades) != before:
                self.record(when)
        if target.date() != previous.date():
            self.record(previous)
        self.now = target
        self.record(target)

    def finish(self):
        for order in self.orders:
            if order.pending:
                order.cancelled_at = self.now
        self.ended = True
