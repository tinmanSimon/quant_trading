"""Standard keeps the complete ordered ledger, omitting only rejected evidence."""

from datetime import timedelta
from decimal import Decimal
import json
from types import SimpleNamespace

import numpy as np
import polars as pl
import pyarrow.parquet as pq
import pytest

from data_pipeline import DataRequest
from research import Instrument, Research, ResearchError, UnifiedStrategy
from research.backtesting import ExecutionSettings, run_portfolio_backtest, streaming
from research.backtesting.signal_schedule import _Rows
from research.instruments import ExpectedBar, expected_bars
from test_mtf_portfolio import MONDAY, STEP, bars, signals, simulate
from test_report_modes import compare_reports


@pytest.mark.parametrize("limit", [1, 3, 10])
@pytest.mark.parametrize("engine", ["python", "auto"])
def test_capacity_uses_only_open_and_respects_physical_row_limit(tmp_path, monkeypatch, limit, engine):
    stamps = [MONDAY + i * STEP for i in range(5)]
    decisions = {s: signals(buy=[0, 1, 2, 3]) for s in "HGFEDCBA"}
    opts = dict(stamps=stamps, allocation_mode="holding_slots", initial_available_holdings=1,
                settings=ExecutionSettings(initial_cash=Decimal("1000.000"), fractional_shares=True))
    expected = simulate(decisions, report_mode="standard", execution_engine="python", **opts)
    touched = set()
    get = _Rows.__getitem__

    def trace(self, index):
        touched.add(self.frame["symbol"][0])
        return get(self, index)

    monkeypatch.setattr(_Rows, "__getitem__", trace)
    monkeypatch.setattr(streaming, "_GROUP_ROWS", limit)
    diagnostics = {}
    with streaming.stream_tables(tmp_path, 0):
        actual = simulate(decisions, report_mode="standard", execution_engine=engine,
                          engine_diagnostics=diagnostics, **opts)
    # Native execution uses array views even for the held ticker.
    assert touched == (set() if diagnostics["execution_engine_used"] == "native" else {"A"})
    assert expected.metrics == actual.metrics
    assert actual.metrics["rejected_order_count"] == 28
    path = tmp_path / "0-orders.parquet"
    assert pl.read_parquet(path).equals(expected.orders)
    with pq.ParquetFile(path) as reader:
        assert reader.metadata.num_rows == 29
        assert all(reader.metadata.row_group(i).num_rows <= limit for i in range(reader.num_row_groups))


def test_live_callback_receives_same_prices_after_capacity_rejections():
    stamps = [MONDAY + i * STEP for i in range(5)]
    clock = tuple(ExpectedBar(t, t, t + STEP) for t in stamps)
    frames = {s: bars(stamps, s, prices=[10.0 + i + t for t in range(5)])
              for i, s in enumerate("ABC")}
    strategy = UnifiedStrategy(execution_timeframe="15m", factors=[],
                               rules=[dict(name="buy", role="entry", condition=dict(op="always"))])

    def run(mode):
        seen = []

        def decide(closed, opened, positions, prices, cash, equity):
            seen.append(dict(prices))
            return {s: SimpleNamespace(buy=True, short=False, exit_reason=None, explain=lambda: "{}")
                    for s in frames}

        result = run_portfolio_backtest(frames, strategy, start=stamps[1], end=clock[-1].close,
                                        bar_times=dict.fromkeys(frames, clock), signals=SimpleNamespace(decide=decide),
                                        report_mode=mode, allocation_mode="holding_slots", initial_available_holdings=1)
        return result, seen

    full, expected = run("full")
    standard, actual = run("standard")
    assert actual == expected and actual[1]["C"] == Decimal("13.0")
    compare_reports(full, standard, "standard")


def test_compact_orders_still_verify_the_written_prices(tmp_path, monkeypatch):
    original = streaming.OrderLedger._verify

    def corrupt(self):
        table = pl.read_parquet(self.path)
        assert "no_available_holdings" in table["reason"]
        table.with_columns(pl.when(pl.col("status") == "rejected").then(pl.col("price") + 1)
                           .otherwise(pl.col("price")).alias("price")).write_parquet(self.path)
        original(self)

    monkeypatch.setattr(streaming.OrderLedger, "_verify", corrupt)
    with streaming.stream_tables(tmp_path, 0), pytest.raises(ResearchError, match="orders changed"):
        simulate({s: signals(buy=[0]) for s in "ABC"}, report_mode="standard",
                 allocation_mode="holding_slots", initial_available_holdings=1)


@pytest.mark.parametrize("timeframe,fractional", [("15m", True), ("1d", False)])
def test_capacity_after_retried_exit_uses_current_open_and_prior_close(timeframe, fractional):
    if timeframe == "1d":
        clock = tuple(ExpectedBar(t.replace(hour=0, minute=0), t, t + timedelta(hours=6.5))
                      for t in (MONDAY + timedelta(days=i) for i in range(5)))
    else:
        clock = tuple(ExpectedBar(t, t, t + STEP) for t in (MONDAY + STEP * i for i in range(5)))
    labels = [bar.timestamp for bar in clock]
    # Z's first exit is rejected. At the retry A has no volume, so B gets
    # the freed slot. C and D are capacity rejections even when D has no
    # volume. A late start gives D different local bar indices.
    frames = {
        "Z": bars(labels, "Z", prices=[30.0, 30.1, 30.2, 30.3, 30.4], volume=[1, 1, 0, 1, 1]),
        "D": bars(labels[1:], "D", prices=[7.0, 12.0, 1e17, 15.0], volume=[1, 1, 0, 1]),
        "C": bars(labels, "C", prices=[1.0, 2.0, 3.0, 1.234567890123456e-8, 4.0]),
        "B": bars(labels, "B", prices=[10.0, 11.0, 12.0, 13.0, 13.5]),
        "A": bars(labels, "A", volume=[1, 1, 1, 0, 1]),
    }
    decisions = dict(Z=signals(buy=[0, 2], sell=[1]), D=signals(4, short=[0, 1, 2]),
                     C=signals(buy=[1, 2, 3]), B=signals(short=[1, 2, 3]), A=signals(buy=[1, 2, 3]))
    strategy = UnifiedStrategy(execution_timeframe=timeframe, enable_shorts=True, trailing_stop=.25,
                               factors=[], rules=[dict(name="buy", role="entry", condition=dict(op="always"))])
    opts = dict(start=labels[1], end=clock[-1].close, signals=decisions,
                bar_times={s: clock[-frame.height:] for s, frame in frames.items()},
                effective_starts={"D": labels[2]},
                entry_readiness={s: np.ones(f.height, dtype=bool) for s, f in frames.items()},
                allocation_mode="holding_slots", initial_available_holdings=1,
                settings=ExecutionSettings(initial_cash=Decimal("1000.00"), fractional_shares=fractional,
                                           commission_fixed=Decimal("0.03"), slippage_bps=5))
    full = run_portfolio_backtest(frames, strategy, **opts)
    standard = run_portfolio_backtest(frames, strategy, report_mode="standard", **opts)
    compare_reports(full, standard, "standard")
    retry = standard.orders.filter(pl.col("timestamp") == clock[3].open)
    assert retry.select("symbol", "side", "reason").rows() == [
        ("Z", "sell", ""), ("A", "buy", "no_reported_volume"),
        ("B", "sell", "affordability_limit" if fractional else ""),
        ("C", "buy", "no_available_holdings"), ("D", "sell", "no_available_holdings"),
    ]
    assert json.loads(retry["signal_evidence"][0]) == {"bar": 1}
    assert retry["decision_timestamp"][0] == clock[1].close
    rejected = retry.tail(2)
    assert rejected["price_exact"].to_list() == ["1.234567890123456E-8", "1E+17"]
    assert rejected["cash_exact"].to_list() == [retry["cash_exact"][2]] * 2
    assert rejected["decision_bar_timestamp"].to_list() == [labels[2]] * 2
    assert rejected["decision_timestamp"].to_list() == [clock[2].close] * 2
    assert rejected["bar_timestamp"].to_list() == [labels[3]] * 2
    assert rejected["stop_price_exact"].null_count() == rejected.height


def test_saved_standard_preserves_mixed_rows_across_ledger_flushes(tmp_path):
    app = Research(tmp_path / "data", tmp_path / "runs")
    start = MONDAY.replace(hour=0, minute=0)
    end = start + timedelta(days=28)
    first = start - timedelta(days=3)
    labels = [b.timestamp for b in expected_bars(Instrument("A"), start=first, end=end, timeframe="15m")]
    tickers = list("MLKJIHGFEDCBA")
    for i, symbol in enumerate(tickers):
        if symbol == "M":
            prices = [1e17 if j % 2 else 1.234567890123456e-8 for j in range(len(labels))]
        else:
            prices = [10.01 + i + j / 1000 for j in range(len(labels))]
        volume = [0 if symbol == "A" and j % 9 == 0 else 100 for j in range(len(labels))]
        frame = bars(labels, symbol, prices=prices, volume=volume)
        app.pipeline.ingest_frame(DataRequest(symbol, first, end, timeframe="15m"), frame)
    # Alternating entry and exit on every available open interleaves compact
    # rejection rows with fills carrying evidence and changing cash balances.
    strategy = UnifiedStrategy(execution_timeframe="15m", enable_shorts=True,
                               factors=[dict(id="p", name="close")], rules=[
        dict(name="buy", role="entry", condition=dict(op="gt", factor="p", value=15)),
        dict(name="short", role="short_entry", condition=dict(op="lte", factor="p", value=15)),
        dict(name="sell", role="exit", condition=dict(op="always")),
    ])
    opts = dict(tickers=tickers, strategies=[strategy], start=start, end=end,
                settings=ExecutionSettings(fractional_shares=True, commission_fixed=.01), trade_valid_stretches=True,
                allocation_mode="holding_slots", initial_available_holdings=1)
    full = app.backtest(**opts).results[0]
    saved = app.backtest(**opts, report_mode="standard")
    standard = app.load_run(saved.run_id).results[0]
    assert standard.metrics["rejected_order_count"] > 4096
    assert standard.trades.height > 100
    compare_reports(full, standard, "standard")
    actual, expected = standard.orders, full.orders
    assert set(actual.filter(pl.col("status") == "rejected")["side"]) == {"buy", "sell"}
    assert set(actual.filter(pl.col("symbol") == "M")["price_exact"]) == {"1.234567890123456E-8", "1E+17"}
    assert "no_reported_volume" in actual["reason"]
    for name in ("price", "cash", "requested_quantity", "quantity", "fees"):
        assert actual[name].to_numpy().tobytes() == expected[name].to_numpy().tobytes()
