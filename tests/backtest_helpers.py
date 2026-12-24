"""Shared fixtures for backtest coverage and shared-account execution."""

from datetime import UTC, datetime, timedelta
import polars as pl
import pytest
from data_pipeline import DataRequest
from research import Research
from research.strategies import BracketStrategy, builtin_registry


BASE = datetime(2024, 1, 2, tzinfo=UTC)


class EveryBar(BracketStrategy):
    name, lookback, config = "test_split_every_bar", 1, {}
    stop_percentage, win_percentage = 0.9, 1.1

    def entry_signal(self, history):
        return True


class Broken(EveryBar):
    name = "test_split_broken"

    def entry_signal(self, history):
        raise ValueError("strategy failed in worker")


def frame(symbol, high=10.0):
    return pl.DataFrame({
        "timestamp": [BASE + timedelta(hours=i) for i in range(4)],
        "symbol": [symbol] * 4, "open": [10.] * 4, "high": [high] * 4,
        "low": [10.] * 4, "close": [10.] * 4, "volume": [1000.] * 4,
    })


@pytest.fixture
def research(tmp_path):
    registry = builtin_registry()
    registry.register(EveryBar.name, "1", lambda config: EveryBar(), label="Every bar bracket", default_config={})
    app = Research(tmp_path / "data", tmp_path / "runs", strategies=registry)
    for symbol in ("A", "B"):
        data = frame(symbol, 12. if symbol == "A" else 10.).with_columns(
            pl.Series("timestamp", [datetime(2024, 1, day, tzinfo=UTC) for day in (2, 3, 4, 5)]),
        )
        app.pipeline.ingest_frame(DataRequest(symbol, BASE, datetime(2024, 1, 6, tzinfo=UTC), timeframe="1d"), data)
    return app


def portfolio_graph(spec, timeframe="1d", *, sizing_period=20):
    """Build the named inputs for a target-weight test."""
    from research import UnifiedStrategy
    options = spec.to_dict()
    factors = []
    weights = []
    for item in options.pop("factors"):
        name = item["name"]
        weights.append(dict(factor=name, weight=item.pop("weight"), direction=item.pop("direction")))
        factors.append(dict(item, id=name, timeframe=timeframe))
    if spec.portfolio.name == "inverse_volatility" and not any(f["id"] == "volatility" for f in factors):
        factors.append(dict(id="volatility", name="volatility", timeframe=timeframe, lookback=sizing_period))
    return UnifiedStrategy(execution_timeframe=timeframe, mode="portfolio", factors=factors, weights=weights,
                           portfolio=options)


def rising(timeframe="1d"):
    """Compare two same-feed aliases through the production rule engine."""
    from research import UnifiedStrategy
    return UnifiedStrategy(execution_timeframe=timeframe,
        factors=[dict(id="fast", name="sma", lookback=1), dict(id="slow", name="sma", lookback=2)],
        rules=[dict(name="buy", role="entry", condition=dict(op="gt", factor="fast", value="slow")),
               dict(name="sell", role="exit", condition=dict(op="lte", factor="fast", value="slow"))])
