"""Small, local-only Python libraries for dashboard integration tests."""

from research.strategies import loader


def single_interval(timeframe):
    return f"""
from research import AlphaLibrary
alphas = AlphaLibrary()
alphas.add("momentum", "momentum", "{timeframe}", 1)
alphas.add("distance", "sma_distance", "{timeframe}", 2)
alphas.add("unused", "rsi", "5m", 200)
"""


def signal_script(timeframe, overnight=True):
    return f"""
from research import StrategyLibrary
strategies = StrategyLibrary()
strategy = strategies.create("test", "Short history", "{timeframe}", allow_overnight={overnight})

@strategy.buy(alphas=["momentum", "distance"])
def enter(ctx):
    return ctx.alpha("distance") > 0

@strategy.sell(alphas=["distance"])
def exit_position(ctx):
    return ctx.alpha("distance") < 0
"""


def library(app, timeframe="1d", *, overnight=True, alphas=None, strategies=None, identifier=None):
    """Load private definitions through the real file selectors."""
    project = loader.project_root()
    assert project.name == "test-project"   # isolated by tests/conftest.py
    root = project / "private_strategies"
    for folder in ("alphas", "strategies"):
        (root / folder).mkdir(parents=True, exist_ok=True)
    (root / "alphas" / "test.py").write_text(alphas or single_interval(timeframe))
    (root / "strategies" / "test.py").write_text(strategies or signal_script(timeframe, overnight))
    app.button(key="backtest-reload-files").click().run()
    app.selectbox(key="backtest-alpha-file").set_value("private_strategies/alphas/test.py")
    app.selectbox(key="backtest-strategy-file").set_value("private_strategies/strategies/test.py").run()
    if identifier:
        app.selectbox(key="backtest-strategy").set_value(identifier).run()
    assert not app.exception
    return root
