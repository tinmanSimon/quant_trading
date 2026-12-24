"""Trailing stop validation, strategy identity and dashboard previews."""

from unittest.mock import Mock

import pytest

from dashboard.components.decision_audit import order_evidence
from dashboard_files import library, signal_script
from research.strategies import StrategyTemplate, UnifiedStrategy, builtin_registry, load_strategy, strategy_spec
from test_dashboard_strategy_batch import _open
from test_mtf_portfolio import signals, simulate


@pytest.mark.parametrize("fraction", [0, -0.01, 1, 1.01, True, "0.05", float("nan"), float("inf")])
def test_trailing_stop_requires_a_finite_fraction(fraction):
    with pytest.raises(ValueError, match="trailing_stop"):
        UnifiedStrategy(trailing_stop=fraction)


def test_trailing_stop_is_optional_and_only_available_to_signal_strategies():
    with pytest.raises(ValueError, match="Portfolio mode"):
        UnifiedStrategy(mode="portfolio", trailing_stop=0.05)
    original = strategy_spec(UnifiedStrategy())
    assert "trailing_stop" not in original["config"]
    assert load_strategy(original).trailing_stop is None
    assert strategy_spec(UnifiedStrategy(trailing_stop=None)) == original


def test_trailing_stop_round_trip_preserves_other_position_settings():
    strategy = UnifiedStrategy(trailing_stop=0.05, stop_loss=0.03, take_profit=0.15, enable_shorts=True)
    spec = strategy_spec(strategy)
    assert spec["config"]["trailing_stop"] == 0.05
    restored = load_strategy(spec)
    assert (restored.stop_loss, restored.trailing_stop, restored.take_profit) == (0.03, 0.05, 0.15)
    assert strategy_spec(restored) == spec


def test_file_preview_and_comparison_show_each_trailing_stop(tmp_path):
    app = _open(tmp_path)
    library(app, strategies=signal_script("1d") + """
strategy.position_management(trailing_stop=0.05, stop_loss=0.03)
plain = strategies.create("plain", "No trailing stop", "1d")
@plain.buy()
def enter_plain(ctx):
    return True
""")
    selected = app.session_state["selection"][0]
    assert selected.config["worker"]["config"]["trailing_stop"] == 0.05
    assert selected.fresh().worker.trailing_stop == 0.05
    assert any("Trailing stop 5.00%" in c.value for c in app.caption)
    assert any("tighter of the fixed and trailing stops" in c.value for c in app.caption)
    app.checkbox(key="backtest-compare-strategies").check().run()
    assert not app.exception and not app.error
    table = next(t.value for t in app.dataframe if "Trailing stop" in t.value.columns)
    assert table["Trailing stop"].tolist() == ["5.00%", "Off"]


def test_registered_preview_uses_the_compiled_template_settings(tmp_path):
    class Preset(StrategyTemplate):
        name, lookback, config = "preset", 1, {}

        def build(self, timeframe):
            return UnifiedStrategy(execution_timeframe=timeframe, trailing_stop=0.075, enable_shorts=True)

    registry = builtin_registry()
    registry.register(Preset.name, "1", lambda config: Preset())
    app = _open(tmp_path, registry)
    app.radio(key="backtest-strategy-source").set_value("registered").run()
    assert not app.exception and not app.error
    assert any("Trailing stop 7.50%" in c.value for c in app.caption)
    assert any("highs for longs and lows for shorts" in c.value for c in app.caption)


def test_order_audit_distinguishes_active_stop_from_gap_fill():
    decision = signals(buy=[0])
    decision.explain = lambda i: '{"buy":{"role":"entry","passed":true}}'
    result = simulate({"A": decision}, values=dict(high=[100, 110, 100, 100, 100]),
                      options=dict(trailing_stop=0.05))
    ui = Mock()
    ui.number_input.return_value = 2
    order_evidence(ui, result.orders, key="test")
    assert result.orders["price"][1] == 100
    assert any("Trailing stop 104.5" in call.args[0] and "original entry signal" in call.args[0]
               for call in ui.caption.call_args_list)
