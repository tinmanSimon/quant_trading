"""A strategy's private entry_policy attribute must not opt it in to file policies."""

from unittest.mock import patch

from backtest_helpers import EveryBar
from dashboard.components import strategy_controls
from research import UnifiedStrategy
from test_entry_management import _market


class LegacyBracket(EveryBar):
    entry_policy = "private"


class LegacySignals(UnifiedStrategy):
    entry_policy = "private"

    def __init__(self):
        super().__init__(execution_timeframe="15m", factors=[], rules=[
            dict(name="buy", role="entry", condition=dict(op="always"))])


def test_private_entry_policy_keeps_ticker_order_and_preview(tmp_path):
    app, options = _market(tmp_path, {"B": [10, 10], "A": [10, 10]})
    bracket, signals = LegacyBracket(), LegacySignals()
    run = app.backtest(**options, timeframe="15m", strategies=[bracket, signals], workers=1,
                       allocation_mode="holding_slots", initial_available_holdings=1)
    for result in run.results:
        assert result.trades["symbol"].to_list() == ["A"]
        assert result.metadata["simultaneous_entry_priority"] == "ticker_ascending"
        assert "entry_summary" not in result.metadata

    selections = [(s, {"15m": 1}, "signals", s) for s in (bracket, signals)]
    with patch.object(strategy_controls, "st"), patch.object(strategy_controls, "_preview") as preview:
        strategy_controls._signal_summary(signals)
        strategy_controls._batch_summary(selections, "15m")
        assert all("Entry policy" not in row for row in preview.call_args.args[1])
