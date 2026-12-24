"""Custom bracket hooks remain distinct from weighted portfolio factors."""

import polars as pl
import pytest

from research.strategies import BracketStrategy, UnifiedStrategy, strategy_spec


class ExampleBracket(BracketStrategy):
    name = "example_bracket"
    lookback = 2
    stop_percentage = 0.9
    win_percentage = 1.1

    @property
    def config(self):
        return {}

    def entry_signal(self, history):
        return history["close"][-1] > history["close"][-2]


def test_bracket_is_a_reproducible_strategy_with_entry_signals():
    strategy = ExampleBracket()
    assert strategy_spec(strategy) == {"name": "example_bracket", "version": "1", "config": {}}
    assert strategy.entry_signal(pl.DataFrame({"close": [1., 2.]}))
    assert strategy.short_entry_signal(pl.DataFrame({"close": [2., 1.]})) is False


def test_portfolio_weights_cannot_reference_a_bracket_hook():
    with pytest.raises(ValueError, match="factor"):
        UnifiedStrategy(mode="portfolio", factors=[dict(id="price", name="close", lookback=1)],
                        weights=[dict(factor=ExampleBracket.name, weight=1.)])


def test_bracket_subclass_requires_entry_signal():
    class MissingSignal(BracketStrategy):
        @property
        def config(self):
            return {}

    with pytest.raises(TypeError, match="entry_signal"):
        MissingSignal()
