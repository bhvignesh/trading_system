"""Smoke tests proving all 4 advanced strategies use injected PriceRepository."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.advanced.enhanced_market_pressure_strat import (
    EnhancedMarketPressureStrategy,
)
from src.strategies.advanced.garchx_strat import GarchXStrategyStrategy
from src.strategies.advanced.pairs_trading_strat import PairsTradingStrategy
from src.strategies.advanced.prophet_momentum_strat import ProphetMomentumStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.mark.parametrize(
    "strategy_cls",
    [
        EnhancedMarketPressureStrategy,
        GarchXStrategyStrategy,
        ProphetMomentumStrategy,
        PairsTradingStrategy,
    ],
)
def test_advanced_strategy_uses_injected_price_repo(strategy_cls):
    repo = _StubPriceRepo()
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo
