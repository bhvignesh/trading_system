"""Smoke tests proving all 5 mean_reversion strategies use injected PriceRepository."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.mean_reversion.cci_oscillator_strat import CCIStrategy
from src.strategies.mean_reversion.disparity_index_strat import DisparityIndexStrategy
from src.strategies.mean_reversion.relative_strength_index_strat import RSIStrategy
from src.strategies.mean_reversion.stochastic_oscillator_strat import StochasticStrategy
from src.strategies.mean_reversion.williams_percent_r_strat import WilliamsRStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.mark.parametrize(
    "strategy_cls",
    [
        DisparityIndexStrategy,
        WilliamsRStrategy,
        StochasticStrategy,
        RSIStrategy,
        CCIStrategy,
    ],
)
def test_mean_reversion_strategy_uses_injected_price_repo(strategy_cls):
    repo = _StubPriceRepo()
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo
