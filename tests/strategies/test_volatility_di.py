"""Smoke tests proving all volatility strategies use injected PriceRepository."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.volatility.atr_trailing_stops_strat import ATRTrailingStops
from src.strategies.volatility.bollinger_bands_strat import BollingerBandsStrategy
from src.strategies.volatility.garch_strat import GARCHModel
from src.strategies.volatility.keltner_channel_strat import KeltnerChannelStrategy
from src.strategies.volatility.supertrend_strat import SupertrendStrategy
from src.strategies.volatility.volatility_breakout_strat import VolatilityBreakout
from src.strategies.volatility.volatility_squeeze_strat import VolatilitySqueezeStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.mark.parametrize(
    "strategy_cls",
    [
        VolatilitySqueezeStrategy,
        BollingerBandsStrategy,
        ATRTrailingStops,
        SupertrendStrategy,
        VolatilityBreakout,
        KeltnerChannelStrategy,
        GARCHModel,
    ],
)
def test_volatility_strategy_uses_injected_price_repo(strategy_cls):
    repo = _StubPriceRepo()
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo
