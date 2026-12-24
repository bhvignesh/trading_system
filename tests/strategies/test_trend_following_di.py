"""Smoke tests proving all 6 trend_following strategies use injected PriceRepository."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.trend_following.adx_strat import ADXStrategy
from src.strategies.trend_following.aroon_strat import AroonStrategy
from src.strategies.trend_following.choppiness_index import ChoppinessIndexStrategy
from src.strategies.trend_following.donchian_channel_strat import DonchianChannelStrategy
from src.strategies.trend_following.ichimoku_cloud_strat import IchimokuCloudStrategy
from src.strategies.trend_following.parabolic_sar_strat import ParabolicSARStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.mark.parametrize(
    "strategy_cls",
    [
        DonchianChannelStrategy,
        AroonStrategy,
        ParabolicSARStrategy,
        ChoppinessIndexStrategy,
        ADXStrategy,
        IchimokuCloudStrategy,
    ],
)
def test_trend_following_strategy_uses_injected_price_repo(strategy_cls):
    repo = _StubPriceRepo()
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo
