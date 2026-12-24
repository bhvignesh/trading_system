"""Smoke tests proving all 3 breakout strategies use injected PriceRepository."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.breakout.cup_and_handle_strat import CupAndHandleStrategy
from src.strategies.breakout.triangle_breakout_strat import TriangleBreakout
from src.strategies.breakout.volume_breakout_strat import VolumeBreakoutStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.mark.parametrize(
    "strategy_cls",
    [
        VolumeBreakoutStrategy,
        CupAndHandleStrategy,
        TriangleBreakout,
    ],
)
def test_breakout_strategy_uses_injected_price_repo(strategy_cls):
    repo = _StubPriceRepo()
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo
