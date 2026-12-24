"""Smoke tests proving all 7 momentum strategies plug into PriceRepository via factory."""

import numpy as np
import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.momentum.awesome_oscillator_strat import AwesomeOscillatorStrategy
from src.strategies.momentum.coppock_curve_strat import CoppockCurveStrategy
from src.strategies.momentum.know_sure_thing_strat import KSTStrategy
from src.strategies.momentum.macd_strat import MACDStrategy
from src.strategies.momentum.relative_vigor_index_strat import RVIStrategy
from src.strategies.momentum.sma_crossover_strat import SMAStrategy
from src.strategies.momentum.true_strength_index_strat import TSIStrategy


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data
        self.call_count = 0

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        self.call_count += 1
        return self._data.copy()


def _synthetic_single_prices(n_days: int = 120) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2024-01-01", periods=n_days)
    close = 100.0 * np.cumprod(1 + rng.normal(0.001, 0.01, size=n_days))
    return pd.DataFrame(
        {
            "open": close * 0.995,
            "high": close * 1.01,
            "low": close * 0.99,
            "close": close,
            "volume": 10000,
        },
        index=pd.DatetimeIndex(dates, name="date"),
    )


ALL_MOMENTUM_STRATEGIES = [
    SMAStrategy,
    MACDStrategy,
    CoppockCurveStrategy,
    RVIStrategy,
    AwesomeOscillatorStrategy,
    TSIStrategy,
    KSTStrategy,
]


@pytest.mark.parametrize("strategy_cls", ALL_MOMENTUM_STRATEGIES)
def test_momentum_strategy_uses_injected_price_repo_via_factory(strategy_cls):
    repo = _FakePriceRepo(_synthetic_single_prices())
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)

    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo


def test_sma_strategy_generates_signals_without_database():
    repo = _FakePriceRepo(_synthetic_single_prices(120))
    strat = instantiate_strategy(
        SMAStrategy,
        {"short_window": 10, "long_window": 20},
        price_repo=repo,
    )

    result = strat.generate_signals(
        "AAA.NS", start_date="2024-03-01", end_date="2024-06-01"
    )
    assert repo.call_count == 1
    assert not result.empty
    assert "signal" in result.columns
