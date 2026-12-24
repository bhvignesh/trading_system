"""Tests verifying all 7 momentum strategies use DI and uniform MultiIndex output."""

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
    """Returns MultiIndex(['ticker', 'date']) filtered to the requested tickers."""

    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data
        self.call_count = 0

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        assert isinstance(tickers, list), "Strategies must pass a normalized list"
        self.call_count += 1
        available = self._data.index.get_level_values("ticker")
        return self._data[available.isin(tickers)].copy()


def _synthetic_multi_prices(tickers=("AAA.NS", "BBB.NS"), n_days: int = 160) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2024-01-01", periods=n_days)
    rows = []
    for idx, ticker in enumerate(tickers):
        close = (100.0 + idx * 50.0) * np.cumprod(
            1 + rng.normal(0.001, 0.012, size=n_days)
        )
        for dt, c in zip(dates, close):
            rows.append(
                {
                    "ticker": ticker,
                    "date": dt,
                    "open": c * 0.995,
                    "high": c * 1.01,
                    "low": c * 0.99,
                    "close": c,
                    "volume": 10000,
                }
            )
    return pd.DataFrame(rows).set_index(["ticker", "date"]).sort_index()


ALL_MOMENTUM_STRATEGIES = [
    (SMAStrategy, {"short_window": 10, "long_window": 20}),
    (MACDStrategy, {}),
    # Shrink Coppock strength window so 160 synthetic days produce real signals
    (CoppockCurveStrategy, {"roc1_months": 1, "roc2_months": 1, "wma_lookback": 1, "strength_window": 20}),
    (RVIStrategy, {}),
    (AwesomeOscillatorStrategy, {}),
    (TSIStrategy, {}),
    (KSTStrategy, {}),
]


@pytest.mark.parametrize("strategy_cls,params", ALL_MOMENTUM_STRATEGIES)
def test_momentum_strategy_str_and_list_return_identical_multiindex(strategy_cls, params):
    repo = _FakePriceRepo(_synthetic_multi_prices())
    strat = instantiate_strategy(strategy_cls, params, price_repo=repo)

    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo

    res_str = strat.generate_signals("AAA.NS", start_date="2024-03-01", end_date="2024-08-01")
    res_list = strat.generate_signals(["AAA.NS"], start_date="2024-03-01", end_date="2024-08-01")

    assert isinstance(res_str.index, pd.MultiIndex)
    assert list(res_str.index.names) == ["ticker", "date"]
    assert not res_str.empty
    pd.testing.assert_frame_equal(res_str, res_list)

    res_multi = strat.generate_signals(
        ["AAA.NS", "BBB.NS"], start_date="2024-03-01", end_date="2024-08-01"
    )
    assert isinstance(res_multi.index, pd.MultiIndex)
    assert set(res_multi.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}


def test_sma_strategy_generates_signals_without_database():
    repo = _FakePriceRepo(_synthetic_multi_prices(("AAA.NS",), n_days=120))
    strat = instantiate_strategy(
        SMAStrategy,
        {"short_window": 10, "long_window": 20},
        price_repo=repo,
    )

    result = strat.generate_signals(
        "AAA.NS", start_date="2024-03-01", end_date="2024-06-01"
    )
    assert repo.call_count == 1
    assert isinstance(result.index, pd.MultiIndex)
    assert not result.empty
    assert "signal" in result.columns
