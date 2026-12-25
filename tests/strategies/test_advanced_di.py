"""Tests proving advanced strategies use DI and uniform MultiIndex output."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.advanced.enhanced_market_pressure_strat import (
    EnhancedMarketPressureStrategy,
)
from src.strategies.advanced.garchx_strat import GarchXStrategyStrategy
from src.strategies.advanced.pairs_trading_strat import PairsTradingStrategy
from src.strategies.advanced.prophet_momentum_strat import (
    MODEL_CACHE_DIR,
    PARAMS_CACHE_DIR,
    ProphetMomentumStrategy,
)


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        assert isinstance(tickers, list), "Strategies must pass a normalized list"
        available = self._data.index.get_level_values("ticker")
        return self._data[available.isin(tickers)].copy()


def _synthetic_multi_prices(tickers=("AAA.NS", "BBB.NS"), n_days: int = 120) -> pd.DataFrame:
    rng = np.random.default_rng(23)
    dates = pd.bdate_range("2024-01-01", periods=n_days)
    rows = []
    for idx, ticker in enumerate(tickers):
        close = (100.0 + idx * 50.0) * np.cumprod(1 + rng.normal(0.0005, 0.015, size=n_days))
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
    repo = _FakePriceRepo(_synthetic_multi_prices(n_days=20))
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo


def test_enhanced_market_pressure_str_and_list_return_identical_multiindex():
    repo = _FakePriceRepo(_synthetic_multi_prices())
    strat = instantiate_strategy(EnhancedMarketPressureStrategy, {}, price_repo=repo)

    res_str = strat.generate_signals("AAA.NS", start_date="2024-01-01", end_date="2024-06-15")
    res_list = strat.generate_signals(["AAA.NS"], start_date="2024-01-01", end_date="2024-06-15")

    assert isinstance(res_str.index, pd.MultiIndex)
    assert list(res_str.index.names) == ["ticker", "date"]
    assert not res_str.empty
    pd.testing.assert_frame_equal(res_str, res_list)

    res_multi = strat.generate_signals(
        ["AAA.NS", "BBB.NS"], start_date="2024-01-01", end_date="2024-06-15"
    )
    assert isinstance(res_multi.index, pd.MultiIndex)
    assert set(res_multi.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}


def test_garchx_and_prophet_empty_ticker_list_returns_multiindex():
    repo = _FakePriceRepo(_synthetic_multi_prices(n_days=10))
    for cls in (GarchXStrategyStrategy, ProphetMomentumStrategy):
        strat = instantiate_strategy(cls, {}, price_repo=repo)
        res = strat.generate_signals([])
        assert res.empty
        assert isinstance(res.index, pd.MultiIndex)
        assert list(res.index.names) == ["ticker", "date"]


def test_model_and_params_directories_anchored_at_repo_root():
    repo_root = Path(__file__).resolve().parents[2]
    repo = _FakePriceRepo(_synthetic_multi_prices(n_days=10))
    garchx = instantiate_strategy(GarchXStrategyStrategy, {}, price_repo=repo)

    assert Path(garchx.model_base_folder) == repo_root / "models" / "garchx"
    assert Path(MODEL_CACHE_DIR) == repo_root / "models" / "prophet_momentum"
    assert Path(PARAMS_CACHE_DIR) == repo_root / "params_cache" / "prophet_momentum"
