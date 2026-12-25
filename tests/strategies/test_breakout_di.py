"""Tests proving all 3 breakout strategies use DI and uniform MultiIndex."""

import numpy as np
import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.breakout.cup_and_handle_strat import CupAndHandleStrategy
from src.strategies.breakout.triangle_breakout_strat import TriangleBreakout
from src.strategies.breakout.volume_breakout_strat import VolumeBreakoutStrategy


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        assert isinstance(tickers, list), "Strategies must pass a normalized list"
        available = self._data.index.get_level_values("ticker")
        return self._data[available.isin(tickers)].copy()


def _synthetic_multi_prices(tickers=("AAA.NS", "BBB.NS"), n_days: int = 200) -> pd.DataFrame:
    rng = np.random.default_rng(17)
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
        VolumeBreakoutStrategy,
        CupAndHandleStrategy,
        TriangleBreakout,
    ],
)
def test_breakout_str_and_list_return_identical_multiindex(strategy_cls):
    repo = _FakePriceRepo(_synthetic_multi_prices())
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo

    res_str = strat.generate_signals("AAA.NS", start_date="2024-01-01", end_date="2024-10-01")
    res_list = strat.generate_signals(["AAA.NS"], start_date="2024-01-01", end_date="2024-10-01")

    assert isinstance(res_str.index, pd.MultiIndex)
    assert list(res_str.index.names) == ["ticker", "date"]
    assert not res_str.empty
    pd.testing.assert_frame_equal(res_str, res_list)

    res_multi = strat.generate_signals(
        ["AAA.NS", "BBB.NS"], start_date="2024-01-01", end_date="2024-10-01"
    )
    assert isinstance(res_multi.index, pd.MultiIndex)
    assert set(res_multi.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}
