"""Tests proving volatility strategies use DI and uniform MultiIndex output."""

import numpy as np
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


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        assert isinstance(tickers, list), "Strategies must pass a normalized list"
        available = self._data.index.get_level_values("ticker")
        return self._data[available.isin(tickers)].copy()


def _synthetic_multi_prices(tickers=("AAA.NS", "BBB.NS"), n_days: int = 160) -> pd.DataFrame:
    rng = np.random.default_rng(19)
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


FAST_VOLATILITY_STRATEGIES = [
    VolatilitySqueezeStrategy,
    BollingerBandsStrategy,
    ATRTrailingStops,
    SupertrendStrategy,
    VolatilityBreakout,
    KeltnerChannelStrategy,
]


@pytest.mark.parametrize("strategy_cls", FAST_VOLATILITY_STRATEGIES)
def test_volatility_str_and_list_return_identical_multiindex(strategy_cls):
    repo = _FakePriceRepo(_synthetic_multi_prices())
    strat = instantiate_strategy(strategy_cls, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo

    res_str = strat.generate_signals("AAA.NS", start_date="2024-01-01", end_date="2024-08-15")
    res_list = strat.generate_signals(["AAA.NS"], start_date="2024-01-01", end_date="2024-08-15")

    assert isinstance(res_str.index, pd.MultiIndex)
    assert list(res_str.index.names) == ["ticker", "date"]
    assert not res_str.empty
    pd.testing.assert_frame_equal(res_str, res_list)

    res_multi = strat.generate_signals(
        ["AAA.NS", "BBB.NS"], start_date="2024-01-01", end_date="2024-08-15"
    )
    assert isinstance(res_multi.index, pd.MultiIndex)
    assert set(res_multi.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}


def test_garch_model_uses_injected_price_repo():
    repo = _FakePriceRepo(_synthetic_multi_prices(n_days=20))
    strat = instantiate_strategy(GARCHModel, {}, price_repo=repo)
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is repo


def test_keltner_long_only_false_and_volatility_breakout_use_atr():
    repo = _FakePriceRepo(_synthetic_multi_prices(n_days=160))

    kc = instantiate_strategy(
        KeltnerChannelStrategy,
        {"long_only": False, "kc_span": 20, "atr_span": 10},
        price_repo=repo,
    )
    kc_out = kc.generate_signals(["AAA.NS", "BBB.NS"], start_date="2024-01-01", end_date="2024-08-15")
    assert not kc_out.empty
    assert list(kc_out.index.names) == ["ticker", "date"]

    vb = instantiate_strategy(
        VolatilityBreakout,
        {"use_atr": True, "atr_period": 14.0, "lookback_period": 20.0, "long_only": False},
        price_repo=repo,
    )
    vb_out = vb.generate_signals(["AAA.NS", "BBB.NS"], start_date="2024-01-01", end_date="2024-08-15")
    assert not vb_out.empty
    assert list(vb_out.index.names) == ["ticker", "date"]
