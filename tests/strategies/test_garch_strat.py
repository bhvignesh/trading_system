"""Unit tests for GARCHModel using an injected fake PriceRepository."""

import numpy as np
import pandas as pd

from src.strategies.volatility.garch_strat import GARCHModel


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data
        self.calls = []

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        self.calls.append((tickers, kwargs))
        return self._data.copy()


def _synthetic_multi_ticker_prices(n_days: int = 120) -> pd.DataFrame:
    rng = np.random.default_rng(42)
    dates = pd.bdate_range("2023-01-02", periods=n_days)
    rows = []
    for ticker, start in [("AAA.NS", 100.0), ("BBB.NS", 200.0)]:
        rets = rng.normal(0.0005, 0.015, size=n_days)
        close = start * np.cumprod(1 + rets)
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


def test_garch_model_runs_with_fake_price_repo_and_no_db():
    prices = _synthetic_multi_ticker_prices(n_days=120)
    repo = _FakePriceRepo(prices)
    model = GARCHModel(
        price_repo=repo,
        params={"window_size": 40, "min_additional_records": 10},
        n_jobs=1,
    )

    result = model.generate_signals(["AAA.NS", "BBB.NS"])

    assert not hasattr(model, "db_engine")
    # Fetched once in the main process, not once per worker
    assert len(repo.calls) == 1
    assert isinstance(result.index, pd.MultiIndex)
    assert set(result.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}
    assert "signal" in result.columns
    assert "rm_strategy_return" in result.columns
