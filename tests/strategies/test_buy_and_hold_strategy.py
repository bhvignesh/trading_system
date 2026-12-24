"""Unit tests for BuyAndHoldStrategy using a fake PriceRepository.

Notice there is NO SQLite database, NO DatabaseConfig, and NO engine cleanup
needed here — this is the testing payoff of Dependency Injection.
"""

import pandas as pd
import pytest

from src.strategies.buy_and_hold_baseline import BuyAndHoldStrategy


class _FakePriceRepository:
    """Minimal stand-in implementing the PriceRepository method we use."""

    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data
        self.last_call = None

    def get_historical_prices(
        self,
        tickers,
        lookback=None,
        data_source="yfinance",
        from_date=None,
        to_date=None,
        columns=None,
    ) -> pd.DataFrame:
        self.last_call = {
            "tickers": tickers,
            "lookback": lookback,
            "from_date": from_date,
            "to_date": to_date,
        }
        return self._data.copy()


def _make_single_ticker_prices() -> pd.DataFrame:
    dates = pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"])
    return pd.DataFrame(
        {
            "open": [100.0, 102.0, 104.0],
            "high": [103.0, 105.0, 106.0],
            "low": [99.0, 101.0, 103.0],
            "close": [102.0, 104.0, 105.0],
            "volume": [1000, 1100, 1200],
        },
        index=pd.DatetimeIndex(dates, name="date"),
    )


def _make_multi_ticker_prices() -> pd.DataFrame:
    rows = []
    for ticker, base in [("AAA.NS", 100.0), ("BBB.NS", 200.0)]:
        for offset, date_str in enumerate(["2024-01-01", "2024-01-02", "2024-01-03"]):
            rows.append(
                {
                    "ticker": ticker,
                    "date": pd.Timestamp(date_str),
                    "open": base + offset,
                    "high": base + offset + 2,
                    "low": base + offset - 1,
                    "close": base + offset + 1,
                    "volume": 1000 + offset * 100,
                }
            )
    return pd.DataFrame(rows).set_index(["ticker", "date"]).sort_index()


def test_single_ticker_signals_without_database():
    repo = _FakePriceRepository(_make_single_ticker_prices())
    strat = BuyAndHoldStrategy(price_repo=repo, params={"data_lookback": 3})

    result = strat.generate_signals("AAA.NS")

    assert not hasattr(strat, "db_engine")
    assert repo.last_call["tickers"] == "AAA.NS"
    assert repo.last_call["lookback"] == 3
    assert list(result["signal"]) == [1, 1, 1]
    assert list(result["signal_strength"]) == [1.0, 0.0, 0.0]
    assert "position" in result.columns
    assert "cumulative_return" in result.columns


def test_multi_ticker_signals_and_latest_only():
    repo = _FakePriceRepository(_make_multi_ticker_prices())
    strat = BuyAndHoldStrategy(price_repo=repo)

    result = strat.generate_signals(["AAA.NS", "BBB.NS"], latest_only=True)

    assert isinstance(result.index, pd.MultiIndex)
    assert len(result) == 2  # One final row per ticker
    assert repo.last_call["lookback"] == 1


def test_empty_prices_returns_expected_empty_columns():
    repo = _FakePriceRepository(pd.DataFrame())
    strat = BuyAndHoldStrategy(price_repo=repo)

    result = strat.generate_signals("EMPTY.NS")

    assert result.empty
    assert "signal" in result.columns
    assert "position" in result.columns


def test_requires_price_repo_or_db_config():
    with pytest.raises(ValueError, match="Either price_repo or db_config"):
        BuyAndHoldStrategy()
