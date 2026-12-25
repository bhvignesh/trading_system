"""Unit tests for BuyAndHoldStrategy using a uniform MultiIndex PriceRepository."""

import pandas as pd
import pytest

from src.strategies.buy_and_hold_baseline import BuyAndHoldStrategy


class _FakePriceRepository:
    """Minimal stand-in that always returns MultiIndex(['ticker', 'date'])."""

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
        assert isinstance(tickers, list), "Strategies should always pass a normalized list"
        self.last_call = {
            "tickers": tickers,
            "lookback": lookback,
            "from_date": from_date,
            "to_date": to_date,
        }
        return self._data.copy()


def _make_prices(tickers) -> pd.DataFrame:
    rows = []
    for idx, ticker in enumerate(tickers):
        base = 100.0 * (idx + 1)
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


def test_single_string_and_single_list_return_identical_multiindex():
    repo = _FakePriceRepository(_make_prices(["AAA.NS"]))
    strat = BuyAndHoldStrategy(price_repo=repo, params={"data_lookback": 3})

    from_str = strat.generate_signals("AAA.NS")
    assert repo.last_call["tickers"] == ["AAA.NS"]

    from_list = strat.generate_signals(["AAA.NS"])
    assert repo.last_call["tickers"] == ["AAA.NS"]

    assert not hasattr(strat, "db_engine")
    assert isinstance(from_str.index, pd.MultiIndex)
    assert list(from_str.index.names) == ["ticker", "date"]
    pd.testing.assert_frame_equal(from_str, from_list)
    assert list(from_str["signal"]) == [1, 1, 1]
    assert list(from_str["signal_strength"]) == [1.0, 0.0, 0.0]


def test_multi_ticker_signals_and_latest_only():
    repo = _FakePriceRepository(_make_prices(["AAA.NS", "BBB.NS"]))
    strat = BuyAndHoldStrategy(price_repo=repo)

    result = strat.generate_signals(["AAA.NS", "BBB.NS"], latest_only=True)

    assert isinstance(result.index, pd.MultiIndex)
    assert list(result.index.names) == ["ticker", "date"]
    assert len(result) == 2
    assert repo.last_call["lookback"] == 1


def test_empty_ticker_list_skips_repo_and_returns_multiindex():
    repo = _FakePriceRepository(_make_prices(["AAA.NS"]))
    strat = BuyAndHoldStrategy(price_repo=repo)

    result = strat.generate_signals([])

    assert result.empty
    assert isinstance(result.index, pd.MultiIndex)
    assert list(result.index.names) == ["ticker", "date"]
    assert repo.last_call is None


def test_empty_prices_returns_expected_empty_multiindex():
    repo = _FakePriceRepository(pd.DataFrame())
    strat = BuyAndHoldStrategy(price_repo=repo)

    result = strat.generate_signals("EMPTY.NS")

    assert result.empty
    assert isinstance(result.index, pd.MultiIndex)
    assert "signal" in result.columns
    assert "position" in result.columns


def test_requires_price_repo_or_db_config():
    with pytest.raises(ValueError, match="Either price_repo or db_config"):
        BuyAndHoldStrategy()
