# trading_system/tests/collectors/test_price_collector.py

from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy import create_engine, text

from src.collectors.price_collector import PriceCollector


def _sample_history() -> pd.DataFrame:
    dates = pd.DatetimeIndex(
        ["2025-01-02 00:00:00+05:30", "2025-01-03 00:00:00+05:30"],
        name="Date",
    )
    return pd.DataFrame(
        {
            "Open": [100.0, 102.0],
            "High": [105.0, 106.0],
            "Low": [99.0, 101.0],
            "Close": [103.0, 104.0],
            "Volume": [1000, 1200],
        },
        index=dates,
    )


@patch("src.collectors.price_collector.yf.Ticker")
def test_fetch_and_save(mock_yfinance):
    """Test initial price data collection and SQLite persistence."""
    mock_stock = MagicMock()
    mock_stock.history.return_value = _sample_history()
    mock_yfinance.return_value = mock_stock

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        collector.fetch_and_save("TEST.NS")

        with engine.connect() as conn:
            count = conn.execute(
                text("SELECT COUNT(*) FROM daily_prices WHERE ticker = 'TEST.NS'")
            ).scalar()
        assert count == 2
    finally:
        engine.dispose()


@patch("src.collectors.price_collector.yf.Ticker")
def test_refresh_data(mock_yfinance):
    """Test full refresh replaces existing rows without network calls."""
    mock_stock = MagicMock()
    mock_stock.history.return_value = _sample_history()
    mock_yfinance.return_value = mock_stock

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        collector.fetch_and_save("TEST.NS")
        collector.refresh_data("TEST.NS")

        with engine.connect() as conn:
            count = conn.execute(
                text("SELECT COUNT(*) FROM daily_prices WHERE ticker = 'TEST.NS'")
            ).scalar()
        assert count == 2
    finally:
        engine.dispose()
