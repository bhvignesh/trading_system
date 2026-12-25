# trading_system/tests/collectors/test_info_collector.py

import json
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, text

from src.collectors.info_collector import InfoCollector


@patch("src.collectors.info_collector.yf.Ticker")
def test_fetch_company_info(mock_yfinance):
    """Test company info collection, JSON serialization of nested values, and DB save."""
    mock_stock = MagicMock()
    mock_stock.info = {
        "sector": "Industrials",
        "nested": {"subkey": "subvalue"},
        "marketCap": 1000000,
    }
    mock_yfinance.return_value = mock_stock

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = InfoCollector(engine)
        collector.fetch_company_info("TEST.NS")

        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT ticker, sector, nested FROM company_info WHERE ticker = 'TEST.NS'")
            ).fetchone()
        assert row is not None
        assert row[0] == "TEST.NS"
        assert row[1] == "Industrials"
        assert json.loads(row[2]) == {"subkey": "subvalue"}
    finally:
        engine.dispose()
