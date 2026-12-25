# trading_system/tests/collectors/test_statements_collector.py

from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy import create_engine, text

from src.collectors.statements_collector import StatementsCollector


@patch("src.collectors.statements_collector.yf.Ticker")
def test_fetch_financial_statement(mock_yfinance):
    """Test financial statement fetching, transposition, numeric coercion, and persistence."""
    mock_stock = MagicMock()
    mock_stock.balance_sheet = pd.DataFrame(
        {
            pd.Timestamp("2024-03-31"): [1000.0, 400.0],
            pd.Timestamp("2023-03-31"): [900.0, 350.0],
        },
        index=["Total Assets", "Total Debt"],
    )
    mock_yfinance.return_value = mock_stock

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = StatementsCollector(engine)
        collector.fetch_financial_statement(
            "TEST.NS", "balance_sheet", lambda stock: stock.balance_sheet
        )

        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT ticker, total_assets, total_debt FROM balance_sheet ORDER BY date")
            ).fetchall()
        assert rows == [("TEST.NS", 900.0, 350.0), ("TEST.NS", 1000.0, 400.0)]
    finally:
        engine.dispose()
