# trading_system/tests/collectors/e2e_test.py

"""Optional live Yahoo Finance E2E test (opt-in via ``RUN_LIVE_E2E=1``)."""

import logging
import os
import time

import pandas as pd
import pytest
from sqlalchemy import inspect, text

from src.collectors.info_collector import InfoCollector
from src.collectors.price_collector import PriceCollector
from src.collectors.statements_collector import StatementsCollector
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine

logger = logging.getLogger(__name__)

TEST_TICKER = "RELIANCE.NS"


@pytest.fixture
def test_engine(tmp_path):
    """Isolated temporary SQLite engine for live E2E collector testing."""
    db_url = f"sqlite:///{tmp_path / 'test_trading_system.db'}"
    config = DatabaseConfig(url=db_url, pool_size=5)
    engine = create_db_engine(config)
    yield engine
    engine.dispose()


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_E2E") != "1",
    reason="Live Yahoo Finance E2E test; set RUN_LIVE_E2E=1 to execute.",
)
def test_end_to_end_flow(test_engine):
    """End-to-end test for NSE stock data collection."""
    # 1. Company Info Collector
    info_collector = InfoCollector(test_engine)
    info_collector.fetch_company_info(TEST_TICKER)

    with test_engine.connect() as conn:
        result = conn.execute(
            text("SELECT * FROM company_info WHERE ticker = :ticker"),
            {"ticker": TEST_TICKER},
        ).fetchone()
    assert result is not None
    logger.info("Company info test passed")

    # 2. Price Collector (initial + incremental)
    price_collector = PriceCollector(test_engine)
    price_collector.fetch_and_save(TEST_TICKER)
    time.sleep(2)
    price_collector.fetch_and_save(TEST_TICKER)

    with test_engine.connect() as conn:
        prices = pd.read_sql(
            text("SELECT * FROM daily_prices WHERE ticker = :ticker"),
            conn,
            params={"ticker": TEST_TICKER},
        )
    assert not prices.empty
    logger.info("Collected %d price records", len(prices))

    # 3. Financial Statements
    stmt_collector = StatementsCollector(test_engine)
    stmt_collector.fetch_financial_statement(
        TEST_TICKER, "balance_sheet", lambda stock: stock.balance_sheet
    )
    stmt_collector.fetch_financial_statement(
        TEST_TICKER, "income_statement", lambda stock: stock.income_stmt
    )
    stmt_collector.fetch_financial_statement(
        TEST_TICKER, "cash_flow", lambda stock: stock.cash_flow
    )

    with test_engine.connect() as conn:
        tables = inspect(conn).get_table_names()
        assert "balance_sheet" in tables, "Balance sheet table missing"
        assert "income_statement" in tables, "Income statement table missing"
        assert "cash_flow" in tables, "Cash flow table missing"

        max_prices_date = conn.execute(
            text("SELECT MAX(date) FROM daily_prices WHERE ticker = :ticker"),
            {"ticker": TEST_TICKER},
        ).scalar()
        max_info_date = conn.execute(
            text("SELECT MAX(updated_at) FROM company_info WHERE ticker = :ticker"),
            {"ticker": TEST_TICKER},
        ).scalar()

    assert max_prices_date is not None
    assert max_info_date is not None
    logger.info("Data freshness test passed")
