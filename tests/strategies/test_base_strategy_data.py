"""Characterization tests for BaseStrategy's data-access, caching, and signal logic.

These tests lock down current behavior against a temporary SQLite database
before we extract src/data/ modules out of BaseStrategy.
"""

from datetime import datetime, timedelta

import pandas as pd
import pytest
from sqlalchemy import text

from src.database.config import DatabaseConfig
from src.strategies.base_strat import BaseStrategy, DataRetrievalError


class _DummyStrategy(BaseStrategy):
    """Minimal concrete subclass so we can instantiate BaseStrategy in tests."""

    def generate_signals(
        self,
        ticker,
        start_date=None,
        end_date=None,
        initial_position=0,
        latest_only=False,
    ) -> pd.DataFrame:
        return pd.DataFrame()


@pytest.fixture
def strategy(tmp_path):
    """Create a _DummyStrategy backed by a fresh, seeded temporary SQLite DB."""
    db_file = tmp_path / "test_trading.db"
    db_config = DatabaseConfig(url=f"sqlite:///{db_file}")
    strat = _DummyStrategy(db_config=db_config)

    with strat.db_engine.connect() as conn:
        conn.execute(text("""
            CREATE TABLE daily_prices (
                ticker TEXT,
                date TEXT,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                volume INTEGER,
                data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE company_info (
                ticker TEXT,
                sector TEXT,
                pe_ratio REAL,
                data_source TEXT,
                updated_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE balance_sheet (
                ticker TEXT,
                date TEXT,
                total_assets REAL,
                data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE income_statement (
                ticker TEXT,
                date TEXT,
                revenue REAL,
                data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE cash_flow (
                ticker TEXT,
                date TEXT,
                operating_cf REAL,
                data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL,
                date TEXT NOT NULL,
                strategy_name TEXT NOT NULL,
                signal INTEGER,
                signal_strength REAL,
                confidence REAL,
                metadata TEXT,
                created_at TEXT,
                UNIQUE(ticker, date, strategy_name)
            )
        """))

        # Seed daily prices for two tickers across 5 days
        base_prices = [
            ("AAA.NS", "2024-01-01", 100, 105, 99, 102, 1000, "yfinance"),
            ("AAA.NS", "2024-01-02", 102, 106, 101, 104, 1100, "yfinance"),
            ("AAA.NS", "2024-01-03", 104, 108, 103, 107, 1200, "yfinance"),
            ("AAA.NS", "2024-01-04", 107, 109, 105, 106, 1300, "yfinance"),
            ("AAA.NS", "2024-01-05", 106, 110, 105, 109, 1400, "yfinance"),
            ("BBB.NS", "2024-01-01", 200, 205, 198, 202, 2000, "yfinance"),
            ("BBB.NS", "2024-01-02", 202, 206, 200, 204, 2100, "yfinance"),
            ("BBB.NS", "2024-01-03", 204, 209, 203, 208, 2200, "yfinance"),
            ("BBB.NS", "2024-01-04", 208, 212, 207, 210, 2300, "yfinance"),
            ("BBB.NS", "2024-01-05", 210, 215, 209, 214, 2400, "yfinance"),
        ]
        conn.execute(
            text("""
                INSERT INTO daily_prices
                (ticker, date, open, high, low, close, volume, data_source)
                VALUES (:t, :d, :o, :h, :l, :c, :v, :s)
            """),
            [
                {"t": t, "d": d, "o": o, "h": h, "l": l, "c": c, "v": v, "s": s}
                for t, d, o, h, l, c, v, s in base_prices
            ],
        )

        # Seed company info with two snapshots per ticker (to verify latest wins)
        conn.execute(
            text("""
                INSERT INTO company_info (ticker, sector, pe_ratio, data_source, updated_at)
                VALUES (:t, :sec, :pe, :src, :upd)
            """),
            [
                {"t": "AAA.NS", "sec": "Tech", "pe": 20.0, "src": "yfinance", "upd": "2024-01-01 10:00:00"},
                {"t": "AAA.NS", "sec": "Tech", "pe": 25.5, "src": "yfinance", "upd": "2024-02-01 10:00:00"},
                {"t": "BBB.NS", "sec": "Finance", "pe": 12.0, "src": "yfinance", "upd": "2024-01-15 10:00:00"},
                {"t": "BBB.NS", "sec": "Finance", "pe": 14.0, "src": "yfinance", "upd": "2024-03-01 10:00:00"},
            ],
        )

        # Seed financial statements
        conn.execute(
            text("""
                INSERT INTO balance_sheet (ticker, date, total_assets, data_source)
                VALUES (:t, :d, :a, :src)
            """),
            [
                {"t": "AAA.NS", "d": "2022-03-31", "a": 1000.0, "src": "yfinance"},
                {"t": "AAA.NS", "d": "2023-03-31", "a": 1200.0, "src": "yfinance"},
                {"t": "AAA.NS", "d": "2024-03-31", "a": 1500.0, "src": "yfinance"},
                {"t": "BBB.NS", "d": "2023-03-31", "a": 5000.0, "src": "yfinance"},
                {"t": "BBB.NS", "d": "2024-03-31", "a": 5500.0, "src": "yfinance"},
            ],
        )

    yield strat
    strat.db_engine.dispose()


def test_single_ticker_prices_datetime_index(strategy):
    df = strategy.get_historical_prices("AAA.NS")
    assert isinstance(df.index, pd.DatetimeIndex)
    assert len(df) == 5
    assert list(df.columns) == ["open", "high", "low", "close", "volume"]
    assert df.index.is_monotonic_increasing


def test_single_ticker_prices_lookback_returns_latest_ascending(strategy):
    df = strategy.get_historical_prices("AAA.NS", lookback=2)
    assert len(df) == 2
    assert list(df.index.strftime("%Y-%m-%d")) == ["2024-01-04", "2024-01-05"]


def test_single_ticker_prices_date_filter(strategy):
    df = strategy.get_historical_prices(
        "AAA.NS", from_date="2024-01-02", to_date="2024-01-04"
    )
    assert list(df.index.strftime("%Y-%m-%d")) == [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
    ]


def test_multiple_ticker_prices_multiindex_and_lookback(strategy):
    df = strategy.get_historical_prices(["AAA.NS", "BBB.NS"], lookback=2)
    assert isinstance(df.index, pd.MultiIndex)
    assert list(df.index.names) == ["ticker", "date"]
    assert len(df.loc["AAA.NS"]) == 2
    assert len(df.loc["BBB.NS"]) == 2
    assert list(df.loc["AAA.NS"].index.strftime("%Y-%m-%d")) == [
        "2024-01-04",
        "2024-01-05",
    ]


def test_prices_ttl_cache_avoids_requery_and_expires(strategy):
    first = strategy.get_historical_prices("AAA.NS")
    assert strategy._executor.stats["count"] == 1

    # Second call should come from cache (query count stays 1)
    second = strategy.get_historical_prices("AAA.NS")
    assert strategy._executor.stats["count"] == 1
    pd.testing.assert_frame_equal(first, second)

    # Simulate cache expiration by moving stored timestamps past TTL
    for key, (value, stored_at) in list(strategy._cache._entries.items()):
        strategy._cache._entries[key] = (
            value,
            stored_at - strategy._cache.ttl_seconds - 5,
        )

    strategy.get_historical_prices("AAA.NS")
    assert strategy._executor.stats["count"] == 2


def test_company_info_single_and_multiple_return_latest(strategy):
    single = strategy.get_company_info("AAA.NS")
    assert isinstance(single, pd.Series)
    assert single["pe_ratio"] == 25.5

    multi = strategy.get_company_info(["AAA.NS", "BBB.NS"])
    assert isinstance(multi, pd.DataFrame)
    assert multi.loc["AAA.NS", "pe_ratio"] == 25.5
    assert multi.loc["BBB.NS", "pe_ratio"] == 14.0


def test_company_info_missing_ticker_raises(strategy):
    with pytest.raises(DataRetrievalError):
        strategy.get_company_info("UNKNOWN.NS")


def test_get_financials_single_multiple_and_lookback(strategy):
    single = strategy.get_financials("AAA.NS", "balance_sheet", lookback=2)
    assert isinstance(single.index, pd.DatetimeIndex)
    assert list(single.index.strftime("%Y-%m-%d")) == ["2023-03-31", "2024-03-31"]
    assert list(single["total_assets"]) == [1200.0, 1500.0]

    multi = strategy.get_financials(["AAA.NS", "BBB.NS"], "balance_sheet", lookback=1)
    assert isinstance(multi.index, pd.MultiIndex)
    assert list(multi.index.names) == ["ticker", "date"]
    assert multi.loc[("AAA.NS", pd.Timestamp("2024-03-31")), "total_assets"] == 1500.0
    assert multi.loc[("BBB.NS", pd.Timestamp("2024-03-31")), "total_assets"] == 5500.0


def test_get_financials_invalid_statement_raises(strategy):
    with pytest.raises(ValueError, match="Invalid statement type"):
        strategy.get_financials("AAA.NS", "not_a_statement")


def test_save_and_get_signals_history(strategy):
    signals_df = pd.DataFrame(
        [
            {"ticker": "AAA.NS", "date": "2024-01-03", "signal": 1, "signal_strength": 0.9},
            {"ticker": "BBB.NS", "date": "2024-01-04", "signal": -1, "signal_strength": 0.7},
        ]
    )
    strategy.save_signals(signals_df, strategy_name="test_strat", confidence=0.8)

    history = strategy.get_signals_history("test_strat", tickers=["AAA.NS", "BBB.NS"])
    assert isinstance(history.index, pd.MultiIndex)
    assert len(history) == 2
    assert history.loc[("AAA.NS", pd.Timestamp("2024-01-03")), "signal"] == 1

    single_history = strategy.get_signals_history("test_strat", tickers="AAA.NS")
    assert isinstance(single_history.index, pd.DatetimeIndex)
    assert len(single_history) == 1


def test_validate_data_checks_min_records(strategy):
    empty_df = pd.DataFrame()
    short_df = pd.DataFrame({"close": [100.0, 101.0]})
    assert strategy._validate_data(empty_df, min_records=1) is False
    assert strategy._validate_data(short_df, min_records=5) is False
    assert strategy._validate_data(short_df, min_records=2) is True
