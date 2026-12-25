"""Unit tests for PriceRepository, FundamentalsRepository, and SignalRepository."""

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from src.data import (
    DataRetrievalError,
    FundamentalsRepository,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    TTLCache,
)


@pytest.fixture
def executor():
    """Shared QueryExecutor over a seeded in-memory SQLite database."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE daily_prices (
                ticker TEXT, date TEXT, open REAL, high REAL,
                low REAL, close REAL, volume INTEGER, data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE company_info (
                ticker TEXT, sector TEXT, pe_ratio REAL,
                data_source TEXT, updated_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE balance_sheet (
                ticker TEXT, date TEXT, total_assets REAL, data_source TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL, date TEXT NOT NULL,
                strategy_name TEXT NOT NULL, signal INTEGER,
                signal_strength REAL, confidence REAL,
                metadata TEXT, created_at TEXT,
                UNIQUE(ticker, date, strategy_name)
            )
        """))

        conn.execute(
            text("""
                INSERT INTO daily_prices
                (ticker, date, open, high, low, close, volume, data_source)
                VALUES (:t, :d, :o, :h, :l, :c, :v, :s)
            """),
            [
                {"t": "AAA.NS", "d": "2024-01-01", "o": 100, "h": 105, "l": 99, "c": 102, "v": 1000, "s": "yfinance"},
                {"t": "AAA.NS", "d": "2024-01-02", "o": 102, "h": 106, "l": 101, "c": 104, "v": 1100, "s": "yfinance"},
                {"t": "AAA.NS", "d": "2024-01-03", "o": 104, "h": 108, "l": 103, "c": 107, "v": 1200, "s": "yfinance"},
                {"t": "BBB.NS", "d": "2024-01-01", "o": 200, "h": 205, "l": 198, "c": 202, "v": 2000, "s": "yfinance"},
                {"t": "BBB.NS", "d": "2024-01-02", "o": 202, "h": 206, "l": 200, "c": 204, "v": 2100, "s": "yfinance"},
                {"t": "BBB.NS", "d": "2024-01-03", "o": 204, "h": 209, "l": 203, "c": 208, "v": 2200, "s": "yfinance"},
            ],
        )
        conn.execute(
            text("""
                INSERT INTO company_info (ticker, sector, pe_ratio, data_source, updated_at)
                VALUES (:t, :sec, :pe, :src, :upd)
            """),
            [
                {"t": "AAA.NS", "sec": "Tech", "pe": 20.0, "src": "yfinance", "upd": "2024-01-01 10:00:00"},
                {"t": "AAA.NS", "sec": "Tech", "pe": 25.5, "src": "yfinance", "upd": "2024-02-01 10:00:00"},
                {"t": "BBB.NS", "sec": "Finance", "pe": 14.0, "src": "yfinance", "upd": "2024-03-01 10:00:00"},
            ],
        )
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

    yield QueryExecutor(engine)
    engine.dispose()


def test_price_repo_single_and_multi_ticker(executor):
    repo = PriceRepository(executor)

    single = repo.get_historical_prices("AAA.NS", lookback=2)
    assert isinstance(single.index, pd.DatetimeIndex)
    assert list(single.index.strftime("%Y-%m-%d")) == ["2024-01-02", "2024-01-03"]

    multi = repo.get_historical_prices(["AAA.NS", "BBB.NS"], lookback=2)
    assert isinstance(multi.index, pd.MultiIndex)
    assert list(multi.index.names) == ["ticker", "date"]
    assert list(multi.loc["AAA.NS"].index.strftime("%Y-%m-%d")) == [
        "2024-01-02",
        "2024-01-03",
    ]
    assert list(multi.loc["BBB.NS"].index.strftime("%Y-%m-%d")) == [
        "2024-01-02",
        "2024-01-03",
    ]


def test_price_repo_cache_returns_defensive_copy(executor):
    cache = TTLCache(ttl_seconds=300)
    repo = PriceRepository(executor, cache=cache)

    first = repo.get_historical_prices("AAA.NS")
    first["sma"] = 999.0  # Simulate a strategy mutating the DataFrame it received

    second = repo.get_historical_prices("AAA.NS")
    assert executor.stats["count"] == 1  # Still served from cache
    assert "sma" not in second.columns   # Cached frame stayed clean


def test_price_repo_without_cache_requeries(executor):
    repo = PriceRepository(executor, cache=None)
    repo.get_historical_prices("AAA.NS")
    repo.get_historical_prices("AAA.NS")
    assert executor.stats["count"] == 2


def test_fundamentals_repo_company_info_and_financials(executor):
    repo = FundamentalsRepository(executor)

    single_info = repo.get_company_info("AAA.NS")
    assert isinstance(single_info, pd.Series)
    assert single_info["pe_ratio"] == 25.5

    multi_info = repo.get_company_info(["AAA.NS", "BBB.NS"])
    assert isinstance(multi_info, pd.DataFrame)
    assert multi_info.loc["AAA.NS", "pe_ratio"] == 25.5
    assert multi_info.loc["BBB.NS", "pe_ratio"] == 14.0

    with pytest.raises(DataRetrievalError):
        repo.get_company_info("MISSING.NS")

    single_bs = repo.get_financials("AAA.NS", "balance_sheet", lookback=2)
    assert list(single_bs["total_assets"]) == [1200.0, 1500.0]

    multi_bs = repo.get_financials(["AAA.NS", "BBB.NS"], "balance_sheet", lookback=1)
    assert isinstance(multi_bs.index, pd.MultiIndex)
    assert multi_bs.loc[("AAA.NS", pd.Timestamp("2024-03-31")), "total_assets"] == 1500.0
    assert multi_bs.loc[("BBB.NS", pd.Timestamp("2024-03-31")), "total_assets"] == 5500.0

    with pytest.raises(ValueError, match="Invalid statement type"):
        repo.get_financials("AAA.NS", "invalid_statement")


def test_signal_repo_save_and_get_history(executor):
    repo = SignalRepository(executor)
    signals_df = pd.DataFrame(
        [
            {"ticker": "AAA.NS", "date": "2024-01-02", "signal": 1, "signal_strength": 0.9},
            {"ticker": "BBB.NS", "date": "2024-01-03", "signal": -1, "signal_strength": 0.7},
        ]
    )

    repo.save_signals(signals_df, strategy_name="sma", confidence=0.8)

    multi = repo.get_signals_history("sma", tickers=["AAA.NS", "BBB.NS"])
    assert isinstance(multi.index, pd.MultiIndex)
    assert len(multi) == 2

    single = repo.get_signals_history("sma", tickers="AAA.NS")
    assert isinstance(single.index, pd.DatetimeIndex)
    assert len(single) == 1
    assert single.iloc[0]["signal"] == 1


def test_signal_repo_validates_required_columns(executor):
    repo = SignalRepository(executor)
    bad_df = pd.DataFrame([{"ticker": "AAA.NS", "date": "2024-01-02"}])
    with pytest.raises(ValueError, match="Missing required columns"):
        repo.save_signals(bad_df, strategy_name="sma")
