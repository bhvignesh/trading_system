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

    # Default filing_lag_days=60 (SEBI LODR) shifts 2024-03-31 -> 2024-05-30
    multi_bs = repo.get_financials(["AAA.NS", "BBB.NS"], "balance_sheet", lookback=1)
    assert isinstance(multi_bs.index, pd.MultiIndex)
    assert multi_bs.loc[("AAA.NS", pd.Timestamp("2024-05-30")), "total_assets"] == 1500.0
    assert multi_bs.loc[("BBB.NS", pd.Timestamp("2024-05-30")), "total_assets"] == 5500.0

    # Explicit filing_lag_days=0 preserves raw fiscal period-end date
    raw_repo = FundamentalsRepository(executor, filing_lag_days=0)
    raw_bs = raw_repo.get_financials(["AAA.NS", "BBB.NS"], "balance_sheet", lookback=1)
    assert raw_bs.loc[("AAA.NS", pd.Timestamp("2024-03-31")), "total_assets"] == 1500.0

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


def test_price_repo_to_date_includes_26_char_datetime_final_day():
    """Regression test for #19: 26-char SQLite DATETIME strings must not drop to_date."""
    engine = create_engine("sqlite:///:memory:")
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE daily_prices (
                    ticker TEXT, date TEXT, open REAL, high REAL,
                    low REAL, close REAL, volume INTEGER, data_source TEXT
                )
            """))
            conn.execute(
                text("""
                    INSERT INTO daily_prices
                    (ticker, date, open, high, low, close, volume, data_source)
                    VALUES (:t, :d, :o, :h, :l, :c, :v, :s)
                """),
                [
                    {"t": "AAA.NS", "d": "2026-12-23 00:00:00.000000", "o": 100, "h": 101, "l": 99, "c": 100, "v": 100, "s": "yfinance"},
                    {"t": "AAA.NS", "d": "2026-12-24 00:00:00.000000", "o": 101, "h": 102, "l": 100, "c": 102, "v": 100, "s": "yfinance"},
                    {"t": "AAA.NS", "d": "2026-12-25 00:00:00.000000", "o": 102, "h": 103, "l": 101, "c": 103, "v": 100, "s": "yfinance"},
                    {"t": "BBB.NS", "d": "2026-12-24 00:00:00.000000", "o": 200, "h": 202, "l": 199, "c": 201, "v": 200, "s": "yfinance"},
                ],
            )
        repo = PriceRepository(QueryExecutor(engine), cache=TTLCache())

        single = repo.get_historical_prices("AAA.NS", from_date="2026-12-23", to_date="2026-12-24")
        assert list(single.index.strftime("%Y-%m-%d")) == ["2026-12-23", "2026-12-24"]

        # Reordered tickers hit the normalized tuple cache key (#41)
        multi1 = repo.get_historical_prices(["AAA.NS", "BBB.NS"], from_date="2026-12-23", to_date="2026-12-24")
        multi2 = repo.get_historical_prices(("BBB.NS", "AAA.NS"), from_date="2026-12-23", to_date="2026-12-24")
        assert pd.Timestamp("2026-12-24") in multi1.loc["AAA.NS"].index
        assert pd.Timestamp("2026-12-24") in multi1.loc["BBB.NS"].index
        assert pd.Timestamp("2026-12-25") not in multi1.loc["AAA.NS"].index
        assert repo.executor.stats["count"] == 2  # single + 1st multi; 2nd multi hit cache
        pd.testing.assert_frame_equal(multi1, multi2)
    finally:
        engine.dispose()


def test_signal_repo_confidence_none_tuple_json_and_cache_invalidation(executor):
    """Regression tests for #28 and #35."""
    import json

    cache = TTLCache()
    repo = SignalRepository(executor, cache=cache)
    df1 = pd.DataFrame([
        {"ticker": "AAA.NS", "date": "2024-01-02", "signal": 1, "signal_strength": 0.9}
    ])
    # Save with confidence=None (#28) and JSON metadata (#35)
    repo.save_signals(df1, strategy_name="test_s", confidence=None, metadata={"k": 1, "ok": True})

    # Must be visible with default min_confidence=0.0 AND work with tuple tickers
    res = repo.get_signals_history("test_s", tickers=("AAA.NS",))
    assert isinstance(res.index, pd.MultiIndex)
    assert len(res) == 1
    assert json.loads(res.iloc[0]["metadata"]) == {"k": 1, "ok": True}

    # Strict positive min_confidence filters out NULL confidence
    strict = repo.get_signals_history("test_s", tickers=("AAA.NS",), min_confidence=0.5)
    assert strict.empty

    # Cache invalidates on subsequent save_signals (#35)
    df2 = pd.DataFrame([
        {"ticker": "AAA.NS", "date": "2024-01-03", "signal": -1, "signal_strength": 0.5}
    ])
    repo.save_signals(df2, strategy_name="test_s", confidence=0.8)
    updated = repo.get_signals_history("test_s", tickers=("AAA.NS",))
    assert len(updated) == 2


def test_fundamentals_repo_no_stale_mixing_columns_and_tuple_tickers():
    """Regression test for #35: no stale snapshot mixing, columns without updated_at, tuple tickers."""
    engine = create_engine("sqlite:///:memory:")
    try:
        with engine.begin() as conn:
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
            conn.execute(
                text("""
                    INSERT INTO company_info (ticker, sector, pe_ratio, data_source, updated_at)
                    VALUES (:t, :sec, :pe, :src, :upd)
                """),
                [
                    # Older snapshot had pe_ratio=20.0; newer snapshot has pe_ratio=NULL
                    {"t": "AAA.NS", "sec": "Tech", "pe": 20.0, "src": "yfinance", "upd": "2024-01-01 00:00:00"},
                    {"t": "AAA.NS", "sec": "Tech", "pe": None, "src": "yfinance", "upd": "2024-02-01 00:00:00"},
                    {"t": "BBB.NS", "sec": "Fin", "pe": 12.0, "src": "yfinance", "upd": "2024-02-01 00:00:00"},
                ],
            )
            conn.execute(
                text("""
                    INSERT INTO balance_sheet (ticker, date, total_assets, data_source)
                    VALUES (:t, :d, :a, :src)
                """),
                [
                    {"t": "AAA.NS", "d": "2024-03-31", "a": 1500.0, "src": "yfinance"},
                    {"t": "BBB.NS", "d": "2024-03-31", "a": 5500.0, "src": "yfinance"},
                ],
            )
        repo = FundamentalsRepository(QueryExecutor(engine))

        # Newer NULL pe_ratio must NOT be silently backfilled with stale 20.0
        full = repo.get_company_info(["AAA.NS", "BBB.NS"])
        assert pd.isna(full.loc["AAA.NS", "pe_ratio"])
        assert full.loc["BBB.NS", "pe_ratio"] == 12.0

        # Requesting columns without 'updated_at' must not KeyError
        subset = repo.get_company_info(["AAA.NS", "BBB.NS"], columns=["sector"])
        assert list(subset.columns) == ["sector"]
        assert subset.loc["AAA.NS", "sector"] == "Tech"

        # Tuple tickers on get_financials must return MultiIndex(['ticker', 'date'])
        bs = repo.get_financials(("AAA.NS", "BBB.NS"), "balance_sheet")
        assert isinstance(bs.index, pd.MultiIndex)
        assert list(bs.index.names) == ["ticker", "date"]

        # Invalid SQL identifier raises ValueError
        with pytest.raises(ValueError, match="Invalid SQL column"):
            repo.get_company_info("AAA.NS", columns=["sector; DROP TABLE company_info"])
    finally:
        engine.dispose()
