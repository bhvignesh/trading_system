"""Tests for SQLite engine transactions/pooling, duplicate cleanup, and main entrypoint."""

import logging
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
from sqlalchemy import text
from sqlalchemy.pool import NullPool, StaticPool

import main as app_main
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.database.remove_duplicates import clean_duplicate_dates


def test_sqlite_pool_selection_and_clean_fresh_db_logs(tmp_path, caplog):
    mem_engine = create_db_engine(DatabaseConfig(url="sqlite:///:memory:"))
    try:
        assert isinstance(mem_engine.pool, StaticPool)
    finally:
        mem_engine.dispose()

    with caplog.at_level(logging.WARNING):
        file_engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'fresh.db'}"))
        try:
            assert isinstance(file_engine.pool, NullPool)
        finally:
            file_engine.dispose()

    assert not any("Failed to create index" in r.getMessage() for r in caplog.records)


def test_sqlite_transaction_rollback_actually_reverts(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'tx.db'}"))
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE items (val INTEGER)"))
            conn.execute(text("INSERT INTO items VALUES (1)"))

        conn = engine.connect()
        tx = conn.begin()
        conn.execute(text("INSERT INTO items VALUES (42)"))
        tx.rollback()
        conn.close()

        with engine.connect() as conn:
            rows = conn.execute(text("SELECT val FROM items")).fetchall()
        assert rows == [(1,)]
    finally:
        engine.dispose()


def test_file_sqlite_handles_concurrent_thread_writes(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'concurrent.db'}"))
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE writes (worker INTEGER, seq INTEGER)"))

        def write_batch(worker_id: int) -> None:
            for seq in range(10):
                with engine.begin() as conn:
                    conn.execute(
                        text("INSERT INTO writes (worker, seq) VALUES (:w, :s)"),
                        {"w": worker_id, "s": seq},
                    )

        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(write_batch, range(5)))

        with engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM writes")).scalar()
        assert count == 50
    finally:
        engine.dispose()


def test_clean_duplicate_dates_removes_only_duplicates(tmp_path):
    cfg = DatabaseConfig(url=f"sqlite:///{tmp_path / 'dup.db'}")
    # Missing table returns 0 cleanly
    assert clean_duplicate_dates(cfg) == 0

    engine = create_db_engine(cfg)
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE daily_prices (ticker TEXT, date TEXT, close REAL)"))
            conn.execute(
                text(
                    "INSERT INTO daily_prices VALUES "
                    "('AAA.NS', '2024-01-01', 100.0), "
                    "('AAA.NS', '2024-01-01', 100.0), "
                    "('AAA.NS', '2024-01-02', 105.0), "
                    "('BBB.NS', '2024-01-01', 50.0)"
                )
            )
    finally:
        engine.dispose()

    deleted = clean_duplicate_dates(cfg)
    assert deleted == 1

    engine = create_db_engine(cfg)
    try:
        with engine.connect() as conn:
            remaining = conn.execute(text("SELECT COUNT(*) FROM daily_prices")).scalar()
        assert remaining == 3
    finally:
        engine.dispose()


def test_main_load_tickers_deduplicates_and_suffixes(tmp_path):
    xlsx = tmp_path / "tickers.xlsx"
    pd.DataFrame(
        [
            {"Security Name": "TCS", "Exchange": "NSE"},
            {"Security Name": "TCS", "Exchange": "NSE"},
            {"Security Name": "RELIANCE", "Exchange": "BSE"},
        ]
    ).to_excel(xlsx, index=False)

    assert app_main.load_tickers(xlsx) == ["TCS.NS", "RELIANCE.BO"]
