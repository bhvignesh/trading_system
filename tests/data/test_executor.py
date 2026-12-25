"""Unit tests for QueryExecutor using a lightweight in-memory SQLite DB."""

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor


@pytest.fixture
def engine():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE prices (date TEXT, close REAL)"))
        conn.execute(
            text("INSERT INTO prices (date, close) VALUES (:d, :c)"),
            [
                {"d": "2024-01-03", "c": 103.0},
                {"d": "2024-01-01", "c": 101.0},
                {"d": "2024-01-02", "c": 102.0},
            ],
        )
    yield eng
    eng.dispose()


def test_execute_returns_dataframe_and_tracks_stats(engine):
    executor = QueryExecutor(engine)
    df = executor.execute(text("SELECT date, close FROM prices"))

    assert len(df) == 3
    assert list(df.columns) == ["date", "close"]
    assert executor.stats["count"] == 1
    assert executor.stats["total_time"] >= 0.0


def test_execute_with_index_col_parses_and_sorts_dates(engine):
    executor = QueryExecutor(engine)
    df = executor.execute(
        text("SELECT date, close FROM prices"),
        index_col="date",
    )

    assert isinstance(df.index, pd.DatetimeIndex)
    assert list(df.index.strftime("%Y-%m-%d")) == [
        "2024-01-01",
        "2024-01-02",
        "2024-01-03",
    ]


def test_execute_returns_empty_dataframe_with_columns(engine):
    executor = QueryExecutor(engine)
    df = executor.execute(
        text("SELECT date, close FROM prices WHERE close > :min_close"),
        params={"min_close": 999.0},
    )

    assert df.empty
    assert list(df.columns) == ["date", "close"]


def test_execute_wraps_sql_error_as_data_retrieval_error(engine):
    executor = QueryExecutor(engine)
    with pytest.raises(DataRetrievalError, match="Query execution failed"):
        executor.execute(text("SELECT * FROM nonexistent_table"))
