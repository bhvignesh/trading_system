# trading_system/src/collectors/base_collector.py

import logging
import threading
import zlib
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
import pandas as pd
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from tenacity import retry, stop_after_attempt, wait_fixed, retry_if_exception_type

from src.data import QueryExecutor, SignalRepository

logger = logging.getLogger(__name__)

# SQLite standard bind-variable cap is 32,766 (or 999 on older builds).
_SQLITE_SAFE_MAX_PARAMS = 30000


def _utcnow_naive() -> datetime:
    """Return current UTC timestamp as timezone-naive datetime for SQLite consistency."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class BaseCollector(ABC):
    """
    Abstract base class for data collectors that implement state tracking, bulk operations,
    schema evolution, and signal storage. Provides common functionality for managing system
    tables and database interactions.
    """

    # Serializes DDL schema checks/evolutions across worker threads so concurrent
    # has_table -> CREATE TABLE / ALTER TABLE calls never race in SQLite.
    _schema_lock = threading.RLock()

    def __init__(self, db_engine: Engine):
        """
        Initialize the BaseCollector with a database engine.

        Args:
            db_engine (Engine): The SQLAlchemy database engine instance.
        """
        self.engine = db_engine
        self._signal_repo = (
            SignalRepository(QueryExecutor(db_engine), logger=logger)
            if db_engine is not None
            else None
        )
        self._ensure_system_tables()

    def _ensure_system_tables(self):
        """Ensure required system tables exist in the database."""
        refresh_state_sql = """
        CREATE TABLE IF NOT EXISTS refresh_state (
            ticker VARCHAR(20) PRIMARY KEY,
            last_full_refresh DATE,
            refresh_cycle INTEGER DEFAULT 0,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """

        signals_sql = """
        CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker VARCHAR(20) NOT NULL,
            date DATE NOT NULL,
            strategy_name VARCHAR(100) NOT NULL,
            signal INTEGER,
            signal_strength FLOAT,
            confidence FLOAT,
            metadata TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(ticker, date, strategy_name)
        )
        """

        strategy_performance_sql = """
        CREATE TABLE IF NOT EXISTS strategy_performance (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            strategy_name VARCHAR(100) NOT NULL,
            ticker VARCHAR(20) NOT NULL,
            start_date DATE,
            end_date DATE,
            total_return FLOAT,
            sharpe_ratio FLOAT,
            max_drawdown FLOAT,
            win_rate FLOAT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
        """

        with self._schema_lock:
            with self.engine.begin() as conn:
                for sql in [refresh_state_sql, signals_sql, strategy_performance_sql]:
                    try:
                        conn.execute(text(sql))
                    except SQLAlchemyError as e:
                        logger.warning(f"Error creating system table: {e}")

    @contextmanager
    def _db_connection(self):
        """Provide a transactional database connection."""
        connection = self.engine.connect()
        transaction = connection.begin()
        try:
            yield connection
            transaction.commit()
        except Exception:
            transaction.rollback()
            raise
        finally:
            connection.close()

    def get_refresh_state(self, ticker: str) -> Optional[Dict[str, Any]]:
        """Retrieve the refresh state for the specified ticker."""
        query = text("""
            SELECT ticker, last_full_refresh, refresh_cycle, updated_at
            FROM refresh_state
            WHERE ticker = :ticker
        """)

        with self._db_connection() as conn:
            result = conn.execute(query, {"ticker": ticker}).fetchone()
            if result:
                return {
                    "ticker": result[0],
                    "last_full_refresh": result[1],
                    "refresh_cycle": result[2],
                    "updated_at": result[3],
                }
        return None

    def update_refresh_state(self, ticker: str, refresh_date: datetime, cycle: int):
        """Update the refresh state for a given ticker using UTC timestamp."""
        upsert_query = text("""
            INSERT OR REPLACE INTO refresh_state
            (ticker, last_full_refresh, refresh_cycle, updated_at)
            VALUES (:ticker, :refresh_date, :cycle, :updated_at)
        """)

        with self._db_connection() as conn:
            conn.execute(
                upsert_query,
                {
                    "ticker": ticker,
                    "refresh_date": refresh_date.date(),
                    "cycle": cycle,
                    "updated_at": _utcnow_naive(),
                },
            )

    def _ensure_fetch_state_table(self, conn) -> None:
        conn.execute(
            text("""
                CREATE TABLE IF NOT EXISTS collector_fetch_state (
                    ticker VARCHAR(20) NOT NULL,
                    data_type VARCHAR(50) NOT NULL,
                    last_checked DATETIME NOT NULL,
                    PRIMARY KEY (ticker, data_type)
                )
            """)
        )

    def get_last_checked(self, data_type: str, ticker: str) -> Optional[datetime]:
        """Return the last UTC attempt timestamp for ``(ticker, data_type)`` (#81)."""
        with self._db_connection() as conn:
            self._ensure_fetch_state_table(conn)
            row = conn.execute(
                text(
                    "SELECT last_checked FROM collector_fetch_state "
                    "WHERE ticker = :ticker AND data_type = :data_type"
                ),
                {"ticker": ticker, "data_type": data_type},
            ).fetchone()
            if row and row[0] is not None:
                return self._to_naive_utc(row[0])
        return None

    def update_last_checked(
        self, data_type: str, ticker: str, checked_at: Optional[datetime] = None
    ) -> None:
        """Record a successful fetch check timestamp even when 0 new rows were saved (#81)."""
        ts = checked_at or _utcnow_naive()
        with self._db_connection() as conn:
            self._ensure_fetch_state_table(conn)
            conn.execute(
                text("""
                    INSERT OR REPLACE INTO collector_fetch_state
                    (ticker, data_type, last_checked)
                    VALUES (:ticker, :data_type, :last_checked)
                """),
                {"ticker": ticker, "data_type": data_type, "last_checked": ts},
            )

    def get_tickers_for_refresh_cycle(self, all_tickers: List[str], cycle_day: int) -> List[str]:
        """Determine which tickers should be refreshed on a continuous 30-day cycle (#87)."""
        if not all_tickers:
            return []

        ticker_buckets: Dict[int, List[str]] = {}
        for ticker in all_tickers:
            bucket = zlib.crc32(ticker.encode("utf-8")) % 30
            ticker_buckets.setdefault(bucket, []).append(ticker)

        cycle_bucket = (int(cycle_day) - 1) % 30
        return ticker_buckets.get(cycle_bucket, [])

    def save_signals(self, signals_df: pd.DataFrame, strategy_name: str):
        """Delegate signal storage to SignalRepository while preserving log-on-error behavior."""
        if signals_df.empty or self._signal_repo is None:
            return
        try:
            self._signal_repo.save_signals(
                signals_df=signals_df,
                strategy_name=strategy_name,
                confidence=None,
                metadata=None,
            )
        except Exception as e:
            logger.error(f"Error saving signals: {e}")

    def _validate_dataframe(self, df: pd.DataFrame, required_columns: List[str]) -> bool:
        """Validate a DataFrame ensuring required columns are present."""
        if df is None or df.empty:
            logger.warning("DataFrame is empty or None")
            return False

        missing_columns = set(required_columns) - set(df.columns)
        if missing_columns:
            logger.error(f"Missing required columns: {missing_columns}")
            return False

        if df.isnull().all().any():
            null_cols = df.columns[df.isnull().all()].tolist()
            logger.warning(f"Columns with all null values: {null_cols}")

        return True

    def _ensure_table_schema(self, table_name: str, data: pd.DataFrame) -> None:
        """Thread-safely verify and evolve the database table schema."""
        with self._schema_lock:
            with self.engine.begin() as conn:
                inspector = inspect(conn)

                if not inspector.has_table(table_name):
                    self._create_table_from_dataframe(conn, table_name, data)
                    return

                existing_columns = {col["name"] for col in inspector.get_columns(table_name)}
                new_columns = [col for col in data.columns if col not in existing_columns]

                if new_columns:
                    self._add_columns_to_table(conn, table_name, data, new_columns)

    def _create_table_from_dataframe(self, conn, table_name: str, data: pd.DataFrame):
        """Create a new table atomically via CREATE TABLE IF NOT EXISTS."""
        preparer = self.engine.dialect.identifier_preparer
        columns = []
        for col in data.columns:
            sql_type = self._infer_sql_type(data[col])
            columns.append(f"{preparer.quote(col)} {sql_type}")

        create_sql = f"CREATE TABLE IF NOT EXISTS {preparer.quote(table_name)} ({', '.join(columns)})"

        try:
            conn.execute(text(create_sql))
            logger.info(f"Ensured table {table_name}")
        except SQLAlchemyError as e:
            logger.error(f"Error creating table {table_name}: {e}")
            raise

    def _infer_sql_type(self, series: pd.Series) -> str:
        """Infer an appropriate SQL column type based on a pandas Series."""
        if pd.api.types.is_bool_dtype(series):
            return "BOOLEAN"
        if pd.api.types.is_integer_dtype(series):
            return "INTEGER"
        if pd.api.types.is_float_dtype(series):
            return "FLOAT"
        if pd.api.types.is_datetime64_any_dtype(series):
            return "DATETIME"
        if series.dtype == "object":
            max_len = series.astype(str).str.len().max()
            if pd.isna(max_len) or max_len <= 255:
                return "VARCHAR(255)"
            return "TEXT"
        return "TEXT"

    def _add_columns_to_table(self, conn, table_name: str, data: pd.DataFrame, new_columns: List[str]):
        """Add new columns to an existing table safely."""
        preparer = self.engine.dialect.identifier_preparer
        table_quoted = preparer.quote(table_name)

        for column in new_columns:
            sql_type = self._infer_sql_type(data[column])
            column_quoted = preparer.quote(column)
            alter_sql = f"ALTER TABLE {table_quoted} ADD COLUMN {column_quoted} {sql_type}"

            try:
                conn.execute(text(alter_sql))
                logger.info(f"Added column {column_quoted} to {table_name}")
            except OperationalError as e:
                if "duplicate column" not in str(e).lower():
                    logger.error(f"Error adding column {column_quoted}: {e}")
                    raise

    @staticmethod
    def _to_naive_utc(val: Any) -> Optional[pd.Timestamp]:
        if val is None or pd.isna(val):
            return None
        ts = pd.to_datetime(val)
        if getattr(ts, "tzinfo", None) is not None:
            ts = ts.tz_convert("UTC").tz_localize(None)
        return ts

    def _get_latest_date(self, table_name: str, ticker: str) -> Optional[datetime]:
        """Retrieve the latest fiscal/market date for a given ticker (tz-naive UTC)."""
        try:
            with self._db_connection() as conn:
                if not inspect(conn).has_table(table_name):
                    return None

                query = text(f"SELECT MAX(date) FROM {table_name} WHERE ticker = :ticker")
                result = conn.execute(query, {"ticker": ticker}).scalar()
                return self._to_naive_utc(result)

        except OperationalError as e:
            if "no such table" in str(e).lower():
                return None
            logger.error(f"Error getting latest date for {ticker}: {e}")
            raise

    def _get_latest_updated_at(self, table_name: str, ticker: str) -> Optional[datetime]:
        """Retrieve the latest ingestion timestamp (updated_at) for a ticker (tz-naive UTC)."""
        try:
            with self._db_connection() as conn:
                if not inspect(conn).has_table(table_name):
                    return None

                cols = {c["name"] for c in inspect(conn).get_columns(table_name)}
                if "updated_at" not in cols:
                    return None

                query = text(f"SELECT MAX(updated_at) FROM {table_name} WHERE ticker = :ticker")
                result = conn.execute(query, {"ticker": ticker}).scalar()
                return self._to_naive_utc(result)

        except OperationalError as e:
            if "no such table" in str(e).lower():
                return None
            logger.error(f"Error getting latest updated_at for {ticker}: {e}")
            raise

    @staticmethod
    def _safe_chunksize(num_columns: int, max_rows: int = 500) -> int:
        """Compute a bind-variable-safe SQLite batch chunksize for wide tables."""
        cols = max(1, int(num_columns))
        return max(1, min(max_rows, _SQLITE_SAFE_MAX_PARAMS // cols))

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_fixed(2),
        retry=retry_if_exception_type(OperationalError),
    )
    def _save_to_database(self, df: pd.DataFrame, table_name: str, required_columns: List[str]) -> None:
        """Save a DataFrame to the database using wide-table-safe bulk inserts."""
        if not self._validate_dataframe(df, required_columns):
            raise ValueError(f"Invalid data for {table_name}")

        df_clean = df.copy()
        df_clean = df_clean.replace([pd.NA, pd.NaT], None)
        df_clean = df_clean.dropna(how="all")

        if df_clean.empty:
            logger.warning(f"No valid data to save to {table_name}")
            return

        chunksize = self._safe_chunksize(len(df_clean.columns))

        try:
            with self._db_connection() as conn:
                df_clean.to_sql(
                    name=table_name,
                    con=conn,
                    if_exists="append",
                    index=False,
                    method="multi",
                    chunksize=chunksize,
                )
            logger.debug(f"Saved {len(df_clean)} rows to {table_name}")

        except Exception as e:
            logger.error(f"Error saving data to {table_name}: {e}")
            raise

    @abstractmethod
    def refresh_data(self, ticker: str) -> None:
        """Refresh all market or instrument data for the specified ticker."""
        pass

    @abstractmethod
    def fetch_and_save(self, ticker: str) -> None:
        """Fetch incremental data for the specified ticker and store it in the database."""
        pass
