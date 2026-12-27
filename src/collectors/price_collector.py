# trading_system/src/collectors/price_collector.py

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests
from sqlalchemy import inspect, text
import yfinance as yf

from src.collectors.base_collector import BaseCollector, _utcnow_naive
from src.data.returns import detect_unadjusted_jumps

logger = logging.getLogger(__name__)

_TRANSIENT_DOWNLOAD_ERRORS = (
    ConnectionError,
    TimeoutError,
    OSError,
    requests.exceptions.RequestException,
)

CORPORATE_ACTIONS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS corporate_actions (
    ticker VARCHAR(30) NOT NULL,
    ex_date DATE NOT NULL,
    action_type VARCHAR(20) NOT NULL,
    value FLOAT NOT NULL,
    data_source VARCHAR(30) DEFAULT 'yfinance',
    updated_at DATETIME NOT NULL,
    PRIMARY KEY (ticker, ex_date, action_type)
)
"""

_DAILY_PRICES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS daily_prices (
    "index" INTEGER,
    "date" DATETIME,
    "open" FLOAT,
    "high" FLOAT,
    "low" FLOAT,
    "close" FLOAT,
    "volume" INTEGER,
    "Dividends" FLOAT,
    "Stock Splits" FLOAT,
    "raw_close" FLOAT,
    "ticker" VARCHAR,
    "updated_at" DATETIME,
    "data_source" VARCHAR
)
"""


class PriceCollector(BaseCollector):
    """
    Retrieves and stores price data from yFinance.

    Provides methods for incremental updates, full historical refreshes,
    corporate-action split healing, and anomaly detection while avoiding
    destructive deletion of legitimate high-volume or split-adjusted bars.
    """

    def _download_with_retry(
        self,
        *,
        max_attempts: int = 3,
        base_backoff: float = 1.0,
        **download_kwargs,
    ) -> pd.DataFrame:
        """Invoke ``yf.download`` with exponential backoff on transient network errors."""
        attempts = max(1, int(max_attempts))
        last_err: Optional[Exception] = None
        for attempt in range(attempts):
            try:
                return yf.download(**download_kwargs)
            except _TRANSIENT_DOWNLOAD_ERRORS as exc:
                last_err = exc
                if attempt < attempts - 1:
                    sleep_s = base_backoff * (2 ** attempt)
                    logger.warning(
                        f"Transient yf.download error (attempt {attempt + 1}/{attempts}): "
                        f"{exc}; retrying in {sleep_s:.1f}s"
                    )
                    if sleep_s > 0:
                        time.sleep(sleep_s)
        assert last_err is not None
        raise last_err

    def fetch_and_save(self, ticker: str) -> None:
        """Fetch incremental price data and persist it to the database."""
        try:
            table_name = "daily_prices"
            latest_date = self._get_latest_date(table_name, ticker)

            stock = yf.Ticker(ticker)

            if latest_date:
                start_date = latest_date + timedelta(days=1)

                if start_date.date() > datetime.now(timezone.utc).date():
                    logger.debug(f"No new data needed for {ticker}")
                    return

                logger.debug(f"Fetching incremental data for {ticker} from {start_date.date()}")
                data = stock.history(
                    start=start_date.strftime("%Y-%m-%d"),
                    auto_adjust=False,
                    actions=True,
                )

                if not data.empty and latest_date:
                    idx = data.index
                    if getattr(idx, "tz", None) is not None:
                        idx = idx.tz_localize(None)
                    data = data[idx > latest_date]
            else:
                logger.info(f"No existing data for {ticker}, fetching full history")
                data = stock.history(period="max", auto_adjust=False, actions=True)

            if data.empty:
                logger.debug(f"No new price data for {ticker}")
                return

            actions_df = self._extract_corporate_actions(data, ticker)
            processed_data = self._process_price_data(data, ticker)
            if processed_data.empty:
                logger.warning(f"No valid price data after processing for {ticker}")
                return

            self._ensure_table_schema(table_name, processed_data)
            required_columns = ["date", "open", "high", "low", "close", "volume", "ticker"]
            self._save_prices_and_actions(
                processed_data,
                actions_df,
                table_name,
                required_columns,
                ticker,
                replace_actions=False,
            )

            logger.debug(f"Successfully saved {len(processed_data)} price records for {ticker}")

        except Exception as e:
            logger.error(f"Error fetching price data for {ticker}: {e}")
            raise

    @staticmethod
    def _extract_ticker_frame(batch_df: pd.DataFrame, ticker: str) -> pd.DataFrame:
        """Extract a single ticker's OHLCV DataFrame from a yf.download batch result."""
        if batch_df is None or batch_df.empty:
            return pd.DataFrame()

        if isinstance(batch_df.columns, pd.MultiIndex):
            level0 = batch_df.columns.get_level_values(0)
            level1 = batch_df.columns.get_level_values(1)
            if ticker in level0:
                df = batch_df[ticker].copy()
            elif ticker in level1:
                df = batch_df.xs(ticker, level=1, axis=1).copy()
            else:
                return pd.DataFrame()
        else:
            df = batch_df.copy()

        return df.dropna(how="all")

    def _get_latest_price_bar(
        self, table_name: str, ticker: str
    ) -> Optional[Tuple[datetime, Optional[float]]]:
        """Return (latest_date, close) for a ticker, or None if no rows exist."""
        try:
            with self._db_connection() as conn:
                if not inspect(conn).has_table(table_name):
                    return None
                row = conn.execute(
                    text(
                        f"SELECT date, close FROM {table_name} "
                        "WHERE ticker = :ticker ORDER BY date DESC LIMIT 1"
                    ),
                    {"ticker": ticker},
                ).fetchone()
                if not row or row[0] is None:
                    return None
                close_val = float(row[1]) if row[1] is not None else None
                return pd.to_datetime(row[0]), close_val
        except Exception as e:
            if "no such table" in str(e).lower():
                return None
            logger.error(f"Error getting latest price bar for {ticker}: {e}")
            raise

    def _replace_ticker_data(
        self,
        df: pd.DataFrame,
        table_name: str,
        ticker: str,
        required_columns: List[str],
        *,
        force: bool = False,
        min_retention_ratio: float = 0.90,
        max_start_regression_days: int = 30,
        actions_df: Optional[pd.DataFrame] = None,
        replace_actions: bool = False,
    ) -> None:
        """Atomically replace rows for ``ticker`` with truncation protection (#52).

        Refuses to clobber existing multi-year history when Yahoo returns a
        suspiciously truncated payload (``len(df) < min_retention_ratio * existing_rows``
        or ``new_min_date > existing_min_date + max_start_regression_days``)
        unless ``force=True`` is explicitly passed.
        """
        if not self._validate_dataframe(df, required_columns):
            raise ValueError(f"Invalid data for {table_name}")

        df_clean = df.copy().replace([pd.NA, pd.NaT], None).dropna(how="all")
        if df_clean.empty:
            logger.warning(f"No valid data to replace in {table_name} for {ticker}")
            return

        chunksize = self._safe_chunksize(len(df_clean.columns))
        self._ensure_table_schema(table_name, df_clean)
        with self._db_connection() as conn:
            if not force and inspect(conn).has_table(table_name):
                stats = conn.execute(
                    text(
                        f"SELECT COUNT(*), MIN(date), MAX(date) FROM {table_name} WHERE ticker = :ticker"
                    ),
                    {"ticker": ticker},
                ).fetchone()
                old_count = int(stats[0]) if stats and stats[0] else 0
                if old_count >= 50:
                    new_count = len(df_clean)
                    if new_count < int(old_count * min_retention_ratio):
                        raise ValueError(
                            f"Refusing destructive replace for {ticker}: payload has {new_count} rows "
                            f"(< {min_retention_ratio:.0%} of existing {old_count} rows). "
                            f"Preserving existing history."
                        )
                    old_min = self._to_naive_utc(stats[1]) if stats else None
                    new_min = pd.to_datetime(df_clean["date"]).min()
                    if getattr(new_min, "tzinfo", None) is not None:
                        new_min = new_min.tz_convert("UTC").tz_localize(None)
                    if (
                        old_min is not None
                        and pd.notna(new_min)
                        and (new_min - old_min) > timedelta(days=max_start_regression_days)
                    ):
                        raise ValueError(
                            f"Refusing destructive replace for {ticker}: payload starts at {new_min.date()} "
                            f"(existing starts at {old_min.date()}). Preserving existing history."
                        )

            conn.execute(
                text(f"DELETE FROM {table_name} WHERE ticker = :ticker"),
                {"ticker": ticker},
            )
            df_clean.to_sql(
                name=table_name,
                con=conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=chunksize,
            )
            if actions_df is not None:
                self._upsert_corporate_actions(
                    conn,
                    ticker,
                    actions_df,
                    replace=replace_actions,
                )

    def _ensure_corporate_actions_table(self, conn) -> None:
        conn.execute(text(CORPORATE_ACTIONS_TABLE_SQL))

    def _ensure_raw_close_schema(self) -> None:
        """Ensure ``daily_prices.raw_close`` and ``corporate_actions`` exist."""
        with self._schema_lock:
            with self.engine.begin() as conn:
                inspector = inspect(conn)
                if not inspector.has_table("daily_prices"):
                    conn.execute(text(_DAILY_PRICES_TABLE_SQL))
                else:
                    existing = {
                        col["name"]
                        for col in inspector.get_columns("daily_prices")
                    }
                    if "raw_close" not in existing:
                        conn.execute(
                            text(
                                "ALTER TABLE daily_prices ADD COLUMN raw_close FLOAT"
                            )
                        )
                self._ensure_corporate_actions_table(conn)

    def _extract_corporate_actions(
        self, data: pd.DataFrame, ticker: str
    ) -> pd.DataFrame:
        """Extract non-zero dividends/splits from raw history into corporate-action rows."""
        columns = [
            "ticker",
            "ex_date",
            "action_type",
            "value",
            "data_source",
            "updated_at",
        ]
        if data is None or data.empty:
            return pd.DataFrame(columns=columns)

        source_map = {
            "Dividends": "dividend",
            "dividends": "dividend",
            "Stock Splits": "split",
            "stock_splits": "split",
        }
        if isinstance(data.index, pd.DatetimeIndex):
            dates = pd.Series(data.index, index=data.index)
        elif "Date" in data.columns:
            dates = pd.Series(
                pd.to_datetime(data["Date"], errors="coerce").to_numpy(),
                index=data.index,
            )
        elif "date" in data.columns:
            dates = pd.Series(
                pd.to_datetime(data["date"], errors="coerce").to_numpy(),
                index=data.index,
            )
        else:
            dates = pd.Series(
                pd.to_datetime(data.index, errors="coerce"),
                index=data.index,
            )
        dates = pd.to_datetime(dates)
        if getattr(dates.dt, "tz", None) is not None:
            dates = dates.dt.tz_localize(None)

        records: Dict[Tuple[str, str], Tuple[str, str, float]] = {}
        for source_col, action_type in source_map.items():
            if source_col not in data.columns:
                continue
            vals = pd.to_numeric(data[source_col], errors="coerce")
            valid = (
                vals.notna()
                & np.isfinite(vals)
                & (vals != 0)
                & ~pd.isna(dates)
            )
            for pos in np.flatnonzero(valid.to_numpy()):
                ex_date = pd.Timestamp(dates.iloc[pos]).strftime("%Y-%m-%d")
                records[(ex_date, action_type)] = (
                    ex_date,
                    action_type,
                    float(vals.iloc[pos]),
                )
        if not records:
            return pd.DataFrame(columns=columns)

        updated_at = _utcnow_naive().strftime("%Y-%m-%d %H:%M:%S")
        rows = [
            {
                "ticker": ticker,
                "ex_date": ex_date,
                "action_type": action_type,
                "value": value,
                "data_source": "yfinance",
                "updated_at": updated_at,
            }
            for ex_date, action_type, value in sorted(records.values())
        ]
        return pd.DataFrame(rows, columns=columns)

    def _upsert_corporate_actions(
        self,
        conn,
        ticker: str,
        actions_df: Optional[pd.DataFrame],
        *,
        replace: bool = False,
    ) -> None:
        """Upsert corporate actions for one ticker using an existing transaction."""
        self._ensure_corporate_actions_table(conn)
        if replace:
            conn.execute(
                text(
                    "DELETE FROM corporate_actions "
                    "WHERE ticker = :ticker AND data_source = :data_source"
                ),
                {"ticker": ticker, "data_source": "yfinance"},
            )
        if actions_df is None or actions_df.empty:
            return
        records = []
        for row in actions_df.to_dict("records"):
            records.append(
                {
                    "ticker": str(row["ticker"]),
                    "ex_date": str(row["ex_date"]),
                    "action_type": str(row["action_type"]),
                    "value": float(row["value"]),
                    "data_source": str(row.get("data_source", "yfinance")),
                    "updated_at": str(row["updated_at"]),
                }
            )
        if records:
            conn.execute(
                text(
                    """
                    INSERT OR REPLACE INTO corporate_actions
                    (ticker, ex_date, action_type, value, data_source, updated_at)
                    VALUES
                    (:ticker, :ex_date, :action_type, :value, :data_source, :updated_at)
                    """
                ),
                records,
            )

    def _save_prices_and_actions(
        self,
        df: pd.DataFrame,
        actions_df: pd.DataFrame,
        table_name: str,
        required_columns: List[str],
        ticker: str,
        *,
        replace_actions: bool = False,
    ) -> None:
        """Atomically append price rows and upsert corporate actions."""
        if not self._validate_dataframe(df, required_columns):
            raise ValueError(f"Invalid data for {table_name}")
        df_clean = (
            df.copy()
            .replace([pd.NA, pd.NaT], None)
            .dropna(how="all")
        )
        if df_clean.empty:
            logger.warning(f"No valid data to save to {table_name}")
            return
        chunksize = self._safe_chunksize(len(df_clean.columns))
        self._ensure_table_schema(table_name, df_clean)
        with self._db_connection() as conn:
            self._ensure_corporate_actions_table(conn)
            df_clean.to_sql(
                name=table_name,
                con=conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=chunksize,
            )
            self._upsert_corporate_actions(
                conn, ticker, actions_df, replace=replace_actions
            )

    def backfill_raw_close_and_actions(
        self,
        tickers: List[str],
        batch_size: int = 25,
        pause_seconds: float = 1.0,
        download_retries: int = 3,
    ) -> Tuple[List[str], Dict[str, str]]:
        """Backfill unadjusted ``raw_close`` and full split/dividend history.

        Downloads ``auto_adjust=False, actions=True`` for each batch, updates
        matching existing ``daily_prices`` rows' ``raw_close`` without altering
        adjusted ``close`` (or taking a destructive replace path), and replaces
        each ticker's corporate actions with the complete fetched history.
        """
        if not tickers:
            return [], {}
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        self._ensure_raw_close_schema()
        succeeded: List[str] = []
        errors: Dict[str, str] = {}
        chunks = [tickers[i : i + batch_size] for i in range(0, len(tickers), batch_size)]
        for chunk_idx, chunk_tickers in enumerate(chunks):
            try:
                batch_df = self._download_with_retry(
                    max_attempts=download_retries,
                    base_backoff=pause_seconds if pause_seconds > 0 else 0.0,
                    tickers=chunk_tickers,
                    period="max",
                    group_by="ticker",
                    auto_adjust=False,
                    actions=True,
                    progress=False,
                    threads=False,
                )
            except Exception as e:
                logger.error(
                    f"Raw-close backfill batch failed for {len(chunk_tickers)} tickers: {e}"
                )
                for ticker in chunk_tickers:
                    errors[ticker] = str(e)
            else:
                for ticker in chunk_tickers:
                    try:
                        data = self._extract_ticker_frame(batch_df, ticker)
                        if data.empty:
                            errors[ticker] = "No historical data returned from yfinance"
                            continue
                        if "Close" not in data.columns:
                            errors[ticker] = "Missing Close column in downloaded history"
                            continue

                        if isinstance(data.index, pd.DatetimeIndex):
                            dates = pd.Series(data.index, index=data.index)
                        elif "Date" in data.columns:
                            dates = pd.Series(
                                pd.to_datetime(data["Date"], errors="coerce").to_numpy(),
                                index=data.index,
                            )
                        else:
                            dates = pd.Series(
                                pd.to_datetime(data.index, errors="coerce"),
                                index=data.index,
                            )
                        dates = pd.to_datetime(dates)
                        if getattr(dates.dt, "tz", None) is not None:
                            dates = dates.dt.tz_localize(None)
                        raw_close = pd.to_numeric(data["Close"], errors="coerce")
                        valid = (
                            dates.notna()
                            & raw_close.notna()
                            & np.isfinite(raw_close)
                            & (raw_close > 0)
                        )
                        update_rows = []
                        for pos in np.flatnonzero(valid.to_numpy()):
                            dt = pd.Timestamp(dates.iloc[pos]).normalize()
                            update_rows.append(
                                {
                                    "ticker": ticker,
                                    "d_start": dt.strftime("%Y-%m-%d"),
                                    "d_next": (dt + pd.Timedelta(days=1)).strftime("%Y-%m-%d"),
                                    "raw_close": float(raw_close.iloc[pos]),
                                }
                            )
                        actions_df = self._extract_corporate_actions(data, ticker)
                        with self._db_connection() as conn:
                            self._ensure_corporate_actions_table(conn)
                            if update_rows:
                                conn.execute(
                                    text(
                                        """
                                        UPDATE daily_prices
                                        SET raw_close = :raw_close
                                        WHERE ticker = :ticker
                                          AND data_source = 'yfinance'
                                          AND date >= :d_start
                                          AND date < :d_next
                                        """
                                    ),
                                    update_rows,
                                )
                            self._upsert_corporate_actions(
                                conn, ticker, actions_df, replace=False
                            )
                        succeeded.append(ticker)
                    except Exception as e:
                        logger.error(
                            f"Error backfilling raw_close/actions for {ticker}: {e}"
                        )
                        errors[ticker] = str(e)

            if pause_seconds > 0 and chunk_idx < len(chunks) - 1:
                time.sleep(pause_seconds)

        return succeeded, errors

    def refresh_data_batch(
        self,
        tickers: List[str],
        batch_size: int = 25,
        pause_seconds: float = 1.0,
        download_retries: int = 3,
    ) -> Tuple[List[str], Dict[str, str]]:
        """Full-refresh historical price data in throttled batches via yf.download."""
        if not tickers:
            return [], {}
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        table_name = "daily_prices"
        required_columns = ["date", "open", "high", "low", "close", "volume", "ticker"]
        succeeded: List[str] = []
        errors: Dict[str, str] = {}

        chunks = [tickers[i : i + batch_size] for i in range(0, len(tickers), batch_size)]
        for chunk_idx, chunk_tickers in enumerate(chunks):
            try:
                batch_df = self._download_with_retry(
                    max_attempts=download_retries,
                    base_backoff=pause_seconds if pause_seconds > 0 else 0.0,
                    tickers=chunk_tickers,
                    period="max",
                    group_by="ticker",
                    auto_adjust=False,
                    actions=True,
                    progress=False,
                    threads=False,
                )
            except Exception as e:
                logger.error(f"Batch full refresh failed for {len(chunk_tickers)} tickers: {e}")
                for ticker in chunk_tickers:
                    errors[ticker] = str(e)
            else:
                for ticker in chunk_tickers:
                    try:
                        data = self._extract_ticker_frame(batch_df, ticker)
                        if data.empty:
                            logger.warning(
                                f"No historical data returned for {ticker}; preserving existing rows"
                            )
                            errors[ticker] = "No historical data returned from yfinance"
                            continue

                        actions_df = self._extract_corporate_actions(data, ticker)
                        processed_data = self._process_price_data(data, ticker)
                        if processed_data.empty:
                            logger.warning(
                                f"No valid price data after processing for {ticker}; preserving existing rows"
                            )
                            errors[ticker] = "No valid price rows after validation"
                            continue

                        self._replace_ticker_data(
                            processed_data,
                            table_name,
                            ticker,
                            required_columns,
                            actions_df=actions_df,
                            replace_actions=False,
                        )
                        succeeded.append(ticker)
                    except Exception as e:
                        logger.error(f"Error refreshing batch price data for {ticker}: {e}")
                        errors[ticker] = str(e)

            if pause_seconds > 0 and chunk_idx < len(chunks) - 1:
                time.sleep(pause_seconds)

        return succeeded, errors

    def fetch_and_save_batch(
        self,
        tickers: List[str],
        batch_size: int = 25,
        pause_seconds: float = 1.0,
        auto_heal_splits: bool = True,
        split_tolerance: float = 0.005,
        jump_anomaly_threshold: float = 0.35,
        download_retries: int = 3,
    ) -> Tuple[List[str], Dict[str, str]]:
        """
        Fetch and store price data in batches via yf.download with throttling between chunks.

        Buckets incremental tickers by ``latest_date`` so one stale ticker never
        forces 24 up-to-date tickers to re-download multi-year history, guards
        split-healing against NaN overlap bars, and auto-schedules full refresh
        when extreme unadjusted single-day jumps (``|ret| > jump_anomaly_threshold``)
        occur across the seam.
        """
        if not tickers:
            return [], {}
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        table_name = "daily_prices"
        required_columns = ["date", "open", "high", "low", "close", "volume", "ticker"]
        succeeded: List[str] = []
        errors: Dict[str, str] = {}

        full_history: List[str] = []
        incremental: List[Tuple[str, datetime, Optional[float]]] = []
        today = datetime.now(timezone.utc).date()

        for ticker in tickers:
            try:
                latest_bar = self._get_latest_price_bar(table_name, ticker)
                if latest_bar is None:
                    full_history.append(ticker)
                    continue

                latest_date, latest_close = latest_bar
                if (latest_date + timedelta(days=1)).date() > today:
                    logger.debug(f"No new data needed for {ticker}")
                    succeeded.append(ticker)
                    continue

                incremental.append((ticker, latest_date, latest_close))
            except Exception as e:
                logger.error(f"Error preparing batch fetch for {ticker}: {e}")
                errors[ticker] = str(e)

        # Sort incremental tickers by latest_date so similarly aged tickers share a chunk
        # instead of one stale ticker forcing multi-year downloads for 24 current tickers.
        incremental.sort(key=lambda item: item[1])

        jobs = []
        for i in range(0, len(full_history), batch_size):
            chunk = full_history[i : i + batch_size]
            jobs.append((chunk, {}, None))
        for i in range(0, len(incremental), batch_size):
            chunk_items = incremental[i : i + batch_size]
            min_start = min(
                item[1] if auto_heal_splits else item[1] + timedelta(days=1)
                for item in chunk_items
            )
            latest_map = {item[0]: (item[1], item[2]) for item in chunk_items}
            chunk_tickers = [item[0] for item in chunk_items]
            jobs.append((chunk_tickers, {"start": min_start.strftime("%Y-%m-%d")}, latest_map))

        split_heal_tickers: List[str] = []

        for job_idx, (chunk_tickers, dl_kwargs, latest_map) in enumerate(jobs):
            try:
                batch_df = self._download_with_retry(
                    max_attempts=download_retries,
                    base_backoff=pause_seconds if pause_seconds > 0 else 0.0,
                    tickers=chunk_tickers,
                    period="max" if latest_map is None else None,
                    group_by="ticker",
                    auto_adjust=False,
                    actions=True,
                    progress=False,
                    threads=False,
                    **dl_kwargs,
                )
            except Exception as e:
                logger.error(f"Batch download failed for {len(chunk_tickers)} tickers: {e}")
                for ticker in chunk_tickers:
                    errors[ticker] = str(e)
            else:
                for ticker in chunk_tickers:
                    try:
                        data = self._extract_ticker_frame(batch_df, ticker)
                        if data.empty:
                            logger.warning(
                                f"No price rows returned from yfinance for {ticker}; recording error (#85)"
                            )
                            errors[ticker] = "No price data returned from yfinance"
                            continue

                        actions_df = self._extract_corporate_actions(data, ticker)
                        if latest_map is not None:
                            latest_date, stored_close = latest_map[ticker]
                            idx = data.index
                            if getattr(idx, "tz", None) is not None:
                                idx = idx.tz_localize(None)

                            if auto_heal_splits and stored_close is not None and np.isfinite(stored_close) and stored_close > 0:
                                overlap_rows = data[idx == latest_date]
                                if not overlap_rows.empty and "Close" in overlap_rows.columns:
                                    adj_close = self._adjusted_close_series(data)
                                    overlap_pos = np.flatnonzero(
                                        np.asarray(idx == latest_date)
                                    )
                                    fetched_close = float(
                                        adj_close.iloc[overlap_pos[-1]]
                                    )
                                    if not np.isfinite(fetched_close):
                                        logger.warning(
                                            f"Non-finite overlap close for {ticker} on {latest_date.date()}; "
                                            "scheduling full refresh to verify corporate actions"
                                        )
                                        split_heal_tickers.append(ticker)
                                        continue
                                    rel_diff = abs(fetched_close - stored_close) / stored_close
                                    if rel_diff > split_tolerance:
                                        logger.info(
                                            f"Detected corporate-action price adjustment for {ticker} "
                                            f"on {latest_date.date()} (stored={stored_close:.2f}, "
                                            f"fetched={fetched_close:.2f}); scheduling full refresh"
                                        )
                                        split_heal_tickers.append(ticker)
                                        continue

                            data = data[idx > latest_date]

                            # Seam-jump check: catch unadjusted split/demerger cliffs even when
                            # the overlap bar was missing or lagged.
                            if (
                                auto_heal_splits
                                and not data.empty
                                and stored_close is not None
                                and np.isfinite(stored_close)
                                and stored_close > 0
                                and "Close" in data.columns
                            ):
                                first_new = float(
                                    self._adjusted_close_series(data).iloc[0]
                                )
                                if np.isfinite(first_new) and abs(first_new / stored_close - 1.0) > jump_anomaly_threshold:
                                    logger.warning(
                                        f"Detected >{jump_anomaly_threshold:.0%} seam jump for {ticker} "
                                        f"(stored={stored_close:.2f} -> new={first_new:.2f}); scheduling full refresh"
                                    )
                                    split_heal_tickers.append(ticker)
                                    continue

                        if data.empty:
                            # Incremental ticker already up to date after overlap filter
                            logger.debug(f"No new price data beyond latest stored date for {ticker}")
                            if actions_df is not None and not actions_df.empty:
                                with self._db_connection() as conn:
                                    self._upsert_corporate_actions(
                                        conn,
                                        ticker,
                                        actions_df,
                                        replace=False,
                                    )
                            succeeded.append(ticker)
                            continue

                        processed_data = self._process_price_data(data, ticker)
                        if processed_data.empty:
                            logger.warning(f"No valid price data after processing for {ticker}")
                            errors[ticker] = "No valid price rows after validation"
                            continue

                        self._save_prices_and_actions(
                            processed_data,
                            actions_df,
                            table_name,
                            required_columns,
                            ticker,
                            replace_actions=False,
                        )
                        succeeded.append(ticker)
                    except Exception as e:
                        logger.error(f"Error processing batch price data for {ticker}: {e}")
                        errors[ticker] = str(e)

            if pause_seconds > 0 and job_idx < len(jobs) - 1:
                time.sleep(pause_seconds)

        if split_heal_tickers:
            healed_ok, healed_errs = self.refresh_data_batch(
                split_heal_tickers,
                batch_size=batch_size,
                pause_seconds=pause_seconds,
                download_retries=download_retries,
            )
            succeeded.extend(healed_ok)
            errors.update(healed_errs)

        return succeeded, errors

    def find_jump_anomalies(
        self,
        tickers: Optional[List[str]] = None,
        jump_threshold: float = 0.35,
        from_date: str = "2015-01-01",
    ) -> pd.DataFrame:
        """Scan stored ``daily_prices`` for single-bar jumps exceeding ``jump_threshold``."""
        with self._db_connection() as conn:
            if not inspect(conn).has_table("daily_prices"):
                return pd.DataFrame(columns=["ticker", "date", "prev_close", "close", "ret"])

            if tickers:
                placeholders = ", ".join(f":t{i}" for i in range(len(tickers)))
                params = {f"t{i}": t for i, t in enumerate(tickers)}
                params["from_date"] = from_date
                q = text(
                    f"SELECT ticker, date, close FROM daily_prices "
                    f"WHERE ticker IN ({placeholders}) AND date >= :from_date "
                    f"ORDER BY ticker, date ASC"
                )
            else:
                params = {"from_date": from_date}
                q = text(
                    "SELECT ticker, date, close FROM daily_prices "
                    "WHERE date >= :from_date ORDER BY ticker, date ASC"
                )
            rows = conn.execute(q, params).fetchall()

        if not rows:
            return pd.DataFrame(columns=["ticker", "date", "prev_close", "close", "ret"])

        df = pd.DataFrame(rows, columns=["ticker", "date", "close"])
        df["close"] = pd.to_numeric(df["close"], errors="coerce")
        anomalies = []
        for ticker, grp in df.groupby("ticker", sort=False):
            grp = grp.reset_index(drop=True)
            mask = detect_unadjusted_jumps(grp["close"], jump_threshold=jump_threshold)
            if mask.any():
                rets = grp["close"].ffill().pct_change(fill_method=None)
                prev_c = grp["close"].ffill().shift(1)
                for idx in grp.index[mask]:
                    anomalies.append(
                        {
                            "ticker": ticker,
                            "date": grp.loc[idx, "date"],
                            "prev_close": float(prev_c.loc[idx]),
                            "close": float(grp.loc[idx, "close"]),
                            "ret": float(rets.loc[idx]),
                        }
                    )
        return pd.DataFrame(anomalies)

    def refresh_data(self, ticker: str) -> None:
        """Refresh the complete historical price data for a ticker."""
        try:
            table_name = "daily_prices"
            stock = yf.Ticker(ticker)
            data = stock.history(period="max", auto_adjust=False, actions=True)

            if data.empty:
                logger.warning(f"No historical data available for {ticker}")
                return

            actions_df = self._extract_corporate_actions(data, ticker)
            processed_data = self._process_price_data(data, ticker)
            if processed_data.empty:
                logger.warning(f"No valid data after processing for {ticker}")
                return

            required_columns = ["date", "open", "high", "low", "close", "volume", "ticker"]
            self._replace_ticker_data(
                processed_data,
                table_name,
                ticker,
                required_columns,
                actions_df=actions_df,
                replace_actions=False,
            )

            logger.info(f"Successfully refreshed {len(processed_data)} price records for {ticker}")

        except Exception as e:
            logger.error(f"Error refreshing price data for {ticker}: {e}")
            raise

    def _process_price_data(self, data: pd.DataFrame, ticker: str) -> pd.DataFrame:
        """Process raw price data, standardize columns, and validate OHLCV integrity."""
        if data.empty:
            return pd.DataFrame()

        df = data.reset_index().copy()
        if (
            "Date" not in df.columns
            and "date" not in df.columns
            and isinstance(data.index, pd.DatetimeIndex)
        ):
            df = df.rename(columns={df.columns[0]: "Date"})

        column_mapping = {
            "Date": "date",
            "Open": "open",
            "High": "high",
            "Low": "low",
            "Close": "close",
            "Volume": "volume",
        }
        df = df.rename(columns=column_mapping)

        # Reconstruct the same total-return adjusted OHLC basis as auto_adjust=True
        # from the unadjusted Close and Adj Close columns, while retaining the
        # unadjusted raw_close for split-only valuation (#60).
        raw_close_src = "close" if "close" in df.columns else None
        adj_close_col = (
            "Adj Close" if "Adj Close" in df.columns
            else ("adj_close" if "adj_close" in df.columns else None)
        )
        if raw_close_src is not None:
            raw_close = pd.to_numeric(df[raw_close_src], errors="coerce").astype(float)
            factor = pd.Series(1.0, index=df.index, dtype=float)
            if adj_close_col is not None:
                adj_close = pd.to_numeric(df[adj_close_col], errors="coerce").astype(float)
                valid_factor = (
                    raw_close.notna()
                    & (raw_close > 0)
                    & adj_close.notna()
                    & np.isfinite(adj_close)
                )
                factor.loc[valid_factor] = (
                    adj_close.loc[valid_factor] / raw_close.loc[valid_factor]
                )
            df["raw_close"] = raw_close
            for col in ("open", "high", "low"):
                if col in df.columns:
                    df[col] = (
                        pd.to_numeric(df[col], errors="coerce").astype(float)
                        * factor
                    )
            df["close"] = raw_close * factor
            if adj_close_col is not None and adj_close_col in df.columns:
                df = df.drop(columns=[adj_close_col])
        else:
            missing_close = pd.to_numeric(
                df.get("close", pd.Series(np.nan, index=df.index)), errors="coerce"
            ).astype(float)
            df["raw_close"] = missing_close
            df["close"] = missing_close

        df = df.drop(
            columns=[
                c
                for c in ("Dividends", "Stock Splits", "dividends", "stock_splits")
                if c in df.columns
            ]
        )

        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            if df["date"].dt.tz is not None:
                df["date"] = df["date"].dt.tz_localize(None)

        df["ticker"] = ticker
        df["updated_at"] = _utcnow_naive()
        df["data_source"] = "yfinance"

        df = self._validate_price_data(df, ticker)
        df = df.sort_values("date")

        return df

    @staticmethod
    def _adjusted_close_series(data: pd.DataFrame) -> pd.Series:
        """Return total-return adjusted close for overlap/split-healing checks."""
        if data is None or data.empty:
            return pd.Series(dtype=float)
        if "Adj Close" in data.columns:
            return pd.to_numeric(data["Adj Close"], errors="coerce")
        if "adj_close" in data.columns:
            return pd.to_numeric(data["adj_close"], errors="coerce")
        if "Close" in data.columns:
            return pd.to_numeric(data["Close"], errors="coerce")
        if "close" in data.columns:
            return pd.to_numeric(data["close"], errors="coerce")
        return pd.Series(np.nan, index=data.index, dtype=float)

    def _validate_price_data(self, df: pd.DataFrame, ticker: str) -> pd.DataFrame:
        """Validate price data without destructively dropping legitimate high-volume bars.

        - Drops rows with NaN / non-positive OHLC or inverted ``high < low``.
        - Logs a warning (without deleting!) on >100x median volume spikes (e.g.,
          earnings/index-rebalance days), avoiding interior return-panel holes.
        - Reconciles tiny split/dividend rounding drift (<= 0.5%) where adjusted
          ``close`` falls fractionally outside ``[low, high]``, and only drops
          genuinely corrupt bars (> 5% outside ``[low, high]``).
        - Logs a warning when single-bar returns exceed 35% (potential unadjusted split).
        """
        initial_rows = len(df)
        df = df.copy()

        price_cols = ["open", "high", "low", "close"]
        df = df.dropna(subset=price_cols)
        df = df[df["high"] >= df["low"]]

        for col in price_cols:
            df = df[df[col] > 0]

        if df.empty:
            return df

        # Warning-only on extreme volume spikes (never punch holes in return series).
        if "volume" in df.columns and len(df) > 10:
            volume_median = float(df["volume"].median())
            if volume_median > 0:
                extreme_volume_mask = df["volume"] > (volume_median * 100.0)
                if extreme_volume_mask.any():
                    logger.warning(
                        f"Observed {int(extreme_volume_mask.sum())} high-volume bars "
                        f"(>100x median) for {ticker}; retaining rows to preserve price continuity"
                    )

        # Reconcile small auto_adjust rounding drift; drop only severely corrupt bars (>5% outside).
        severe_inconsistent = (df["close"] < df["low"] * 0.95) | (df["close"] > df["high"] * 1.05)
        if severe_inconsistent.any():
            logger.warning(
                f"Removing {int(severe_inconsistent.sum())} severely inconsistent OHLC rows for {ticker}"
            )
            df = df[~severe_inconsistent]

        if not df.empty:
            minor_low = df["close"] < df["low"]
            minor_high = df["close"] > df["high"]
            if minor_low.any() or minor_high.any():
                df.loc[minor_low, "low"] = df.loc[minor_low, "close"]
                df.loc[minor_high, "high"] = df.loc[minor_high, "close"]

            # Flag potential unadjusted split/demerger cliffs for operator visibility.
            ordered_close = df.sort_values("date")["close"]
            jump_mask = detect_unadjusted_jumps(ordered_close, jump_threshold=0.35)
            if jump_mask.any():
                logger.warning(
                    f"Detected {int(jump_mask.sum())} extreme single-bar jumps (>35%) for {ticker}"
                )

        rows_removed = initial_rows - len(df)
        if rows_removed > 0:
            logger.info(f"Removed {rows_removed} invalid price records for {ticker}")

        return df

    def _delete_existing_data(self, table_name: str, ticker: str) -> None:
        """Delete all existing records for a ticker from the specified table."""
        try:
            with self._db_connection() as conn:
                if inspect(conn).has_table(table_name):
                    query = text(f"DELETE FROM {table_name} WHERE ticker = :ticker")
                    result = conn.execute(query, {"ticker": ticker})
                    logger.debug(f"Deleted {result.rowcount} existing records for {ticker}")
        except Exception as e:
            logger.error(f"Error deleting existing data for {ticker}: {e}")
            raise
