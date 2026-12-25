# trading_system/src/collectors/price_collector.py

import logging
import time
import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
from sqlalchemy import inspect, text
from src.collectors.base_collector import BaseCollector

logger = logging.getLogger(__name__)

class PriceCollector(BaseCollector):
    """
    Retrieves and stores price data from yFinance.
    
    Provides methods for incremental updates and full historical refreshes, ensuring 
    data integrity through rigorous quality validation.
    """

    def fetch_and_save(self, ticker: str) -> None:
        """
        Fetch incremental price data and persist it to the database.
        
        Retrieves the most recent date of stored data for the ticker and fetches new data 
        from yFinance starting the following day. After processing and validating the data, 
        it appends the new records to the target table.
        
        Args:
            ticker (str): The stock ticker symbol.
        """
        try:
            table_name = "daily_prices"
            latest_date = self._get_latest_date(table_name, ticker)
            
            stock = yf.Ticker(ticker)
            
            if latest_date:
                # Calculate start date for incremental fetch
                start_date = latest_date + timedelta(days=1)
                
                # Only fetch if we need recent data
                # Use > so today's data is included
                if start_date.date() > datetime.now().date():
                    logger.debug(f"No new data needed for {ticker}")
                    return
                
                logger.debug(f"Fetching incremental data for {ticker} from {start_date.date()}")
                data = stock.history(start=start_date.strftime('%Y-%m-%d'))
                
                # Remove any overlap to prevent duplicates
                if not data.empty and latest_date:
                    data = data[data.index.tz_localize(None) > latest_date]
            else:
                logger.info(f"No existing data for {ticker}, fetching full history")
                data = stock.history(period="max")

            if data.empty:
                logger.debug(f"No new price data for {ticker}")
                return

            # Process and validate data
            processed_data = self._process_price_data(data, ticker)
            if processed_data.empty:
                logger.warning(f"No valid price data after processing for {ticker}")
                return

            # Ensure schema and save
            self._ensure_table_schema(table_name, processed_data)
            required_columns = ['date', 'open', 'high', 'low', 'close', 'volume', 'ticker']
            self._save_to_database(processed_data, table_name, required_columns)
            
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

        return df.dropna(how='all')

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
    ) -> None:
        """Atomically delete existing rows for ``ticker`` and insert ``df`` in one transaction."""
        if not self._validate_dataframe(df, required_columns):
            raise ValueError(f"Invalid data for {table_name}")

        df_clean = df.copy().replace([pd.NA, pd.NaT], None).dropna(how='all')
        if df_clean.empty:
            logger.warning(f"No valid data to replace in {table_name} for {ticker}")
            return

        self._ensure_table_schema(table_name, df_clean)
        with self._db_connection() as conn:
            conn.execute(
                text(f"DELETE FROM {table_name} WHERE ticker = :ticker"),
                {"ticker": ticker},
            )
            df_clean.to_sql(
                name=table_name,
                con=conn,
                if_exists='append',
                index=False,
                method='multi',
                chunksize=500,
            )

    def refresh_data_batch(
        self,
        tickers: List[str],
        batch_size: int = 25,
        pause_seconds: float = 1.0,
    ) -> Tuple[List[str], Dict[str, str]]:
        """
        Full-refresh historical price data in throttled batches via yf.download.

        Each ticker is validated before replacement and replaced atomically inside a
        single SQL transaction so failed downloads never wipe existing history.
        """
        if not tickers:
            return [], {}
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        table_name = "daily_prices"
        required_columns = ['date', 'open', 'high', 'low', 'close', 'volume', 'ticker']
        succeeded: List[str] = []
        errors: Dict[str, str] = {}

        chunks = [tickers[i:i + batch_size] for i in range(0, len(tickers), batch_size)]
        for chunk_idx, chunk_tickers in enumerate(chunks):
            try:
                batch_df = yf.download(
                    tickers=chunk_tickers,
                    period='max',
                    group_by='ticker',
                    auto_adjust=True,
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

                        processed_data = self._process_price_data(data, ticker)
                        if processed_data.empty:
                            logger.warning(
                                f"No valid price data after processing for {ticker}; preserving existing rows"
                            )
                            errors[ticker] = "No valid price rows after validation"
                            continue

                        self._replace_ticker_data(
                            processed_data, table_name, ticker, required_columns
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
    ) -> Tuple[List[str], Dict[str, str]]:
        """
        Fetch and store price data in batches via yf.download with throttling between chunks.

        Groups tickers needing full history separately from tickers needing incremental
        updates, skips already up-to-date tickers, detects corporate-action price
        restatements (splits/bonuses/dividends) by overlapping the latest stored date,
        and automatically triggers a full refresh for any affected ticker.

        Returns:
            Tuple of (succeeded_tickers, errors_by_ticker).
        """
        if not tickers:
            return [], {}
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        table_name = "daily_prices"
        required_columns = ['date', 'open', 'high', 'low', 'close', 'volume', 'ticker']
        succeeded: List[str] = []
        errors: Dict[str, str] = {}

        full_history: List[str] = []
        incremental: List[Tuple[str, datetime, Optional[float]]] = []
        today = datetime.now().date()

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

        jobs = []
        for i in range(0, len(full_history), batch_size):
            chunk = full_history[i:i + batch_size]
            jobs.append((chunk, {}, None))
        for i in range(0, len(incremental), batch_size):
            chunk_items = incremental[i:i + batch_size]
            # Overlap latest_date by 1 bar when auto_heal_splits is enabled so we can
            # compare the stored close against Yahoo's newly adjusted close.
            min_start = min(
                item[1] if auto_heal_splits else item[1] + timedelta(days=1)
                for item in chunk_items
            )
            latest_map = {item[0]: (item[1], item[2]) for item in chunk_items}
            chunk_tickers = [item[0] for item in chunk_items]
            jobs.append((chunk_tickers, {'start': min_start.strftime('%Y-%m-%d')}, latest_map))

        split_heal_tickers: List[str] = []

        for job_idx, (chunk_tickers, dl_kwargs, latest_map) in enumerate(jobs):
            try:
                batch_df = yf.download(
                    tickers=chunk_tickers,
                    period='max' if latest_map is None else None,
                    group_by='ticker',
                    auto_adjust=True,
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
                        if latest_map is not None and not data.empty:
                            latest_date, stored_close = latest_map[ticker]
                            idx = data.index
                            if getattr(idx, 'tz', None) is not None:
                                idx = idx.tz_localize(None)

                            if auto_heal_splits and stored_close and stored_close > 0:
                                overlap_rows = data[idx == latest_date]
                                if not overlap_rows.empty and 'Close' in overlap_rows.columns:
                                    fetched_close = float(overlap_rows['Close'].iloc[-1])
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

                        if data.empty:
                            logger.debug(f"No new price data for {ticker}")
                            succeeded.append(ticker)
                            continue

                        processed_data = self._process_price_data(data, ticker)
                        if processed_data.empty:
                            logger.warning(f"No valid price data after processing for {ticker}")
                            succeeded.append(ticker)
                            continue

                        self._ensure_table_schema(table_name, processed_data)
                        self._save_to_database(processed_data, table_name, required_columns)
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
            )
            succeeded.extend(healed_ok)
            errors.update(healed_errs)

        return succeeded, errors

    def refresh_data(self, ticker: str) -> None:
        """
        Refresh the complete historical price data for a ticker.
        
        Retrieves the entire historical dataset from yFinance, processes and validates the data, 
        and atomically replaces any existing records in the database associated with the ticker.
        
        Args:
            ticker (str): The stock ticker symbol.
        """
        try:
            table_name = "daily_prices"
            
            # Fetch complete history
            stock = yf.Ticker(ticker)
            data = stock.history(period='max')

            if data.empty:
                logger.warning(f"No historical data available for {ticker}")
                return

            # Process data
            processed_data = self._process_price_data(data, ticker)
            if processed_data.empty:
                logger.warning(f"No valid data after processing for {ticker}")
                return

            required_columns = ['date', 'open', 'high', 'low', 'close', 'volume', 'ticker']
            self._replace_ticker_data(processed_data, table_name, ticker, required_columns)
            
            logger.info(f"Successfully refreshed {len(processed_data)} price records for {ticker}")

        except Exception as e:
            logger.error(f"Error refreshing price data for {ticker}: {e}")
            raise

    def _process_price_data(self, data: pd.DataFrame, ticker: str) -> pd.DataFrame:
        """
        Process raw price data and enforce quality standards.
        
        Standardizes column names, enriches the data with metadata, and performs validations 
        to remove anomalies. The resulting data is chronologically sorted.
        
        Args:
            data (pd.DataFrame): Raw price data retrieved from yFinance.
            ticker (str): The stock ticker symbol.
        
        Returns:
            pd.DataFrame: The cleaned and processed price data.
        """
        if data.empty:
            return pd.DataFrame()
        
        df = data.reset_index().copy()
        
        # Standardize column names
        column_mapping = {
            'Date': 'date',
            'Open': 'open', 
            'High': 'high',
            'Low': 'low',
            'Close': 'close',
            'Volume': 'volume'
        }
        df = df.rename(columns=column_mapping)

        # Normalize timestamps to timezone-naive so SQLite stores consistent dates
        # without shifting local exchange calendar dates to UTC.
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'])
            if df['date'].dt.tz is not None:
                df['date'] = df['date'].dt.tz_localize(None)
        
        # Add metadata
        df['ticker'] = ticker
        df['updated_at'] = datetime.now()
        df['data_source'] = 'yfinance'
        
        # Data quality validation
        df = self._validate_price_data(df, ticker)
        
        # Sort by date
        df = df.sort_values('date')
        
        return df

    def _validate_price_data(self, df: pd.DataFrame, ticker: str) -> pd.DataFrame:
        """
        Validate price data and eliminate erroneous records.
        
        Checks for missing, zero, or negative values in price columns; ensures logical consistency 
        (e.g., high not less than low); and removes records with abnormal volume spikes.
        
        Args:
            df (pd.DataFrame): The DataFrame containing price data.
            ticker (str): The stock ticker symbol.
        
        Returns:
            pd.DataFrame: The validated DataFrame with invalid records removed.
        """
        initial_rows = len(df)
        
        # Remove rows with invalid prices
        price_cols = ['open', 'high', 'low', 'close']
        df = df.dropna(subset=price_cols)
        
        # Remove rows where high < low (data error)
        df = df[df['high'] >= df['low']]
        
        # Remove rows with zero or negative prices
        for col in price_cols:
            df = df[df[col] > 0]
        
        # Remove rows with extremely high volume spikes (potential data errors)
        if 'volume' in df.columns and len(df) > 10:
            volume_median = df['volume'].median()
            volume_threshold = volume_median * 100  # 100x median volume
            extreme_volume_mask = df['volume'] > volume_threshold
            if extreme_volume_mask.any():
                logger.warning(f"Removing {extreme_volume_mask.sum()} rows with extreme volume for {ticker}")
                df = df[~extreme_volume_mask]
        
        # Check for price consistency (close should be between low and high)
        inconsistent_mask = (df['close'] < df['low']) | (df['close'] > df['high'])
        if inconsistent_mask.any():
            logger.warning(f"Removing {inconsistent_mask.sum()} rows with inconsistent prices for {ticker}")
            df = df[~inconsistent_mask]
        
        rows_removed = initial_rows - len(df)
        if rows_removed > 0:
            logger.info(f"Removed {rows_removed} invalid price records for {ticker}")
        
        return df

    def _delete_existing_data(self, table_name: str, ticker: str) -> None:
        """
        Delete all existing records for a ticker from the specified table.
        
        Executes a delete operation within a transactional scope and logs the number of records removed.
        
        Args:
            table_name (str): The name of the database table.
            ticker (str): The stock ticker symbol.
        """
        try:
            with self._db_connection() as conn:
                from sqlalchemy import inspect
                if inspect(conn).has_table(table_name):
                    from sqlalchemy import text
                    query = text(f"DELETE FROM {table_name} WHERE ticker = :ticker")
                    result = conn.execute(query, {"ticker": ticker})
                    deleted_count = result.rowcount
                    logger.debug(f"Deleted {deleted_count} existing records for {ticker}")
        except Exception as e:
            logger.error(f"Error deleting existing data for {ticker}: {e}")
            raise