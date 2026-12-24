"""Repository for historical market price queries."""

import logging
from typing import List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, text

from src.data.cache import TTLCache
from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor

DEFAULT_PRICE_COLUMNS = ["date", "open", "high", "low", "close", "volume"]


class PriceRepository:
    """Provides historical OHLCV price data via an injected ``QueryExecutor``.

    Args:
        executor: Shared ``QueryExecutor`` backed by a caller-managed ``Engine``.
        cache: Optional ``TTLCache``. When shared across strategies, duplicate
            price queries hit memory instead of SQLite. Pass ``None`` to bypass
            caching (useful in tests, workers, or load-once batch runs).
        logger: Optional logger instance.
    """

    def __init__(
        self,
        executor: QueryExecutor,
        cache: Optional[TTLCache] = None,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.executor = executor
        self.cache = cache
        self.logger = logger or logging.getLogger(__name__)

    def get_historical_prices(
        self,
        tickers: Union[str, List[str]],
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        columns: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """Retrieve historical price data for one or more tickers.

        Returns:
            DataFrame indexed by ``date`` (single ticker) or
            ``MultiIndex(['ticker', 'date'])`` (multiple tickers), sorted ascending.
        """
        selected_cols = list(columns) if columns is not None else list(DEFAULT_PRICE_COLUMNS)
        cache_key = (
            f"prices_{tickers}_{lookback}_{data_source}_{from_date}_{to_date}_"
            f"{','.join(selected_cols)}"
        )

        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                self.logger.debug("Using cached price data")
                # Return a copy so strategy mutations (e.g., adding indicator columns)
                # cannot corrupt the shared cache entry.
                return cached.copy()

        try:
            if isinstance(tickers, str):
                df = self._fetch_single_ticker_prices(
                    tickers, lookback, data_source, from_date, to_date, selected_cols
                )
            else:
                df = self._fetch_multiple_ticker_prices(
                    tickers, lookback, data_source, from_date, to_date, selected_cols
                )
        except DataRetrievalError:
            raise
        except Exception as e:
            self.logger.error(f"Error retrieving price data: {e}")
            raise DataRetrievalError(f"Failed to retrieve price data: {e}") from e

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df

    def _fetch_single_ticker_prices(
        self,
        ticker: str,
        lookback: Optional[int],
        data_source: str,
        from_date: Optional[str],
        to_date: Optional[str],
        columns: List[str],
    ) -> pd.DataFrame:
        column_str = ", ".join(columns)
        params = {"ticker": ticker, "data_source": data_source}

        base_query = f"""
            SELECT {column_str}
            FROM daily_prices
            WHERE ticker = :ticker AND data_source = :data_source
        """
        if from_date:
            base_query += " AND date >= :from_date"
            params["from_date"] = from_date
        if to_date:
            base_query += " AND date <= :to_date"
            params["to_date"] = to_date

        use_lookback_desc = not from_date and not to_date and bool(lookback)
        if use_lookback_desc:
            base_query += " ORDER BY date DESC LIMIT :lookback"
            params["lookback"] = lookback
        else:
            base_query += " ORDER BY date ASC"

        df = self.executor.execute(text(base_query), params)

        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")
            if use_lookback_desc:
                df = df.sort_index()

        return df

    def _fetch_multiple_ticker_prices(
        self,
        tickers: List[str],
        lookback: Optional[int],
        data_source: str,
        from_date: Optional[str],
        to_date: Optional[str],
        columns: List[str],
    ) -> pd.DataFrame:
        query_columns = columns if "ticker" in columns else columns + ["ticker"]
        column_str = ", ".join(query_columns)

        batch_size = 100
        all_dfs: List[pd.DataFrame] = []

        for i in range(0, len(tickers), batch_size):
            batch_tickers = tickers[i : i + batch_size]
            params = {"tickers": batch_tickers, "data_source": data_source}

            base_query = f"""
                SELECT {column_str}
                FROM daily_prices
                WHERE ticker IN :tickers AND data_source = :data_source
            """
            if from_date:
                base_query += " AND date >= :from_date"
                params["from_date"] = from_date
            if to_date:
                base_query += " AND date <= :to_date"
                params["to_date"] = to_date

            base_query += " ORDER BY ticker, date ASC"

            query = text(base_query).bindparams(bindparam("tickers", expanding=True))
            batch_df = self.executor.execute(query, params)
            if not batch_df.empty:
                all_dfs.append(batch_df)

        if not all_dfs:
            return pd.DataFrame()

        df = pd.concat(all_dfs, ignore_index=True)

        # Apply lookback per ticker without deprecated groupby().apply()
        if not from_date and not to_date and lookback:
            df = df.groupby("ticker", group_keys=False).tail(lookback)

        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            if "ticker" in df.columns:
                df = df.set_index(["ticker", "date"]).sort_index()

        return df
