"""Repository for historical market price queries."""

from collections.abc import Iterable
import logging
from typing import Any, Dict, List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, inspect, text

from src.data._sql_utils import (
    normalize_date_bounds,
    normalize_tickers,
    validate_and_quote_columns,
)
from src.data.cache import TTLCache
from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor

DEFAULT_PRICE_COLUMNS = ["date", "open", "high", "low", "close", "volume"]
ALLOWED_PRICE_COLUMNS = tuple(DEFAULT_PRICE_COLUMNS) + ("raw_close",)
_CORPORATE_ACTION_COLUMNS = [
    "ticker",
    "ex_date",
    "action_type",
    "value",
    "data_source",
    "updated_at",
]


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
        tickers: Union[str, Iterable[str]],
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
        is_multi, ticker_list = normalize_tickers(tickers)
        if not ticker_list:
            return pd.DataFrame()

        norm_from, norm_to = normalize_date_bounds(from_date, to_date)
        normalized_ticker_key = (
            tuple(sorted(set(ticker_list))) if is_multi else ticker_list[0]
        )
        cache_key = (
            "prices",
            is_multi,
            normalized_ticker_key,
            lookback,
            data_source,
            norm_from,
            norm_to,
            tuple(selected_cols),
        )

        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                self.logger.debug("Using cached price data")
                # Return a copy so strategy mutations (e.g., adding indicator columns)
                # cannot corrupt the shared cache entry.
                return cached.copy()

        try:
            if not is_multi:
                df = self._fetch_single_ticker_prices(
                    ticker_list[0],
                    lookback,
                    data_source,
                    norm_from,
                    norm_to,
                    selected_cols,
                )
            else:
                df = self._fetch_multiple_ticker_prices(
                    list(dict.fromkeys(ticker_list)),
                    lookback,
                    data_source,
                    norm_from,
                    norm_to,
                    selected_cols,
                )
        except DataRetrievalError:
            raise
        except Exception as e:
            self.logger.error(f"Error retrieving price data: {e}")
            raise DataRetrievalError(f"Failed to retrieve price data: {e}") from e

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df

    def get_corporate_actions(
        self,
        tickers: Union[str, Iterable[str]],
        action_type: Optional[str] = None,
    ) -> pd.DataFrame:
        """Return stored dividend/split corporate actions for ``tickers``.

        Returns an empty DataFrame with canonical columns when the
        ``corporate_actions`` table has not yet been created.
        """
        is_multi, ticker_list = normalize_tickers(tickers)
        if not ticker_list:
            return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)

        try:
            with self.executor.engine.connect() as conn:
                if not inspect(conn).has_table("corporate_actions"):
                    return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)
                available_cols = {
                    c["name"] for c in inspect(conn).get_columns("corporate_actions")
                }
        except Exception:
            return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)
        required_cols = {"ticker", "ex_date", "action_type", "value"}
        if not required_cols.issubset(available_cols):
            return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)
        selected = [
            "ticker",
            "ex_date",
            "action_type",
            "value",
            "data_source" if "data_source" in available_cols else "NULL AS data_source",
            "updated_at" if "updated_at" in available_cols else "NULL AS updated_at",
        ]

        unique_tickers = list(dict.fromkeys(ticker_list))
        parts: List[pd.DataFrame] = []
        batch_size = 100
        try:
            for i in range(0, len(unique_tickers), batch_size):
                batch = unique_tickers[i : i + batch_size]
                params: Dict[str, Any] = {"tickers": batch}
                where = "ticker IN :tickers"
                if action_type is not None:
                    where += " AND action_type = :action_type"
                    params["action_type"] = str(action_type)
                query = text(
                    f"""
                    SELECT {", ".join(selected)}
                    FROM corporate_actions
                    WHERE {where}
                    ORDER BY ticker, ex_date, action_type
                    """
                ).bindparams(bindparam("tickers", expanding=True))
                part = self.executor.execute(query, params)
                if not part.empty:
                    parts.append(part)
        except DataRetrievalError:
            return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)

        if not parts:
            return pd.DataFrame(columns=_CORPORATE_ACTION_COLUMNS)

        df = pd.concat(parts, ignore_index=True)
        df["ex_date"] = pd.to_datetime(df["ex_date"], errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        return df.sort_values(
            ["ticker", "ex_date", "action_type"], kind="mergesort"
        ).reset_index(drop=True)

    def _fetch_single_ticker_prices(
        self,
        ticker: str,
        lookback: Optional[int],
        data_source: str,
        norm_from: Optional[str],
        norm_to: Optional[tuple],
        columns: List[str],
    ) -> pd.DataFrame:
        # Always fetch 'date' internally so indexing works even when columns omits it (#83)
        extra = ("date",) if "date" not in columns else ()
        column_str, _ = validate_and_quote_columns(columns, extra=extra)
        params: Dict[str, Any] = {"ticker": ticker, "data_source": data_source}

        base_query = f"""
            SELECT {column_str}
            FROM daily_prices
            WHERE ticker = :ticker AND data_source = :data_source
        """
        if norm_from is not None:
            base_query += " AND date >= :from_date"
            params["from_date"] = norm_from
        if norm_to is not None:
            to_op, to_val = norm_to
            base_query += f" AND date {to_op} :to_date"
            params["to_date"] = to_val

        use_lookback_desc = lookback is not None and lookback > 0
        if use_lookback_desc and lookback is not None:
            base_query += " ORDER BY date DESC LIMIT :lookback"
            params["lookback"] = int(lookback)
        else:
            base_query += " ORDER BY date ASC"

        df = self.executor.execute(text(base_query), params)

        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            df = df.set_index("date")
            if use_lookback_desc:
                df = df.sort_index()
            keep_cols = [c for c in columns if c != "date" and c in df.columns]
            if keep_cols:
                df = df[keep_cols]

        return df

    def _fetch_multiple_ticker_prices(
        self,
        tickers: List[str],
        lookback: Optional[int],
        data_source: str,
        norm_from: Optional[str],
        norm_to: Optional[tuple],
        columns: List[str],
    ) -> pd.DataFrame:
        extra_cols = tuple(c for c in ("ticker", "date") if c not in columns)
        column_str, _ = validate_and_quote_columns(columns, extra=extra_cols)

        batch_size = 100
        all_dfs: List[pd.DataFrame] = []
        use_sql_lookback = lookback is not None and lookback > 0

        for i in range(0, len(tickers), batch_size):
            batch_tickers = tickers[i : i + batch_size]
            params: Dict[str, Any] = {"tickers": batch_tickers, "data_source": data_source}

            where_clauses = ["ticker IN :tickers", "data_source = :data_source"]
            if norm_from is not None:
                where_clauses.append("date >= :from_date")
                params["from_date"] = norm_from
            if norm_to is not None:
                to_op, to_val = norm_to
                where_clauses.append(f"date {to_op} :to_date")
                params["to_date"] = to_val
            where_sql = " AND ".join(where_clauses)

            if use_sql_lookback and lookback is not None:
                params["lookback"] = int(lookback)
                base_query = f"""
                    SELECT {column_str}
                    FROM (
                        SELECT {column_str},
                               ROW_NUMBER() OVER (
                                   PARTITION BY ticker ORDER BY date DESC
                               ) AS _rn
                        FROM daily_prices
                        WHERE {where_sql}
                    ) sub
                    WHERE _rn <= :lookback
                    ORDER BY ticker, date ASC
                """
            else:
                base_query = f"""
                    SELECT {column_str}
                    FROM daily_prices
                    WHERE {where_sql}
                    ORDER BY ticker, date ASC
                """

            query = text(base_query).bindparams(bindparam("tickers", expanding=True))
            batch_df = self.executor.execute(query, params)
            if not batch_df.empty:
                all_dfs.append(batch_df)

        if not all_dfs:
            return pd.DataFrame()

        df = pd.concat(all_dfs, ignore_index=True)

        if not df.empty and "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"])
            if "ticker" in df.columns:
                df = df.set_index(["ticker", "date"]).sort_index()
            keep_cols = [c for c in columns if c not in ("ticker", "date") and c in df.columns]
            if keep_cols:
                df = df[keep_cols]

        return df
