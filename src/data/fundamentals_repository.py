"""Repository for company metadata and financial statement queries.

Only value/fundamental strategies need this repository — technical strategies
depend solely on PriceRepository (Interface Segregation Principle).
"""

from collections.abc import Iterable
import logging
from typing import Dict, List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, inspect, text

from src.data._sql_utils import (
    normalize_tickers,
    validate_and_quote_columns,
)
from src.data.cache import TTLCache
from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor
from src.data.fundamental_utils import reconcile_split_adjusted_shares

VALID_STATEMENTS = frozenset({"balance_sheet", "income_statement", "cash_flow"})
_FINANCIAL_METADATA_COLS = frozenset({"ticker", "date", "updated_at", "data_source"})


def _coerce_numeric_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Coerce legacy SQLite VARCHAR financial columns to numeric float dtype.

    Preserves metadata columns and genuinely textual columns whose non-null
    values cannot be parsed as numbers.
    """
    for col in df.columns:
        if col in _FINANCIAL_METADATA_COLS:
            continue
        if df[col].dtype == object:
            converted = pd.to_numeric(df[col], errors="coerce")
            if df[col].notna().sum() == 0 or converted.notna().any():
                df[col] = converted
    return df


class FundamentalsRepository:
    """Provides company info and financial statement data via ``QueryExecutor``."""

    def __init__(
        self,
        executor: QueryExecutor,
        cache: Optional[TTLCache] = None,
        logger: Optional[logging.Logger] = None,
        filing_lag_days: int = 60,
    ) -> None:
        self.executor = executor
        self.cache = cache
        self.logger = logger or logging.getLogger(__name__)
        self.filing_lag_days = max(0, int(filing_lag_days))

    def get_company_info(
        self,
        tickers: Union[str, Iterable[str]],
        data_source: str = "yfinance",
        columns: Optional[List[str]] = None,
    ) -> Union[pd.Series, pd.DataFrame]:
        """Retrieve latest company info snapshot for one or more tickers.

        Returns:
            ``pd.Series`` for a single ticker, or ``pd.DataFrame`` indexed by
            ``ticker`` for multiple tickers.

        Raises:
            DataRetrievalError: If no matching company info rows exist.
        """
        is_multi, ticker_list = normalize_tickers(tickers)
        if not ticker_list:
            raise DataRetrievalError(f"No company info found for {tickers}")

        cols_tuple = tuple(columns) if columns is not None else None
        ticker_key = tuple(sorted(set(ticker_list))) if is_multi else ticker_list[0]
        cache_key = ("company_info", is_multi, ticker_key, data_source, cols_tuple)
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        drop_updated_at = False
        if columns is not None:
            extra_cols = ["ticker"]
            if is_multi and "updated_at" not in columns:
                extra_cols.append("updated_at")
                drop_updated_at = True
            column_str, _ = validate_and_quote_columns(columns, extra=extra_cols)
        else:
            column_str = "*"

        if not is_multi:
            query = text(f"""
                SELECT {column_str}
                FROM company_info
                WHERE ticker = :ticker AND data_source = :data_source
                ORDER BY updated_at DESC LIMIT 1
            """)
            df = self.executor.execute(
                query, {"ticker": ticker_list[0], "data_source": data_source}
            )
        else:
            unique_tickers = list(dict.fromkeys(ticker_list))
            batch_size = 100
            parts: List[pd.DataFrame] = []
            for i in range(0, len(unique_tickers), batch_size):
                batch = unique_tickers[i : i + batch_size]
                query = text(f"""
                    SELECT {column_str}
                    FROM company_info
                    WHERE ticker IN :tickers AND data_source = :data_source
                    ORDER BY ticker, updated_at DESC
                """).bindparams(bindparam("tickers", expanding=True))
                part = self.executor.execute(
                    query, {"tickers": batch, "data_source": data_source}
                )
                if not part.empty:
                    parts.append(part)
            df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()

        if df.empty:
            raise DataRetrievalError(f"No company info found for {tickers}")

        if not is_multi:
            result: Union[pd.Series, pd.DataFrame] = df.iloc[0]
        else:
            # Keep the single latest snapshot row verbatim per ticker so NULL fields
            # in a newer snapshot are never silently backfilled with stale values.
            df = df.sort_values(
                ["ticker", "updated_at"], ascending=[True, False], kind="mergesort"
            )
            result = df.drop_duplicates(subset=["ticker"], keep="first").set_index(
                "ticker"
            )
            if drop_updated_at and "updated_at" in result.columns:
                result = result.drop(columns=["updated_at"])

        if self.cache is not None:
            self.cache.set(cache_key, result.copy())

        return result

    def get_financials(
        self,
        tickers: Union[str, Iterable[str]],
        statement_type: str,
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        columns: Optional[List[str]] = None,
        filing_lag_days: Optional[int] = None,
    ) -> pd.DataFrame:
        """Retrieve financial statement rows for one or more tickers.

        Args:
            tickers: Single ticker or iterable of tickers.
            statement_type: One of ``'balance_sheet'``, ``'income_statement'``,
                or ``'cash_flow'``.
            lookback: Optional max number of most-recent periods per ticker.
            data_source: Source identifier stored in the table.
            columns: Optional subset of columns to retrieve.
            filing_lag_days: Optional calendar-day reporting lag added to
                statement dates (e.g., 60 days for SEBI annual filings) to
                prevent lookahead bias in historical backtests.

        Raises:
            ValueError: If ``statement_type`` is not recognized.
        """
        if statement_type not in VALID_STATEMENTS:
            raise ValueError(f"Invalid statement type: {statement_type}")

        is_multi, ticker_list = normalize_tickers(tickers)
        if not ticker_list:
            return pd.DataFrame()

        lag_days = (
            self.filing_lag_days
            if filing_lag_days is None
            else max(0, int(filing_lag_days))
        )
        cols_tuple = tuple(columns) if columns is not None else None
        ticker_key = tuple(sorted(set(ticker_list))) if is_multi else ticker_list[0]
        cache_key = (
            "financials",
            is_multi,
            ticker_key,
            statement_type,
            lookback,
            data_source,
            cols_tuple,
            lag_days,
        )
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        if columns is not None:
            column_str, _ = validate_and_quote_columns(
                columns, extra=("ticker", "date")
            )
        else:
            column_str = "*"

        if not is_multi:
            if lookback:
                query = text(f"""
                    SELECT {column_str}
                    FROM {statement_type}
                    WHERE ticker = :ticker AND data_source = :data_source
                    ORDER BY date DESC LIMIT :lookback
                """)
                params = {
                    "ticker": ticker_list[0],
                    "data_source": data_source,
                    "lookback": int(lookback),
                }
            else:
                query = text(f"""
                    SELECT {column_str}
                    FROM {statement_type}
                    WHERE ticker = :ticker AND data_source = :data_source
                    ORDER BY date ASC
                """)
                params = {"ticker": ticker_list[0], "data_source": data_source}
            df = self.executor.execute(query, params)
        else:
            unique_tickers = list(dict.fromkeys(ticker_list))
            batch_size = 100
            parts: List[pd.DataFrame] = []
            for i in range(0, len(unique_tickers), batch_size):
                batch = unique_tickers[i : i + batch_size]
                query = text(f"""
                    SELECT {column_str}
                    FROM {statement_type}
                    WHERE ticker IN :tickers AND data_source = :data_source
                    ORDER BY ticker, date ASC
                """).bindparams(bindparam("tickers", expanding=True))
                part = self.executor.execute(
                    query, {"tickers": batch, "data_source": data_source}
                )
                if not part.empty:
                    parts.append(part)
            df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()

        if not df.empty:
            df = _coerce_numeric_columns(df)
            df["date"] = pd.to_datetime(df["date"])
            df = self._reconcile_statement_splits(df, ticker_list)
            if lag_days > 0:
                df["date"] = df["date"] + pd.Timedelta(days=lag_days)
            if is_multi:
                df = df.set_index(["ticker", "date"]).sort_index()
                if lookback:
                    df = df.groupby(level=0, group_keys=False).tail(int(lookback))
            else:
                df = df.set_index("date").sort_index()
                if lookback:
                    df = df.tail(int(lookback))

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df

    def _reconcile_statement_splits(
        self,
        df: pd.DataFrame,
        tickers: List[str],
    ) -> pd.DataFrame:
        """Apply split-basis share/EPS reconciliation when actions are available."""
        relevant = {
            "ordinary_shares_number",
            "share_issued",
            "diluted_average_shares",
            "basic_average_shares",
            "diluted_eps",
            "basic_eps",
        }
        if not any(col in df.columns for col in relevant):
            return df
        splits = self._get_split_actions(tickers)
        if splits is None or splits.empty:
            return df
        ref_shares = self._get_reference_shares(tickers)
        return reconcile_split_adjusted_shares(
            df, splits, reference_shares=ref_shares or None
        )

    def _get_reference_shares(self, tickers: List[str]) -> Dict[str, float]:
        """Load latest ``company_info.sharesoutstanding`` as post-split reference."""
        ref: Dict[str, float] = {}
        try:
            with self.executor.engine.connect() as conn:
                if not inspect(conn).has_table("company_info"):
                    return ref
                cols = {c["name"] for c in inspect(conn).get_columns("company_info")}
        except Exception:
            return ref
        if "sharesoutstanding" not in cols or "ticker" not in cols:
            return ref
        sel = "ticker, sharesoutstanding" + (", updated_at" if "updated_at" in cols else "")
        unique_tickers = list(dict.fromkeys(tickers))
        parts: List[pd.DataFrame] = []
        try:
            for i in range(0, len(unique_tickers), 100):
                batch = unique_tickers[i : i + 100]
                q = text(
                    f"SELECT {sel} FROM company_info WHERE ticker IN :tickers"
                ).bindparams(bindparam("tickers", expanding=True))
                part = self.executor.execute(q, {"tickers": batch})
                if not part.empty:
                    parts.append(part)
        except DataRetrievalError:
            return ref
        if not parts:
            return ref
        ci = pd.concat(parts, ignore_index=True)
        if "updated_at" in ci.columns:
            ci = ci.sort_values(["ticker", "updated_at"], ascending=[True, False])
        ci = ci.drop_duplicates(subset=["ticker"], keep="first")
        for _, row in ci[["ticker", "sharesoutstanding"]].dropna().iterrows():
            val = pd.to_numeric(row["sharesoutstanding"], errors="coerce")
            if pd.notna(val) and float(val) > 0:
                ref[str(row["ticker"])] = float(val)
        return ref

    def _get_split_actions(self, tickers: List[str]) -> Optional[pd.DataFrame]:
        try:
            with self.executor.engine.connect() as conn:
                if not inspect(conn).has_table("corporate_actions"):
                    return None
                available = {
                    c["name"] for c in inspect(conn).get_columns("corporate_actions")
                }
        except Exception:
            return None
        if not {"ticker", "ex_date", "value"}.issubset(available):
            return None
        has_action_type = "action_type" in available
        action_expr = "action_type" if has_action_type else "'split' AS action_type"
        action_filter = (
            " AND lower(action_type) LIKE '%split%'" if has_action_type else ""
        )

        rows: List[pd.DataFrame] = []
        unique_tickers = list(dict.fromkeys(tickers))
        try:
            for i in range(0, len(unique_tickers), 100):
                batch = unique_tickers[i : i + 100]
                query = text(
                    f"""
                    SELECT ticker, ex_date, {action_expr}, value
                    FROM corporate_actions
                    WHERE ticker IN :tickers
                      {action_filter}
                    """
                ).bindparams(bindparam("tickers", expanding=True))
                part = self.executor.execute(query, {"tickers": batch})
                if not part.empty:
                    rows.append(part)
        except DataRetrievalError:
            return None
        if not rows:
            return None
        return pd.concat(rows, ignore_index=True)
