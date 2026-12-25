"""Repository for company metadata and financial statement queries.

Only value/fundamental strategies need this repository — technical strategies
depend solely on PriceRepository (Interface Segregation Principle).
"""

import logging
from typing import List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, text

from src.data.cache import TTLCache
from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor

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
        filing_lag_days: int = 0,
    ) -> None:
        self.executor = executor
        self.cache = cache
        self.logger = logger or logging.getLogger(__name__)
        self.filing_lag_days = max(0, int(filing_lag_days))

    def get_company_info(
        self,
        tickers: Union[str, List[str]],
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
        cache_key = f"company_info_{tickers}_{data_source}_{columns}"
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        column_str = ", ".join(list(columns) + ["ticker"]) if columns else "*"

        if isinstance(tickers, str):
            query = text(f"""
                SELECT {column_str}
                FROM company_info
                WHERE ticker = :ticker AND data_source = :data_source
                ORDER BY updated_at DESC LIMIT 1
            """)
            params = {"ticker": tickers, "data_source": data_source}
        else:
            query = text(f"""
                SELECT {column_str}
                FROM company_info
                WHERE ticker IN :tickers AND data_source = :data_source
                ORDER BY ticker, updated_at DESC
            """).bindparams(bindparam("tickers", expanding=True))
            params = {"tickers": tickers, "data_source": data_source}

        df = self.executor.execute(query, params)
        if df.empty:
            raise DataRetrievalError(f"No company info found for {tickers}")

        if isinstance(tickers, str):
            result: Union[pd.Series, pd.DataFrame] = df.iloc[0]
        else:
            result = (
                df.sort_values(["ticker", "updated_at"], ascending=[True, False])
                .groupby("ticker")
                .first()
            )

        if self.cache is not None:
            self.cache.set(cache_key, result.copy())

        return result

    def get_financials(
        self,
        tickers: Union[str, List[str]],
        statement_type: str,
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        columns: Optional[List[str]] = None,
        filing_lag_days: Optional[int] = None,
    ) -> pd.DataFrame:
        """Retrieve financial statement rows for one or more tickers.

        Args:
            tickers: Single ticker or list of tickers.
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
        lag_days = self.filing_lag_days if filing_lag_days is None else max(0, int(filing_lag_days))
        cache_key = (
            f"financials_{tickers}_{statement_type}_{lookback}_{data_source}_{columns}_{lag_days}"
        )
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        if statement_type not in VALID_STATEMENTS:
            raise ValueError(f"Invalid statement type: {statement_type}")

        column_str = (
            ", ".join(list(columns) + ["ticker", "date"]) if columns else "*"
        )

        if isinstance(tickers, str):
            if lookback:
                query = text(f"""
                    SELECT {column_str}
                    FROM {statement_type}
                    WHERE ticker = :ticker AND data_source = :data_source
                    ORDER BY date DESC LIMIT :lookback
                """)
                params = {
                    "ticker": tickers,
                    "data_source": data_source,
                    "lookback": lookback,
                }
            else:
                query = text(f"""
                    SELECT {column_str}
                    FROM {statement_type}
                    WHERE ticker = :ticker AND data_source = :data_source
                    ORDER BY date ASC
                """)
                params = {"ticker": tickers, "data_source": data_source}
        else:
            query = text(f"""
                SELECT {column_str}
                FROM {statement_type}
                WHERE ticker IN :tickers AND data_source = :data_source
                ORDER BY ticker, date ASC
            """).bindparams(bindparam("tickers", expanding=True))
            params = {"tickers": tickers, "data_source": data_source}

        df = self.executor.execute(query, params)

        if not df.empty:
            df = _coerce_numeric_columns(df)
            df["date"] = pd.to_datetime(df["date"])
            if lag_days > 0:
                df["date"] = df["date"] + pd.Timedelta(days=lag_days)
            if isinstance(tickers, list):
                df = df.set_index(["ticker", "date"]).sort_index()
                if lookback:
                    df = df.groupby(level=0, group_keys=False).tail(lookback)
            else:
                df = df.set_index("date").sort_index()
                if lookback:
                    df = df.tail(lookback)

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df
