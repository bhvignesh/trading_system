# trading_system/src/collectors/statements_collector.py

from datetime import timedelta
import logging
import math
from typing import Any, Callable, Dict, List, Optional

import pandas as pd
from sqlalchemy import inspect, text
from tenacity import retry, stop_after_attempt, wait_exponential
import yfinance as yf

from src.collectors.base_collector import BaseCollector, _utcnow_naive

logger = logging.getLogger(__name__)


class StatementsCollector(BaseCollector):
    """Collect financial statements using yfinance and store them in the database."""

    def __init__(self, db_engine, cooldown_days: int = 30):
        super().__init__(db_engine)
        self.cooldown_days = max(0, int(cooldown_days))
        self.financial_statements = [
            ("balance_sheet", lambda stock: stock.balance_sheet),
            ("income_statement", lambda stock: stock.income_stmt),
            ("cash_flow", lambda stock: stock.cash_flow),
        ]

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def _fetch_raw_statement(self, ticker: str, fetch_function: Callable) -> Optional[pd.DataFrame]:
        """Fetch raw financial statement from Yahoo Finance with retry on network errors only."""
        stock = yf.Ticker(ticker)
        return fetch_function(stock)

    def fetch_financial_statement(
        self,
        ticker: str,
        statement_type: str,
        fetch_function: Callable,
        force: bool = False,
    ) -> None:
        """Fetch and persist new financial statement periods with fetch-freshness cooldown.

        Uses ``MAX(updated_at)`` (when we last queried Yahoo) for the freshness cooldown
        so annual statements with fiscal year-end ``YYYY-03-31`` are NOT re-fetched every
        single day for 10.5 months. Uses ``MAX(date)`` strictly to deduplicate fiscal periods.
        """
        try:
            table_name = statement_type.lower()

            if not force and self.cooldown_days > 0:
                last_checked = self.get_last_checked(table_name, ticker)
                last_updated = self._get_latest_updated_at(table_name, ticker)
                most_recent = max(
                    (dt for dt in (last_checked, last_updated) if dt is not None),
                    default=None,
                )
                if most_recent is not None and (
                    _utcnow_naive() - most_recent < timedelta(days=self.cooldown_days)
                ):
                    logger.info(
                        f"Skipping {ticker} {statement_type} - checked within last {self.cooldown_days} days."
                    )
                    return

            data = self._fetch_raw_statement(ticker, fetch_function)

            if data is None:
                logger.warning(f"No data returned for {ticker} {statement_type}")
                self.update_last_checked(table_name, ticker)
                return
            if not isinstance(data, pd.DataFrame):
                logger.warning(f"Unexpected data type {type(data)} for {statement_type}")
                return
            if data.empty:
                logger.warning(f"No {statement_type} data available for {ticker}.")
                self.update_last_checked(table_name, ticker)
                return

            data = data.T
            data = data.apply(lambda x: pd.to_numeric(x, errors="coerce"))
            data = data.infer_objects(copy=False)

            data["ticker"] = ticker
            data = data.reset_index().rename(columns={"index": "date"})
            data["date"] = pd.to_datetime(data["date"])
            if getattr(data["date"].dt, "tz", None) is not None:
                data["date"] = data["date"].dt.tz_localize(None)

            if not data.empty:
                data["updated_at"] = _utcnow_naive()
                data["data_source"] = "yfinance"

                data.columns = (
                    data.columns.str.strip()
                    .str.lower()
                    .str.replace(" ", "_")
                    .str.replace(r"[^\w_]", "", regex=True)
                )

                self._ensure_table_schema(table_name, data)
                required_columns = ["date", "ticker", "updated_at"]
                if force:
                    # Single atomic transaction for DELETE + INSERT (#80)
                    if not self._validate_dataframe(data, required_columns):
                        raise ValueError(f"Invalid data for {table_name}")
                    df_clean = data.copy().replace([pd.NA, pd.NaT], None).dropna(how="all")
                    if not df_clean.empty:
                        date_strs = (
                            pd.to_datetime(df_clean["date"])
                            .dt.strftime("%Y-%m-%d")
                            .unique()
                            .tolist()
                        )
                        chunksize = self._safe_chunksize(len(df_clean.columns))
                        with self._db_connection() as conn:
                            if inspect(conn).has_table(table_name):
                                for d_str in date_strs:
                                    conn.execute(
                                        text(
                                            f"DELETE FROM {table_name} WHERE ticker = :ticker "
                                            f"AND data_source = :data_source "
                                            f"AND substr(CAST(date AS TEXT), 1, 10) = :d_str"
                                        ),
                                        {
                                            "ticker": ticker,
                                            "data_source": "yfinance",
                                            "d_str": d_str,
                                        },
                                    )
                            df_clean.to_sql(
                                name=table_name,
                                con=conn,
                                if_exists="append",
                                index=False,
                                method="multi",
                                chunksize=chunksize,
                            )
                else:
                    self._merge_statement_rows(table_name, ticker, data)

            # Always advance last_checked after a clean fetch attempt (#81)
            self.update_last_checked(table_name, ticker)

        except Exception as e:
            logger.error(f"Error processing {statement_type} for {ticker}: {e}")
            raise

    @staticmethod
    def _is_null_value(value: Any) -> bool:
        if value is None:
            return True
        try:
            result = pd.isna(value)
        except (TypeError, ValueError):
            return False
        return bool(result) if isinstance(result, bool) else False

    @classmethod
    def _statement_values_equal(cls, left: Any, right: Any) -> bool:
        left_null = cls._is_null_value(left)
        right_null = cls._is_null_value(right)
        if left_null or right_null:
            return left_null and right_null
        try:
            lf = float(left)
            rf = float(right)
            if math.isnan(lf) or math.isnan(rf):
                return math.isnan(lf) and math.isnan(rf)
            return lf == rf
        except (TypeError, ValueError):
            return str(left) == str(right)

    def _merge_statement_rows(
        self,
        table_name: str,
        ticker: str,
        fetched: pd.DataFrame,
    ) -> None:
        """Atomically merge changed periods while preserving non-null stored fields.

        Fetched NULL values never erase stored non-null values. Unchanged periods
        are not rewritten (so their ``updated_at`` stays intact), older years not
        returned by Yahoo are preserved, and only changed periods are deleted and
        reinserted inside one transaction.
        """
        fetched = fetched.drop_duplicates(subset=["date"], keep="last").copy()
        fetched_cols = list(fetched.columns)
        fetched_records = fetched.to_dict("records")

        with self._db_connection() as conn:
            result = conn.execute(
                text(
                    f"SELECT * FROM {table_name} "
                    "WHERE ticker = :ticker "
                    "AND (data_source = :data_source OR data_source IS NULL)"
                ),
                {"ticker": ticker, "data_source": "yfinance"},
            )
            existing_cols = list(result.keys())
            existing = pd.DataFrame(result.fetchall(), columns=existing_cols)

            existing_by_date: Dict[str, Dict[str, Any]] = {}
            if not existing.empty:
                date_keys = (
                    pd.to_datetime(existing["date"], errors="coerce")
                    .dt.strftime("%Y-%m-%d")
                )
                for d_key, (_, row) in zip(date_keys, existing.iterrows()):
                    if pd.notna(d_key):
                        existing_by_date[str(d_key)] = row.to_dict()

            rows_to_insert: List[Dict[str, Any]] = []
            changed_dates: List[str] = []
            for rec in fetched_records:
                d_key = pd.Timestamp(rec["date"]).strftime("%Y-%m-%d")
                old = existing_by_date.get(d_key)
                if old is None:
                    new_row = {
                        col: self._clean_db_value(rec.get(col))
                        for col in fetched_cols
                    }
                    new_row["date"] = d_key
                    rows_to_insert.append(new_row)
                    continue

                merged: Dict[str, Any] = {
                    col: self._clean_db_value(old.get(col))
                    for col in existing_cols
                }
                changed = False
                for col in fetched_cols:
                    if col in ("ticker", "date", "data_source", "updated_at"):
                        continue
                    new_val = rec.get(col)
                    if self._is_null_value(new_val):
                        if col not in existing_cols:
                            merged[col] = None
                        continue
                    old_val = old.get(col)
                    if not self._statement_values_equal(new_val, old_val):
                        merged[col] = self._clean_db_value(new_val)
                        changed = True
                    elif col not in merged:
                        merged[col] = self._clean_db_value(new_val)

                if not changed:
                    continue
                merged["updated_at"] = self._clean_db_value(
                    rec.get("updated_at", _utcnow_naive())
                )
                merged["data_source"] = "yfinance"
                merged["ticker"] = ticker
                merged["date"] = d_key
                rows_to_insert.append(merged)
                changed_dates.append(d_key)

            if not rows_to_insert:
                return

            for d_key in changed_dates:
                conn.execute(
                    text(
                        f"DELETE FROM {table_name} WHERE ticker = :ticker "
                        "AND (data_source = :data_source OR data_source IS NULL) "
                        "AND substr(CAST(date AS TEXT), 1, 10) = :d_key"
                    ),
                    {"ticker": ticker, "data_source": "yfinance", "d_key": d_key},
                )
            insert_df = pd.DataFrame(rows_to_insert).replace([pd.NA, pd.NaT], None)
            chunksize = self._safe_chunksize(len(insert_df.columns))
            insert_df.to_sql(
                name=table_name,
                con=conn,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=chunksize,
            )

    @staticmethod
    def _clean_db_value(value: Any) -> Any:
        if value is None:
            return None
        try:
            if bool(pd.isna(value)):
                return None
        except (TypeError, ValueError):
            pass
        return value

    def refresh_data(self, ticker: str) -> None:
        """Force-refresh available fiscal periods (ingesting restatements while keeping older years)."""
        for statement_type, fetch_func in self.financial_statements:
            self.fetch_financial_statement(ticker, statement_type, fetch_func, force=True)

    def fetch_and_save(self, ticker: str) -> None:
        """Fetch all configured statement types for ``ticker``."""
        for statement_type, fetch_func in self.financial_statements:
            self.fetch_financial_statement(ticker, statement_type, fetch_func)
