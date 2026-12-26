# trading_system/src/collectors/statements_collector.py

from datetime import timedelta
import logging
from typing import Callable, Optional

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

            latest_fiscal_date = self._get_latest_date(table_name, ticker)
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

            # When force=False, append only strictly newer fiscal periods;
            # when force=True, upsert matching (ticker, date) periods to ingest restatements
            # without ever deleting older years that Yahoo no longer returns (#52).
            if not force and latest_fiscal_date is not None:
                data = data[data["date"] > latest_fiscal_date]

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
                    self._save_to_database(data, table_name, required_columns)

            # Always advance last_checked after a clean fetch attempt (#81)
            self.update_last_checked(table_name, ticker)

        except Exception as e:
            logger.error(f"Error processing {statement_type} for {ticker}: {e}")
            raise

    def refresh_data(self, ticker: str) -> None:
        """Force-refresh available fiscal periods (ingesting restatements while keeping older years)."""
        for statement_type, fetch_func in self.financial_statements:
            self.fetch_financial_statement(ticker, statement_type, fetch_func, force=True)

    def fetch_and_save(self, ticker: str) -> None:
        """Fetch all configured statement types for ``ticker``."""
        for statement_type, fetch_func in self.financial_statements:
            self.fetch_financial_statement(ticker, statement_type, fetch_func)
