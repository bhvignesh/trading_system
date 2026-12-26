# trading_system/src/collectors/info_collector.py

from datetime import datetime, timedelta
import json
import logging
from typing import Dict, Optional

import pandas as pd
from tenacity import retry, stop_after_attempt, wait_exponential
import yfinance as yf

from src.collectors.base_collector import BaseCollector, _utcnow_naive

logger = logging.getLogger(__name__)


class InfoCollector(BaseCollector):
    """Collect company information using yfinance and store it in the database."""

    def _get_last_update_date(self, table_name: str, ticker: str) -> Optional[datetime]:
        """Get the last updated UTC timestamp for a specific ticker."""
        return self._get_latest_updated_at(table_name, ticker)

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def _fetch_raw_info(self, ticker: str) -> Optional[Dict]:
        """Fetch raw company info dict from Yahoo Finance with network-only retry."""
        stock = yf.Ticker(ticker)
        return stock.info

    def fetch_company_info(self, ticker: str, table_name: str = "company_info") -> None:
        """Fetch company information and save it to the database if outdated or missing."""
        try:
            last_checked = self.get_last_checked(table_name, ticker)
            last_update = self._get_last_update_date(table_name, ticker)
            most_recent = max(
                (dt for dt in (last_checked, last_update) if dt is not None),
                default=None,
            )
            if most_recent is not None and (_utcnow_naive() - most_recent < timedelta(days=30)):
                logger.info(f"Skipping {ticker}: Data checked within last 30 days.")
                return

            raw_info = self._fetch_raw_info(ticker)
            if not raw_info:
                logger.warning(f"No company info available for {ticker}.")
                self.update_last_checked(table_name, ticker)
                return

            # Serialize nested dicts/lists to JSON without mutating caller/mock dicts.
            serialized_info = {
                key: json.dumps(value) if isinstance(value, (list, dict)) else value
                for key, value in raw_info.items()
            }

            info_df = pd.DataFrame([serialized_info])
            info_df["ticker"] = ticker
            info_df["updated_at"] = _utcnow_naive()
            info_df["data_source"] = "yfinance"

            info_df.columns = (
                info_df.columns.str.strip()
                .str.lower()
                .str.replace(" ", "_")
                .str.replace(r"[^\w_]", "", regex=True)
            )

            self._ensure_table_schema(table_name, info_df)
            required_columns = ["ticker", "updated_at"]
            self._save_to_database(info_df, table_name, required_columns)
            self.update_last_checked(table_name, ticker)
            logger.info(f"Successfully fetched and saved data for {ticker} in {table_name}.")

        except Exception as e:
            logger.error(f"Error fetching company info for {ticker}: {e}")
            raise

    def refresh_data(self, ticker: str, table_name: str = "company_info") -> None:
        """Refresh company information for a specific ticker."""
        try:
            self.fetch_company_info(ticker, table_name)
            logger.info(f"Successfully refreshed data for {ticker} in {table_name}.")
        except Exception as e:
            logger.error(f"Error refreshing data for {ticker} in {table_name}: {e}")
            raise

    def fetch_and_save(self, ticker: str) -> None:
        """Fetches and saves company info."""
        self.refresh_data(ticker)
