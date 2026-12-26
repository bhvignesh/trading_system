# trading_system/src/strategies/value/insider_activist_strat.py

"""Insider Buying & Activist Investor Screener strategy.

Fixes (``#34``):
  - Coalesces yfinance's ``companyofficers`` column name with ``company_officers``.
  - Guards against point-in-time snapshot lookahead: ``company_info`` only reflects
    today's insider ownership & officer roster, so when ``strict_point_in_time=True``
    (default) snapshot attributes are applied only to each ticker's latest statement
    date rather than broadcast backward across historical years.
  - Emits a binary ``signal`` column (``1`` when ``final_score > 0``, else ``0``).
  - Safely escapes ``activist_names`` regex patterns and handles empty lists.
  - Buffers price fetch start date by 14 days for weekend/holiday reporting dates.
"""

import re
from typing import Dict, List, Optional, Union

import numpy as np
import pandas as pd

from src.data import FundamentalsRepository, PriceRepository
from src.database.config import DatabaseConfig
from src.strategies.base_strat import BaseStrategy


class InsiderActivistInvestorStrategy(BaseStrategy):
    """Insider ownership & activist investor screener with point-in-time safeguards."""

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
        fundamentals_repo: Optional[FundamentalsRepository] = None,
    ):
        super().__init__(
            db_config=db_config,
            params=params,
            price_repo=price_repo,
            fundamentals_repo=fundamentals_repo,
        )
        if self.price_repo is None or self.fundamentals_repo is None:
            raise ValueError("Provide price_repo and fundamentals_repo, or db_config.")
        default_params = {
            "insider_weight": 1.0,
            "activist_weight": 1.0,
            "insider_threshold": 0.10,
            "activist_names": [],
            # Avoid broadcasting today's company_info snapshot across historical years
            "strict_point_in_time": True,
        }
        default_params.update(params or {})
        self.params = default_params

    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate insider/activist signals with explicit binary ``signal`` column."""
        tickers = ticker
        try:
            bs = self.fundamentals_repo.get_financials(tickers, "balance_sheet", lookback=None)
            if bs.empty:
                self.logger.warning("No balance sheet data retrieved for tickers: %s", tickers)
                return pd.DataFrame()

            if "ticker" not in bs.columns or "date" not in bs.columns:
                bs = bs.reset_index()
            if "ticker" not in bs.columns:
                bs["ticker"] = tickers if isinstance(tickers, str) else np.nan
            if "date" not in bs.columns:
                self.logger.error("Balance sheet data must contain 'date' column.")
                return pd.DataFrame()

            bs["date"] = pd.to_datetime(bs["date"])
            bs = bs[["ticker", "date"]].drop_duplicates().sort_values(["ticker", "date"])

            cinfo = self.fundamentals_repo.get_company_info(tickers)
            if isinstance(cinfo, pd.Series):
                if cinfo.empty:
                    cinfo = pd.DataFrame(columns=["ticker"])
                else:
                    cinfo = cinfo.to_frame().T
                    if "ticker" not in cinfo.columns:
                        cinfo["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
            elif isinstance(cinfo, pd.DataFrame) and not cinfo.empty:
                cinfo = cinfo.reset_index() if "ticker" not in cinfo.columns else cinfo.copy()
            else:
                cinfo = pd.DataFrame(columns=["ticker"])

            if "heldpercentinsiders" not in cinfo.columns:
                cinfo["heldpercentinsiders"] = np.nan
            else:
                cinfo["heldpercentinsiders"] = pd.to_numeric(
                    cinfo["heldpercentinsiders"], errors="coerce"
                )

            # Coalesce real yfinance 'companyofficers' column with legacy 'company_officers'
            officers = pd.Series("", index=cinfo.index, dtype=object)
            for col in ("companyofficers", "company_officers"):
                if col in cinfo.columns:
                    col_vals = cinfo[col].fillna("").astype(str)
                    officers = officers.where(officers.str.len() > 0, col_vals)
            cinfo["companyofficers"] = officers

            merged = pd.merge(
                bs,
                cinfo[["ticker", "heldpercentinsiders", "companyofficers"]].drop_duplicates(
                    subset=["ticker"], keep="first"
                ),
                on="ticker",
                how="left",
            )

            # Guard against snapshot lookahead (#59): disable company_info snapshot
            # unless allow_snapshot_fallback=True (or strict_point_in_time=False).
            allow_snap = bool(self.params.get("allow_snapshot_fallback", False))
            if self.params.get("strict_point_in_time", True):
                if allow_snap:
                    latest_dates = merged.groupby("ticker")["date"].transform("max")
                    is_latest = merged["date"] == latest_dates
                    merged.loc[~is_latest, "heldpercentinsiders"] = np.nan
                    merged.loc[~is_latest, "companyofficers"] = ""
                else:
                    merged["heldpercentinsiders"] = np.nan
                    merged["companyofficers"] = ""

            insider_threshold = float(self.params.get("insider_threshold", 0.10))
            insider_weight = float(self.params.get("insider_weight", 1.0))
            ins_vals = pd.to_numeric(merged["heldpercentinsiders"], errors="coerce")
            merged["insider_score"] = np.where(
                ins_vals.notna() & (ins_vals >= insider_threshold),
                ins_vals * insider_weight,
                0.0,
            )

            activist_names = [
                str(n).strip()
                for n in (self.params.get("activist_names") or [])
                if str(n).strip()
            ]
            if activist_names:
                pattern = "|".join(re.escape(name) for name in activist_names)
                merged["activist_flag"] = (
                    merged["companyofficers"]
                    .fillna("")
                    .astype(str)
                    .str.contains(pattern, case=False, na=False, regex=True)
                    .astype(int)
                )
            else:
                merged["activist_flag"] = 0

            activist_weight = float(self.params.get("activist_weight", 1.0))
            merged["activist_score"] = merged["activist_flag"] * activist_weight
            merged["final_score"] = merged["insider_score"] + merged["activist_score"]
            merged["signal"] = (merged["final_score"] > 0.0).astype(int)

            # Align closing prices with 14-day pre-buffer for weekend/holiday dates
            min_date = (merged["date"].min() - pd.Timedelta(days=14)).strftime("%Y-%m-%d")
            max_date = merged["date"].max().strftime("%Y-%m-%d")
            price_data = self.price_repo.get_historical_prices(
                tickers, from_date=min_date, to_date=max_date
            )
            if price_data.empty:
                self.logger.warning("No price data retrieved for tickers: %s", tickers)
                merged["close"] = np.nan
            else:
                if "ticker" not in price_data.columns or "date" not in price_data.columns:
                    price_data = price_data.reset_index()
                if "ticker" not in price_data.columns:
                    price_data["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
                price_data["date"] = pd.to_datetime(price_data["date"])
                price_data = price_data.sort_values(["date", "ticker"])
                merged = merged.sort_values(["date", "ticker"])
                merged = pd.merge_asof(
                    merged,
                    price_data[["ticker", "date", "close"]],
                    on="date",
                    by="ticker",
                    direction="backward",
                )

            if start_date:
                merged = merged[merged["date"] >= pd.to_datetime(start_date)]
            if end_date:
                merged = merged[merged["date"] <= pd.to_datetime(end_date)]

            if latest_only and not merged.empty:
                merged = merged.sort_values("date").groupby("ticker", as_index=False).tail(1)

            final_columns = [
                "ticker",
                "date",
                "heldpercentinsiders",
                "insider_score",
                "activist_flag",
                "activist_score",
                "final_score",
                "signal",
                "close",
            ]
            return merged[final_columns].reset_index(drop=True)

        except Exception as e:
            self.logger.error(f"Error processing tickers {tickers}: {str(e)}", exc_info=True)
            return pd.DataFrame()
