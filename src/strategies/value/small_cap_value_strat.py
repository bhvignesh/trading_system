# trading_system/src/strategies/value/small_cap_value_strat.py

"""Joel Tillinghast Small-Cap Value Screener strategy.

Fixes (``#34``, ``#25``):
  - Enriches statements with ``enrich_statement_columns`` (coalesces ``total_debt``,
    ``ordinary_shares_number``, ``free_cash_flow``, ``net_income``).
  - Prevents point-in-time snapshot lookahead: applies ``company_info.heldpercentinsiders``
    only to each ticker's latest statement date when ``strict_point_in_time=True`` (default),
    keeping historical composite scores clean and unbiased.
  - Guards positive equity (``stockholders_equity > 0``) for P/B and Debt/Equity and
    excludes USD/INR currency-mismatched tickers.
  - Buffers price fetch start date by 14 days for weekend/holiday reporting dates.
"""

from typing import Dict, List, Optional, Union

import numpy as np
import pandas as pd

from src.data import DataRetrievalError, FundamentalsRepository, PriceRepository
from src.data.fundamental_utils import (
    detect_currency_mismatches,
    enrich_statement_columns,
)
from src.database.config import DatabaseConfig
from src.strategies.base_strat import BaseStrategy


class SmallCapValueScreenerStrategy(BaseStrategy):
    """Small-Cap Value Screener with point-in-time snapshot guard and column coalescing."""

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
            "max_market_cap": 5e9,
            "min_free_cash_flow_yield": 0.05,
            "max_debt_to_equity": 1.0,
            "min_insider_ownership": 0.10,
            "max_average_valuation": 15.0,
            "weight_fcf_yield": 1.0,
            "weight_debt_to_equity": 1.0,
            "weight_insider_ownership": 1.0,
            "weight_valuation": 1.0,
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
        """Generate Small-Cap Value Screener scores across reporting dates."""
        tickers = ticker
        try:
            bs = self.fundamentals_repo.get_financials(tickers, "balance_sheet", lookback=None)
            inc = self.fundamentals_repo.get_financials(tickers, "income_statement", lookback=None)
            cf = self.fundamentals_repo.get_financials(tickers, "cash_flow", lookback=None)

            if bs.empty or inc.empty or cf.empty:
                self.logger.warning("Incomplete financial statements for tickers: %s", tickers)
                return pd.DataFrame()

            bs = enrich_statement_columns(bs)
            inc = enrich_statement_columns(inc)
            cf = enrich_statement_columns(cf)

            for df in (bs, inc, cf):
                if "ticker" not in df.columns or "date" not in df.columns:
                    df.reset_index(inplace=True)
                if "ticker" not in df.columns:
                    df["ticker"] = tickers if isinstance(tickers, str) else np.nan
                df["date"] = pd.to_datetime(df["date"])

            bs_required = ["ticker", "date", "total_debt", "stockholders_equity", "ordinary_shares_number"]
            inc_required = ["ticker", "date", "net_income"]
            cf_required = ["ticker", "date", "free_cash_flow"]
            for frame, cols, name in (
                (bs, bs_required, "balance_sheet"),
                (inc, inc_required, "income_statement"),
                (cf, cf_required, "cash_flow"),
            ):
                missing = [c for c in cols if c not in frame.columns]
                if missing:
                    self.logger.warning("Missing columns %s in %s for %s", missing, name, tickers)
                    return pd.DataFrame()

            merged = pd.merge(bs[bs_required].copy(), inc[inc_required].copy(), on=["ticker", "date"], how="inner")
            merged = pd.merge(merged, cf[cf_required].copy(), on=["ticker", "date"], how="inner")

            if merged.empty:
                self.logger.warning(
                    "No overlapping dates found among the financial statements for %s", tickers
                )
                return pd.DataFrame()

            # Retrieve company_info (point-in-time snapshot)
            mismatched = set()
            try:
                comp_info = self.fundamentals_repo.get_company_info(tickers)
            except DataRetrievalError as e:
                self.logger.warning("Company info retrieval error: %s", e)
                comp_info = pd.DataFrame()

            if isinstance(comp_info, pd.Series):
                if comp_info.empty:
                    comp_info = pd.DataFrame()
                else:
                    comp_info = comp_info.to_frame().T
                    if "ticker" not in comp_info.columns:
                        comp_info["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
            elif not comp_info.empty and "ticker" not in comp_info.columns:
                comp_info = comp_info.reset_index()

            if not comp_info.empty:
                mismatched = detect_currency_mismatches(comp_info)

            if mismatched:
                merged = merged[~merged["ticker"].isin(mismatched)].copy()
                if merged.empty:
                    return pd.DataFrame()

            if not comp_info.empty and "heldpercentinsiders" in comp_info.columns:
                insider = comp_info[["ticker", "heldpercentinsiders"]].drop_duplicates(
                    subset=["ticker"], keep="first"
                ).copy()
                insider["heldpercentinsiders"] = pd.to_numeric(
                    insider["heldpercentinsiders"], errors="coerce"
                )
            else:
                insider = pd.DataFrame(
                    {"ticker": merged["ticker"].unique(), "heldpercentinsiders": np.nan}
                )

            merged = pd.merge(merged, insider, on="ticker", how="left")
            merged.rename(columns={"heldpercentinsiders": "insider_ownership"}, inplace=True)

            # Guard against snapshot lookahead (#59): mask company_info snapshot unless opted in
            allow_snap = bool(self.params.get("allow_snapshot_fallback", False))
            if self.params.get("strict_point_in_time", True):
                if allow_snap:
                    latest_dates = merged.groupby("ticker")["date"].transform("max")
                    merged.loc[merged["date"] != latest_dates, "insider_ownership"] = np.nan
                else:
                    merged["insider_ownership"] = np.nan

            price_data = self._get_price_data(merged, tickers)
            if price_data.empty:
                self.logger.warning("Historical price data retrieval failed.")
                return pd.DataFrame()

            merged.sort_values(["date", "ticker"], inplace=True)
            price_data.sort_values(["date", "ticker"], inplace=True)
            aligned = pd.merge_asof(
                merged,
                price_data[["ticker", "date", "close"]],
                on="date",
                by="ticker",
                direction="backward",
            )

            aligned["market_cap"] = np.where(
                (aligned["close"] > 0) & (aligned["ordinary_shares_number"] > 0),
                aligned["close"] * aligned["ordinary_shares_number"],
                np.nan,
            )
            aligned["free_cash_flow_yield"] = np.where(
                aligned["market_cap"] > 0,
                aligned["free_cash_flow"] / aligned["market_cap"],
                np.nan,
            )
            aligned["debt_to_equity"] = np.where(
                aligned["stockholders_equity"] > 0,
                aligned["total_debt"] / aligned["stockholders_equity"],
                np.nan,
            )
            aligned["pb_ratio"] = np.where(
                aligned["stockholders_equity"] > 0,
                aligned["market_cap"] / aligned["stockholders_equity"],
                np.nan,
            )
            aligned["pe_ratio"] = np.where(
                aligned["net_income"] > 0,
                aligned["market_cap"] / aligned["net_income"],
                np.nan,
            )
            aligned["average_valuation"] = np.where(
                aligned["pe_ratio"].notnull() & aligned["pb_ratio"].notnull(),
                (aligned["pe_ratio"] + aligned["pb_ratio"]) / 2.0,
                aligned["pb_ratio"],
            )

            aligned = aligned[aligned["market_cap"] <= self.params["max_market_cap"]].copy()

            # Neutral 0.0 insider contribution on historical rows where snapshot is masked
            insider_term = (
                aligned["insider_ownership"] - self.params["min_insider_ownership"]
            ).fillna(0.0)

            aligned["final_score"] = (
                self.params["weight_fcf_yield"]
                * (aligned["free_cash_flow_yield"] - self.params["min_free_cash_flow_yield"])
                + self.params["weight_debt_to_equity"]
                * (self.params["max_debt_to_equity"] - aligned["debt_to_equity"])
                + self.params["weight_insider_ownership"] * insider_term
                + self.params["weight_valuation"]
                * (self.params["max_average_valuation"] - aligned["average_valuation"])
            )

            if start_date:
                aligned = aligned[aligned["date"] >= pd.to_datetime(start_date)]
            if end_date:
                aligned = aligned[aligned["date"] <= pd.to_datetime(end_date)]

            if latest_only and not aligned.empty:
                aligned = aligned.sort_values("date").groupby("ticker").tail(1)

            result = aligned[
                [
                    "ticker",
                    "date",
                    "market_cap",
                    "free_cash_flow",
                    "free_cash_flow_yield",
                    "total_debt",
                    "stockholders_equity",
                    "debt_to_equity",
                    "net_income",
                    "pe_ratio",
                    "pb_ratio",
                    "average_valuation",
                    "insider_ownership",
                    "final_score",
                ]
            ].copy()

            return result.reset_index(drop=True)

        except Exception as e:
            self.logger.error(f"Error processing tickers {tickers}: {str(e)}", exc_info=True)
            return pd.DataFrame()

    def _get_price_data(
        self, fundamentals_df: pd.DataFrame, tickers: Union[str, List[str]]
    ) -> pd.DataFrame:
        """Fetch historical prices covering statement dates with a 14-day pre-buffer."""
        if fundamentals_df.empty:
            return pd.DataFrame()

        min_date = (fundamentals_df["date"].min() - pd.Timedelta(days=14)).strftime("%Y-%m-%d")
        max_date = fundamentals_df["date"].max().strftime("%Y-%m-%d")

        price_df = self.price_repo.get_historical_prices(
            tickers, from_date=min_date, to_date=max_date
        )
        if price_df.empty:
            return pd.DataFrame()

        price_df = (
            price_df.reset_index()
            if "ticker" not in price_df.columns
            else price_df.reset_index(drop=True)
        )
        if "ticker" not in price_df.columns:
            price_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
        price_df["date"] = pd.to_datetime(price_df["date"])
        return price_df
