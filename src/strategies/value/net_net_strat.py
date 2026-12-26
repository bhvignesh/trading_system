# trading_system/src/strategies/value/net_net_strat.py

"""Net-Net Strategy (Benjamin Graham).

Identifies stocks whose **market capitalization** (``close * ordinary_shares_number``)
trades below a target fraction (default 66%) of Net Current Asset Value::

    NCAV = current_assets - total_liabilities
    net_net_ratio = market_cap / NCAV  (== close / NCAV_per_share)
    signal = 1 if market_cap < netnet_threshold * NCAV else 0

Includes yfinance column alias coalescing (``#25``), USD/INR currency-mismatch
guarding, and a 14-day pre-buffer on historical prices so weekend or lagged
reporting dates align cleanly via causal backward ``merge_asof``.
"""

from typing import Dict, List, Optional, Union

import numpy as np
import pandas as pd

from src.data import FundamentalsRepository, PriceRepository
from src.data.fundamental_utils import (
    detect_currency_mismatches,
    enrich_statement_columns,
)
from src.database.config import DatabaseConfig
from src.strategies.base_strat import BaseStrategy


class NetNetStrategy(BaseStrategy):
    """Benjamin Graham Net-Net strategy comparing market cap against NCAV."""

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
            "netnet_threshold": 0.66,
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
        """Generate historical Net-Net signals using market cap vs. NCAV."""
        tickers = ticker
        try:
            bs_df = self.fundamentals_repo.get_financials(tickers, "balance_sheet", lookback=None)
            if bs_df.empty:
                self.logger.warning("Balance sheet data is empty for tickers: %s", tickers)
                return pd.DataFrame()

            bs_df = enrich_statement_columns(bs_df)

            if "ticker" not in bs_df.columns or "date" not in bs_df.columns:
                bs_df = bs_df.reset_index()
            if "ticker" not in bs_df.columns:
                bs_df["ticker"] = tickers if isinstance(tickers, str) else np.nan

            bs_df["date"] = pd.to_datetime(bs_df["date"])

            required_balance_cols = [
                "current_assets",
                "total_liabilities_net_minority_interest",
            ]
            for col in required_balance_cols:
                if col not in bs_df.columns:
                    self.logger.error("Missing required balance sheet column: %s", col)
                    return pd.DataFrame()

            # Check currency mismatches (e.g., INR price vs USD balance sheet)
            mismatched_tickers = set()
            shares_fallback: Dict[str, float] = {}
            try:
                comp_info = self.fundamentals_repo.get_company_info(tickers)
                if isinstance(comp_info, pd.Series) and not comp_info.empty:
                    comp_df = comp_info.to_frame().T
                    if "ticker" not in comp_df.columns:
                        comp_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
                elif isinstance(comp_info, pd.DataFrame) and not comp_info.empty:
                    comp_df = (
                        comp_info.reset_index()
                        if "ticker" not in comp_info.columns
                        else comp_info
                    )
                else:
                    comp_df = pd.DataFrame()

                if not comp_df.empty:
                    mismatched_tickers = detect_currency_mismatches(comp_df)
                    if "sharesoutstanding" in comp_df.columns and "ticker" in comp_df.columns:
                        for _, r in comp_df[["ticker", "sharesoutstanding"]].iterrows():
                            val = pd.to_numeric(r["sharesoutstanding"], errors="coerce")
                            if pd.notna(val) and val > 0:
                                shares_fallback[str(r["ticker"])] = float(val)
            except Exception:
                pass

            if "ordinary_shares_number" not in bs_df.columns:
                bs_df["ordinary_shares_number"] = np.nan
            bs_df["ordinary_shares_number"] = pd.to_numeric(
                bs_df["ordinary_shares_number"], errors="coerce"
            )
            if shares_fallback:
                # Only use snapshot shares fallback on each ticker's latest row to prevent lookahead
                latest_idx = bs_df.groupby("ticker")["date"].idxmax()
                for idx in latest_idx:
                    if pd.isna(bs_df.loc[idx, "ordinary_shares_number"]):
                        tk = str(bs_df.loc[idx, "ticker"])
                        if tk in shares_fallback:
                            bs_df.loc[idx, "ordinary_shares_number"] = shares_fallback[tk]

            # Buffer start date by 14 calendar days so weekend/holiday reporting dates find prior close
            min_date = (bs_df["date"].min() - pd.Timedelta(days=14)).strftime("%Y-%m-%d")
            max_date = bs_df["date"].max().strftime("%Y-%m-%d")

            price_df = self.price_repo.get_historical_prices(
                tickers, from_date=min_date, to_date=max_date
            )
            if price_df.empty:
                self.logger.warning("Historical price data is empty for tickers: %s", tickers)
                return pd.DataFrame()

            if "ticker" not in price_df.columns or "date" not in price_df.columns:
                price_df = price_df.reset_index()
            if "ticker" not in price_df.columns:
                price_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]

            price_df["date"] = pd.to_datetime(price_df["date"])

            bs_df.sort_values(by=["date", "ticker"], inplace=True)
            price_df.sort_values(by=["date", "ticker"], inplace=True)

            aligned_df = pd.merge_asof(
                bs_df,
                price_df[["ticker", "date", "close"]],
                on="date",
                by="ticker",
                direction="backward",
            )

            aligned_df["current_assets"] = pd.to_numeric(
                aligned_df["current_assets"], errors="coerce"
            )
            aligned_df["total_liabilities_net_minority_interest"] = pd.to_numeric(
                aligned_df["total_liabilities_net_minority_interest"], errors="coerce"
            )
            aligned_df["close"] = pd.to_numeric(aligned_df["close"], errors="coerce")

            aligned_df["NCAV"] = (
                aligned_df["current_assets"]
                - aligned_df["total_liabilities_net_minority_interest"]
            )

            # Require positive NCAV, positive close, and positive share count so market_cap vs NCAV is unit-consistent
            shares = aligned_df["ordinary_shares_number"]
            aligned_df["market_cap"] = np.where(
                (shares > 0) & (aligned_df["close"] > 0),
                aligned_df["close"] * shares,
                np.nan,
            )
            aligned_df["ncav_per_share"] = np.where(
                shares > 0,
                aligned_df["NCAV"] / shares,
                np.nan,
            )

            # Filter positive NCAV & valid market cap
            aligned_df = aligned_df[
                (aligned_df["NCAV"] > 0) & aligned_df["market_cap"].notna()
            ].copy()

            if aligned_df.empty:
                return pd.DataFrame(
                    columns=[
                        "ticker",
                        "date",
                        "current_assets",
                        "total_liabilities",
                        "NCAV",
                        "ncav_per_share",
                        "market_cap",
                        "price",
                        "net_net_ratio",
                        "signal",
                    ]
                )

            # Exclude currency-mismatched tickers (e.g. INR market cap vs USD balance sheet)
            if mismatched_tickers:
                aligned_df = aligned_df[~aligned_df["ticker"].isin(mismatched_tickers)].copy()
                if aligned_df.empty:
                    return pd.DataFrame(
                        columns=[
                            "ticker",
                            "date",
                            "current_assets",
                            "total_liabilities",
                            "NCAV",
                            "ncav_per_share",
                            "market_cap",
                            "price",
                            "net_net_ratio",
                            "signal",
                        ]
                    )

            # Correct Graham Net-Net comparison: market_cap / NCAV == close / ncav_per_share
            aligned_df["net_net_ratio"] = aligned_df["market_cap"] / aligned_df["NCAV"]
            threshold = float(self.params.get("netnet_threshold", 0.66))
            aligned_df["signal"] = (aligned_df["net_net_ratio"] < threshold).astype(int)

            if start_date:
                aligned_df = aligned_df[aligned_df["date"] >= pd.to_datetime(start_date)]
            if end_date:
                aligned_df = aligned_df[aligned_df["date"] <= pd.to_datetime(end_date)]

            if latest_only and not aligned_df.empty:
                aligned_df = (
                    aligned_df.sort_values("date")
                    .groupby("ticker", group_keys=False)
                    .tail(1)
                )

            result_df = aligned_df[
                [
                    "ticker",
                    "date",
                    "current_assets",
                    "total_liabilities_net_minority_interest",
                    "NCAV",
                    "ncav_per_share",
                    "market_cap",
                    "close",
                    "net_net_ratio",
                    "signal",
                ]
            ].copy()
            result_df.rename(
                columns={
                    "close": "price",
                    "total_liabilities_net_minority_interest": "total_liabilities",
                },
                inplace=True,
            )

            return result_df.reset_index(drop=True)

        except Exception as e:
            self.logger.error(
                "Error generating signals for tickers %s: %s", tickers, str(e), exc_info=True
            )
            return pd.DataFrame()
