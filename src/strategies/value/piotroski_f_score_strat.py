# trading_system/src/strategies/value/piotroski_f_score_strat.py

"""Piotroski F-Score strategy across multiple tickers and financial reporting dates.

Fixes (``#34``, ``#25``):
  - Replaces exact-date ``.join(prices['price'])`` (which dropped weekend/holiday
    and 60-day SEBI lagged dates) with causal backward ``pd.merge_asof`` plus a
    14-day price pre-buffer.
  - Enriches statements via ``enrich_statement_columns`` (coalescing
    ``total_revenue``/``operating_revenue``, ``gross_profit``, ``long_term_debt``,
    and ``ordinary_shares_number``).
  - Filters output by ``start_date`` and ``end_date`` AFTER YoY shifts so prior-year
    comparisons stay intact while honoring requested bounds.
  - Masks USD/INR currency-mismatched tickers when computing market cap.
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


class PiotroskiFScoreStrategy(BaseStrategy):
    """Vectorized 9-point Piotroski F-Score fundamental strategy."""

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
            "min_market_cap": 100e6,
            "strong_score": 7,
            "moderate_score": 5,
        }
        default_params.update(params or {})
        self.params = default_params
        self._column_map = {
            "income": ["net_income", "gross_profit", "total_revenue"],
            "balance": [
                "total_assets",
                "long_term_debt",
                "current_assets",
                "current_liabilities",
                "ordinary_shares_number",
            ],
            "cashflow": ["operating_cash_flow"],
        }

    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate historical Piotroski F-Score signals honoring causal price alignment."""
        tickers = ticker
        try:
            financial_data = self._get_combined_financials(tickers)
            if financial_data.empty:
                return pd.DataFrame()

            # Compute YoY F-Score components across full history BEFORE date slicing
            enriched_data = self._enrich_with_prices(tickers, financial_data)
            if enriched_data.empty:
                return pd.DataFrame()

            scored_data = self._calculate_fscore_components(enriched_data)

            filtered_data = scored_data[
                scored_data["market_cap"] >= self.params["min_market_cap"]
            ].copy()
            if filtered_data.empty:
                self.logger.info(f"Tickers {tickers} below market cap threshold")
                return pd.DataFrame()

            final_output = self._format_output(
                filtered_data,
                tickers,
                latest_only=latest_only,
                start_date=start_date,
                end_date=end_date,
            )
            return final_output

        except DataRetrievalError as e:
            self.logger.error(f"Data retrieval error for {tickers}: {str(e)}")
            return pd.DataFrame()
        except Exception as e:
            self.logger.error(f"Processing error for {tickers}: {str(e)}")
            return pd.DataFrame()

    def _get_combined_financials(self, tickers: Union[str, List[str]]) -> pd.DataFrame:
        """Retrieve, enrich, and align income, balance sheet, and cash flow statements."""
        raw_statements = {
            "income": self.fundamentals_repo.get_financials(
                tickers, "income_statement", lookback=None
            ),
            "balance": self.fundamentals_repo.get_financials(
                tickers, "balance_sheet", lookback=None
            ),
            "cashflow": self.fundamentals_repo.get_financials(
                tickers, "cash_flow", lookback=None
            ),
        }

        if any(df.empty for df in raw_statements.values()):
            self.logger.warning(f"Incomplete financial data for tickers: {tickers}")
            return pd.DataFrame()

        statements = {k: enrich_statement_columns(df) for k, df in raw_statements.items()}

        combined = pd.concat(
            [df.add_suffix(f"_{stmt}") for stmt, df in statements.items()],
            axis=1,
        ).sort_index()

        if isinstance(combined.index, pd.MultiIndex) and "ticker" in combined.index.names:
            combined = combined.groupby(level=0).ffill()
        else:
            combined = combined.ffill()

        required_cols = self._get_required_columns()
        for col in required_cols:
            if col not in combined.columns:
                combined[col] = np.nan
        combined = combined[required_cols].apply(pd.to_numeric, errors="coerce")
        return combined

    def _get_required_columns(self) -> list:
        return [
            f"{col}_{stmt}"
            for stmt, cols in self._column_map.items()
            for col in cols
        ]

    def _enrich_with_prices(
        self,
        tickers: Union[str, List[str]],
        financial_data: pd.DataFrame,
    ) -> pd.DataFrame:
        """Align statements with historical closing prices using causal backward merge_asof."""
        is_multi = isinstance(financial_data.index, pd.MultiIndex)
        fin_df = financial_data.reset_index().copy()
        if "date" not in fin_df.columns:
            fin_df.rename(columns={"index": "date"}, inplace=True)
        if "ticker" not in fin_df.columns:
            fin_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
        fin_df["date"] = pd.to_datetime(fin_df["date"])

        # Mask USD/INR currency mismatches before multiplying price * shares
        try:
            comp_info = self.fundamentals_repo.get_company_info(tickers)
            if isinstance(comp_info, pd.Series) and not comp_info.empty:
                comp_df = comp_info.to_frame().T
                if "ticker" not in comp_df.columns:
                    comp_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
            elif isinstance(comp_info, pd.DataFrame):
                comp_df = comp_info
            else:
                comp_df = pd.DataFrame()
            mismatched = detect_currency_mismatches(comp_df)
            if mismatched:
                fin_df = fin_df[~fin_df["ticker"].isin(mismatched)].copy()
                if fin_df.empty:
                    return pd.DataFrame()
        except Exception:
            pass

        # 14-day pre-buffer guarantees weekend/holiday or 60-day SEBI lagged dates match prior close
        from_date = (fin_df["date"].min() - pd.Timedelta(days=14)).strftime("%Y-%m-%d")
        to_date = fin_df["date"].max().strftime("%Y-%m-%d")

        prices = self.price_repo.get_historical_prices(
            tickers,
            from_date=from_date,
            to_date=to_date,
        )
        if prices.empty:
            self.logger.warning(f"No price data for tickers: {tickers}")
            return pd.DataFrame()

        px_df = prices.reset_index().copy()
        if "date" not in px_df.columns:
            px_df.rename(columns={"index": "date"}, inplace=True)
        if "ticker" not in px_df.columns:
            px_df["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
        px_df["date"] = pd.to_datetime(px_df["date"])
        px_df["price"] = pd.to_numeric(px_df["close"], errors="coerce")
        px_df = px_df.dropna(subset=["price"])
        if px_df.empty:
            return pd.DataFrame()

        fin_df = fin_df.sort_values(["date", "ticker"])
        px_df = px_df.sort_values(["date", "ticker"])

        aligned = pd.merge_asof(
            fin_df,
            px_df[["ticker", "date", "price"]],
            on="date",
            by="ticker",
            direction="backward",
        )

        shares_field = next(
            (
                col
                for col in (
                    "ordinary_shares_number_balance",
                    "common_stock_balance",
                    "share_issued_balance",
                )
                if col in aligned.columns
            ),
            None,
        )
        if not shares_field:
            self.logger.warning("Shares field not found in financial data.")
            return pd.DataFrame()

        aligned["market_cap"] = aligned[shares_field] * aligned["price"]
        aligned = aligned.dropna(subset=["market_cap", "price"])
        if aligned.empty:
            return pd.DataFrame()

        if is_multi:
            return aligned.set_index(["ticker", "date"]).sort_index()
        return aligned.set_index("date").sort_index()

    def _calculate_fscore_components(self, data: pd.DataFrame) -> pd.DataFrame:
        """Compute all 9 Piotroski F-Score binary criteria vectorially."""
        data = data.copy()
        by_ticker = isinstance(data.index, pd.MultiIndex) and "ticker" in data.index.names

        def _prev(col: str) -> pd.Series:
            return data.groupby(level=0)[col].shift(1) if by_ticker else data[col].shift(1)

        total_assets = data["total_assets_balance"].replace(0, np.nan)
        curr_liab = data["current_liabilities_balance"].replace(0, np.nan)
        total_rev = data["total_revenue_income"].replace(0, np.nan)

        # Profitability
        data["roa"] = data["net_income_income"] / total_assets
        data["positive_roa"] = (data["roa"] > 0).astype(int)
        data["positive_ocf"] = (data["operating_cash_flow_cashflow"] > 0).astype(int)
        data["increasing_roa"] = (data["roa"] > _prev("roa")).astype(int)
        data["ocf_exceeds_ni"] = (
            data["operating_cash_flow_cashflow"] > data["net_income_income"]
        ).astype(int)

        # Leverage & Liquidity
        data["debt_ratio"] = data["long_term_debt_balance"] / total_assets
        data["decreasing_leverage"] = (data["debt_ratio"] < _prev("debt_ratio")).astype(int)
        data["current_ratio"] = data["current_assets_balance"] / curr_liab
        data["improving_liquidity"] = (data["current_ratio"] > _prev("current_ratio")).astype(int)

        # No equity dilution
        data["no_new_shares"] = (
            data["ordinary_shares_number_balance"] <= _prev("ordinary_shares_number_balance")
        ).astype(int)

        # Operating efficiency
        data["gross_margin"] = data["gross_profit_income"] / total_rev
        data["improving_margin"] = (data["gross_margin"] > _prev("gross_margin")).astype(int)
        data["asset_turnover"] = data["total_revenue_income"] / total_assets
        data["improving_turnover"] = (
            data["asset_turnover"] > _prev("asset_turnover")
        ).astype(int)

        criteria = [
            "positive_roa",
            "positive_ocf",
            "increasing_roa",
            "ocf_exceeds_ni",
            "decreasing_leverage",
            "improving_liquidity",
            "no_new_shares",
            "improving_margin",
            "improving_turnover",
        ]
        data["f_score"] = data[criteria].sum(axis=1)
        return data

    def _format_output(
        self,
        data: pd.DataFrame,
        tickers: Union[str, List[str]],
        latest_only: bool,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> pd.DataFrame:
        data = data.copy()
        strong_signal = data["f_score"] >= self.params["strong_score"]
        moderate_signal = (data["f_score"] >= self.params["moderate_score"]) & (
            data["f_score"] < self.params["strong_score"]
        )
        data["signal"] = np.select([strong_signal, moderate_signal], [1, 0.5], default=0)

        data = data.reset_index()
        if "date" not in data.columns:
            data.rename(columns={"index": "date"}, inplace=True)
        if "ticker" not in data.columns:
            data["ticker"] = tickers if isinstance(tickers, str) else tickers[0]
        data["date"] = pd.to_datetime(data["date"])

        if start_date:
            data = data[data["date"] >= pd.to_datetime(start_date)]
        if end_date:
            data = data[data["date"] <= pd.to_datetime(end_date)]

        if latest_only and not data.empty:
            data = data.sort_values(by="date").groupby("ticker", as_index=False).last()

        return data[["ticker", "date", "market_cap", "f_score", "signal", "price"]].reset_index(
            drop=True
        )
