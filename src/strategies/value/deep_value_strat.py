# trading_system/src/strategies/value/deep_value_strat.py

"""Deep Value investing strategy using vectorized scoring across financial statements.

Fixes (``#34``, ``#25``):
  - Strictly causal price alignment via backward ``merge_asof`` (no ``bfill`` or ``nearest`` lookahead).
  - ``cash_dividends_paid.abs()`` so negative cash-outflow conventions yield positive dividend yield.
  - ``_vectorized_score`` always defaults to ``0`` (never awards score 3 to missing/negative yields or
    negative P/E & P/B ratios), while preserving score 3 for zero-debt companies (``D/E == 0``).
  - Scales yfinance ``company_info.debttoequity`` (percentage) by ``/ 100.0`` before comparing to ratios.
  - Restricts point-in-time ``company_info`` fallbacks to each ticker's latest statement date.
  - Honors ``start_date`` and ``end_date`` filtering and masks USD/INR currency mismatches.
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


class DeepValueStrategy(BaseStrategy):
    """Vectorized Deep Value strategy scoring P/E, P/B, Dividend Yield, and Debt/Equity."""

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
        self.ratio_columns = ["pe_ratio", "pb_ratio", "dividend_yield", "debt_to_equity"]
        self.default_params = {
            "min_market_cap": 1e8,
            "pe_thresholds": [10, 15, 20],
            "pb_thresholds": [1.0, 1.5, 2.0],
            "div_thresholds": [0.04, 0.03, 0.02],
            "de_thresholds": [0.3, 0.6, 1.0],
            "score_weights": [1.0, 1.0, 0.8, 0.7],
            "min_statements": 3,
        }
        self.params = {**self.default_params, **(params or {})}

    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate historical Deep Value signals honoring date range and causality."""
        ticker_list = [ticker] if isinstance(ticker, str) else list(ticker)
        try:
            combined_fin = self._get_all_financials_with_dates(ticker_list)
            if combined_fin.empty:
                return pd.DataFrame()

            report_dates = combined_fin.index.get_level_values("date").unique()
            from_dt = (report_dates.min() - pd.Timedelta(days=14)).strftime("%Y-%m-%d")
            to_dt = report_dates.max().strftime("%Y-%m-%d")
            prices = self.price_repo.get_historical_prices(
                tickers=ticker_list,
                from_date=from_dt,
                to_date=to_dt,
            )
            if prices.empty:
                return pd.DataFrame()

            merged = self._merge_financials_prices(combined_fin, prices, ticker_list)
            if merged.empty:
                return pd.DataFrame()

            scored = self._calculate_vectorized_scores(merged)
            if scored.empty:
                return pd.DataFrame()

            return self._format_output(
                scored,
                latest_only=latest_only,
                start_date=start_date,
                end_date=end_date,
            )
        except Exception as e:
            self.logger.error(f"Error in DeepValue strategy: {str(e)}")
            return pd.DataFrame()

    def _get_all_financials_with_dates(self, tickers: List[str]) -> pd.DataFrame:
        """Retrieve, enrich, and outer-merge the three financial statements on (ticker, date)."""
        stmt_dfs: Dict[str, pd.DataFrame] = {}
        for stmt_type in ("balance_sheet", "income_statement", "cash_flow"):
            try:
                df_stmt = self.fundamentals_repo.get_financials(tickers, stmt_type)
                if df_stmt is not None and not df_stmt.empty:
                    df_stmt = enrich_statement_columns(df_stmt).reset_index()
                    if "ticker" not in df_stmt.columns:
                        df_stmt["ticker"] = tickers[0] if len(tickers) == 1 else np.nan
                    df_stmt["date"] = pd.to_datetime(df_stmt["date"])
                    stmt_dfs[stmt_type] = df_stmt
            except DataRetrievalError as dr_err:
                self.logger.warning(f"Could not retrieve {stmt_type} for tickers {tickers}: {dr_err}")
                continue

        if not stmt_dfs:
            return pd.DataFrame()

        ordered = [stmt_dfs[k] for k in ("balance_sheet", "income_statement", "cash_flow") if k in stmt_dfs]
        merged = ordered[0]
        for idx, nxt in enumerate(ordered[1:], start=1):
            # Avoid duplicate columns overriding canonical values; prefer left non-nulls
            overlap = [c for c in nxt.columns if c in merged.columns and c not in ("ticker", "date")]
            merged = pd.merge(
                merged,
                nxt,
                on=["ticker", "date"],
                how="outer",
                suffixes=("", f"_dup{idx}"),
            )
            for col in overlap:
                dup_col = f"{col}_dup{idx}"
                if dup_col in merged.columns:
                    merged[col] = merged[col].combine_first(merged[dup_col])
                    merged.drop(columns=[dup_col], inplace=True)

        # Ensure key fields exist so scoring never raises KeyError
        key_cols = [
            "tangible_book_value",
            "diluted_eps",
            "cash_dividends_paid",
            "total_debt",
            "stockholders_equity",
            "ordinary_shares_number",
        ]
        for col in key_cols:
            if col not in merged.columns:
                merged[col] = np.nan
            else:
                merged[col] = pd.to_numeric(merged[col], errors="coerce")

        # Also fall back to stockholders_equity when tangible_book_value is absent
        if merged["tangible_book_value"].isna().any() and "stockholders_equity" in merged.columns:
            merged["tangible_book_value"] = merged["tangible_book_value"].combine_first(
                merged["stockholders_equity"]
            )

        check_cols = [
            "tangible_book_value",
            "diluted_eps",
            "cash_dividends_paid",
            "total_debt",
            "stockholders_equity",
        ]
        fin_count = merged[check_cols].notnull().sum(axis=1)
        merged = merged[fin_count >= self.params["min_statements"]].copy()
        if merged.empty:
            return pd.DataFrame()

        merged["date"] = pd.to_datetime(merged["date"])
        return merged.set_index(["ticker", "date"]).sort_index()

    def _load_company_info_df(self, tickers: List[str]) -> pd.DataFrame:
        """Load company_info normalized into a DataFrame with guaranteed columns."""
        wanted = [
            "trailingeps",
            "bookvalue",
            "sharesoutstanding",
            "dividendrate",
            "debttoequity",
            "currency",
            "financialcurrency",
        ]
        try:
            comp_info = self.fundamentals_repo.get_company_info(tickers)
        except Exception:
            comp_info = pd.DataFrame()

        if comp_info is None or (isinstance(comp_info, (pd.DataFrame, pd.Series)) and comp_info.empty):
            return pd.DataFrame(columns=["ticker"] + wanted)

        if isinstance(comp_info, pd.Series):
            comp_df = comp_info.to_frame().T
            if "ticker" not in comp_df.columns:
                comp_df["ticker"] = tickers[0] if len(tickers) == 1 else np.nan
        else:
            comp_df = comp_info.reset_index() if "ticker" not in comp_info.columns else comp_info.copy()

        for col in wanted:
            if col not in comp_df.columns:
                comp_df[col] = np.nan
        return comp_df[["ticker"] + wanted].drop_duplicates(subset=["ticker"], keep="first")

    def _merge_financials_prices(
        self,
        financials: pd.DataFrame,
        prices: pd.DataFrame,
        tickers: List[str],
    ) -> pd.DataFrame:
        """Causally align each financial statement date with the latest prior closing price."""
        fin_df = financials.reset_index().copy()
        fin_df["date"] = pd.to_datetime(fin_df["date"])

        px_df = prices.reset_index().copy()
        if "ticker" not in px_df.columns:
            px_df["ticker"] = tickers[0] if len(tickers) == 1 else np.nan
        px_df["date"] = pd.to_datetime(px_df["date"])
        px_df["close"] = pd.to_numeric(px_df["close"], errors="coerce")
        px_df = px_df.dropna(subset=["close"])
        if px_df.empty:
            return pd.DataFrame()

        fin_df = fin_df.sort_values(["date", "ticker"])
        px_df = px_df.sort_values(["date", "ticker"])

        # Strictly causal backward merge_asof (NO future-price bfill or nearest!)
        merged = pd.merge_asof(
            fin_df,
            px_df[["ticker", "date", "close"]].rename(columns={"close": "price"}),
            on="date",
            by="ticker",
            direction="backward",
        )
        merged = merged[merged["price"].notna() & (merged["price"] > 0)].copy()
        if merged.empty:
            return pd.DataFrame()

        if "ordinary_shares_number" in merged.columns:
            merged["shares_outstanding"] = pd.to_numeric(
                merged["ordinary_shares_number"], errors="coerce"
            )
        else:
            merged["shares_outstanding"] = np.nan

        # Apply point-in-time company_info shares fallback ONLY on each ticker's latest row
        if merged["shares_outstanding"].isna().any():
            comp_df = self._load_company_info_df(merged["ticker"].unique().tolist())
            if not comp_df.empty and comp_df["sharesoutstanding"].notna().any():
                sh_map = comp_df.set_index("ticker")["sharesoutstanding"].to_dict()
                latest_idx = merged.groupby("ticker")["date"].idxmax()
                for idx in latest_idx:
                    if pd.isna(merged.loc[idx, "shares_outstanding"]):
                        val = pd.to_numeric(sh_map.get(merged.loc[idx, "ticker"]), errors="coerce")
                        if pd.notna(val) and val > 0:
                            merged.loc[idx, "shares_outstanding"] = float(val)

        merged["market_cap"] = merged["price"] * merged["shares_outstanding"]
        merged = merged.dropna(subset=["market_cap"])
        if merged.empty:
            return pd.DataFrame()

        return merged.set_index(["ticker", "date"]).sort_index()

    def _calculate_vectorized_scores(self, data: pd.DataFrame) -> pd.DataFrame:
        """Compute ratios, guard units/currency, and score metrics cleanly."""
        work = data.reset_index().copy()
        ticker_list = work["ticker"].unique().tolist()
        comp_df = self._load_company_info_df(ticker_list)

        # Drop currency-mismatched tickers (INR price vs USD statements)
        mismatched = detect_currency_mismatches(comp_df)
        if mismatched:
            work = work[~work["ticker"].isin(mismatched)].copy()
            if work.empty:
                return pd.DataFrame()

        # Strictly PIT by default (#59): do not fall back to current company_info snapshots
        # during historical backtests unless allow_snapshot_fallback=True is opted in for live screening.
        allow_snap = bool(self.params.get("allow_snapshot_fallback", False))
        latest_dates = work.groupby("ticker")["date"].transform("max")
        is_latest = work["date"] == latest_dates

        work = work.merge(comp_df, on="ticker", how="left")
        for col in ("trailingeps", "bookvalue", "sharesoutstanding", "dividendrate", "debttoequity"):
            if allow_snap:
                work[col] = pd.to_numeric(work[col], errors="coerce").where(is_latest)
            else:
                work[col] = np.nan

        # yfinance reports company_info.debttoequity as a percentage (e.g. 21.9 == 0.219)
        work["debttoequity_ratio"] = work["debttoequity"] / 100.0

        shares = work["shares_outstanding"].replace(0, np.nan)
        work["eps"] = work["diluted_eps"].combine_first(work["trailingeps"])

        # yfinance company_info.bookvalue is already book value per share (not total book value)
        stmt_bvps = work["tangible_book_value"] / shares
        work["book_per_share"] = stmt_bvps.combine_first(work["bookvalue"])

        # Cash dividends paid are negative outflows in yfinance cash flow statements -> take .abs()
        stmt_dps = work["cash_dividends_paid"].abs() / shares
        work["dividend_per_share"] = stmt_dps.combine_first(work["dividendrate"])

        stmt_de = np.where(
            work["stockholders_equity"] > 0,
            work["total_debt"] / work["stockholders_equity"],
            np.nan,
        )
        work["debt_equity"] = pd.Series(stmt_de, index=work.index).combine_first(
            work["debttoequity_ratio"]
        )

        work["pe_ratio"] = np.where(work["eps"] > 0, work["price"] / work["eps"], np.nan)
        work["pb_ratio"] = np.where(
            work["book_per_share"] > 0, work["price"] / work["book_per_share"], np.nan
        )
        work["dividend_yield"] = np.where(
            work["price"] > 0, work["dividend_per_share"] / work["price"], np.nan
        )
        work["debt_to_equity"] = work["debt_equity"]

        specs = [
            ("pe_ratio", self.params["pe_thresholds"], False, True),
            ("pb_ratio", self.params["pb_thresholds"], False, True),
            ("dividend_yield", self.params["div_thresholds"], True, False),
            ("debt_to_equity", self.params["de_thresholds"], False, False),
        ]
        for metric, thresh, higher_is_better, strict_pos in specs:
            work[f"{metric}_score"] = self._vectorized_score(
                work[metric],
                thresholds=thresh,
                higher_is_better=higher_is_better,
                strict_positive=strict_pos,
            )

        weights = np.array(self.params["score_weights"], dtype=float)
        score_cols = [f"{m}_score" for m, _, _, _ in specs]
        work["value_score"] = work[score_cols].dot(weights) / (3.0 * weights.sum())

        work = work[work["market_cap"] >= self.params["min_market_cap"]].copy()
        work["signal"] = (work["value_score"] >= 0.6).astype(int)
        return work.set_index(["ticker", "date"]).sort_index()

    def _vectorized_score(
        self,
        series: pd.Series,
        thresholds: List[float],
        higher_is_better: bool,
        strict_positive: bool = True,
    ) -> pd.Series:
        """Score a metric in ``{0, 1, 2, 3}`` with safe NaN/non-positive handling.

        - Missing/NaN or invalid values always receive ``0`` (never ``3``).
        - For ``higher_is_better=False`` (e.g. P/E, P/B, D/E), values must be
          ``> 0`` (when ``strict_positive=True``) or ``>= 0`` (when ``strict_positive=False``,
          allowing zero-debt companies to earn score ``3``).
        """
        vals = pd.to_numeric(series, errors="coerce")
        valid = vals.notna() & np.isfinite(vals)
        if higher_is_better:
            valid = valid & (vals >= 0.0)
            conditions = [
                valid & (vals > thresholds[0]),
                valid & (vals > thresholds[1]),
                valid & (vals > thresholds[2]),
            ]
        else:
            valid = valid & ((vals > 0.0) if strict_positive else (vals >= 0.0))
            conditions = [
                valid & (vals < thresholds[0]),
                valid & (vals < thresholds[1]),
                valid & (vals < thresholds[2]),
            ]
        scores = np.select(condlist=conditions, choicelist=[3, 2, 1], default=0)
        return pd.Series(scores, index=series.index, dtype=int)

    def _format_output(
        self,
        data: pd.DataFrame,
        latest_only: bool,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> pd.DataFrame:
        """Format output DataFrame and apply optional date-range / latest filtering."""
        cols = [
            "market_cap",
            "price",
            "pe_ratio",
            "pb_ratio",
            "dividend_yield",
            "debt_to_equity",
            "value_score",
            "signal",
        ]
        result = data.reset_index()[["ticker", "date"] + cols]
        result["date"] = pd.to_datetime(result["date"])

        if start_date:
            result = result[result["date"] >= pd.to_datetime(start_date)]
        if end_date:
            result = result[result["date"] <= pd.to_datetime(end_date)]

        if latest_only and not result.empty:
            result = result.sort_values("date").groupby("ticker").last().reset_index()
        return result.reset_index(drop=True)
