# trading_system/src/factors/cross_sectional.py

"""Vectorized cross-sectional equity alpha factors (zero lookahead).

All factors operate across the full cross-section of stocks on each trading day
and output clean, continuous scores normalized to ``[-1.0, +1.0]``:
  - ``momentum_12_1``: 12-month return skipping the most recent month (Jegadeesh & Titman).
  - ``residual_momentum``: Beta-stripped 12-1M daily idiosyncratic Sharpe (Blitz, Huij & Martens),
    using ``mean / std`` so newly listed stocks (126–230d) are never penalized vs. 231d peers.
  - ``high_52w_proximity``: Close / 252-day rolling high (George & Hwang).
  - ``reversal_5d_sector_neutral``: Sector-demeaned 5-day contrarian reversal.
  - ``low_volatility_bab``: Low realized & downside volatility rank (Frazzini & Pedersen).
  - ``overnight_drift``: 20-day cumulative overnight log-return (Lou, Polk & Skouras).
  - ``fundamental_quality_value``: Lag-safe (+60-day SEBI filing lag) composite of
    Gross Profitability, Cash-Flow Accruals Quality, Split/FX-Safe FCF/Assets +
    FX-guarded FCF Yield, and Non-Financial Low Leverage, coalescing yfinance `.NS`
    column aliases and guarding against USD/INR mismatches (`INFY`/`HCLTECH`) and
    unadjusted-share split distortions.
"""

import logging
from typing import Dict, List, Optional, Set, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, inspect, text
from sqlalchemy.engine import Engine

from src.data.fundamental_utils import (
    detect_currency_mismatches,
    enrich_statement_columns,
    expand_wanted_columns,
    is_financial_sector,
)
from src.data.returns import compute_safe_returns

logger = logging.getLogger(__name__)

CROSS_SECTIONAL_FACTORS: Tuple[str, ...] = (
    "momentum_12_1",
    "residual_momentum",
    "high_52w_proximity",
    "reversal_5d_sector_neutral",
    "low_volatility_bab",
    "overnight_drift",
    "fundamental_quality_value",
)


def _rank_normalize_wide(
    panel: pd.DataFrame,
    groups: Optional[Dict[str, str]] = None,
    min_group_size: int = 5,
) -> pd.DataFrame:
    """Rank-normalize each row (date) cross-sectionally into ``[-1.0, +1.0]``.

    When ``groups`` (e.g., market-cap tier or sector) is supplied, enforces
    ``min_group_size`` **per date** (not only statically across columns), falling
    back cleanly to full-universe ranking on dates where fewer than
    ``min_group_size`` stocks in a group have valid data.
    """
    if panel.empty:
        return panel.copy()

    def _to_unit_interval(df_sub: pd.DataFrame) -> pd.DataFrame:
        n_valid = df_sub.notna().sum(axis=1)
        ranks = df_sub.rank(axis=1, method="average", ascending=True)
        denom = (n_valid - 1).replace(0, np.nan)
        scaled = 2.0 * (ranks - 1.0).div(denom, axis=0) - 1.0
        scaled = scaled.where(n_valid > 1, np.where(df_sub.notna(), 0.0, np.nan))
        return scaled

    full_ranked = _to_unit_interval(panel)
    if not groups:
        return full_ranked

    col_groups: Dict[str, List[str]] = {}
    for col in panel.columns:
        g = groups.get(str(col), "__OTHER__")
        col_groups.setdefault(g, []).append(col)

    out = full_ranked.copy()
    for _, cols in col_groups.items():
        if len(cols) < min_group_size:
            continue
        sub = panel[cols]
        grp_valid = sub.notna().sum(axis=1) >= min_group_size
        if grp_valid.any():
            grp_ranked = _to_unit_interval(sub)
            out.loc[grp_valid, cols] = grp_ranked.loc[grp_valid]

    return out


class CrossSectionalFactorEngine:
    """Computes orthogonal cross-sectional alpha factors across a multi-stock panel."""

    def __init__(self, filing_lag_days: int = 60, max_stale_days: int = 450) -> None:
        self.filing_lag_days = max(0, int(filing_lag_days))
        self.max_stale_days = max(90, int(max_stale_days))

    @staticmethod
    def _pivot_ohlcv(prices_df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
        """Pivot MultiIndex (ticker, date) prices into aligned wide (date x ticker) panels."""
        if prices_df.empty:
            return {}
        df = prices_df.reset_index()
        df["date"] = pd.to_datetime(df["date"])
        df = df.drop_duplicates(subset=["date", "ticker"], keep="last")
        panels: Dict[str, pd.DataFrame] = {}
        for col in ("open", "high", "low", "close", "volume"):
            if col in df.columns:
                panels[col] = df.pivot(index="date", columns="ticker", values=col).sort_index()
        return panels

    def compute_price_factors(
        self,
        prices_df: pd.DataFrame,
        *,
        tiers: Optional[Dict[str, str]] = None,
        sectors: Optional[Dict[str, str]] = None,
        factors: Optional[List[str]] = None,
    ) -> Dict[str, pd.DataFrame]:
        """Compute price/OHLCV cross-sectional factors as wide ``(date x ticker)`` scores in ``[-1, +1]``."""
        requested = set(factors) if factors is not None else set(CROSS_SECTIONAL_FACTORS)
        panels = self._pivot_ohlcv(prices_df)
        if "close" not in panels or panels["close"].empty:
            return {}

        close = panels["close"].astype(float)
        high = panels.get("high", close).astype(float)
        open_px = panels.get("open", close).astype(float)

        # Gap-safe returns so interior missing bars never erase resumption-day returns
        rets = compute_safe_returns(close)
        results: Dict[str, pd.DataFrame] = {}

        # 1. Momentum 12-1M (skipping last 21 trading days to avoid short-term reversal)
        if "momentum_12_1" in requested:
            mom_raw = close.shift(21) / close.shift(252) - 1.0
            results["momentum_12_1"] = _rank_normalize_wide(mom_raw, groups=tiers)

        # 2. Residual Momentum (Blitz, Huij & Martens 2011): sample-size-invariant mean/std
        if "residual_momentum" in requested:
            mkt_ret = rets.mean(axis=1, skipna=True)
            mkt_var = mkt_ret.rolling(252, min_periods=126).var(ddof=1).replace(0, np.nan)
            rolling_cov = rets.rolling(252, min_periods=126).cov(mkt_ret)
            beta = rolling_cov.div(mkt_var, axis=0).clip(-3.0, 3.0)
            resid = rets - beta.shift(1).mul(mkt_ret, axis=0)
            resid_skip = resid.shift(21)
            resid_mean = resid_skip.rolling(231, min_periods=126).mean()
            resid_std = resid_skip.rolling(231, min_periods=126).std(ddof=1).replace(0, np.nan)
            resid_mom = resid_mean / resid_std
            results["residual_momentum"] = _rank_normalize_wide(resid_mom, groups=tiers)

        # 3. 52-Week High Proximity (George & Hwang 2004)
        if "high_52w_proximity" in requested:
            roll_high = high.rolling(252, min_periods=126).max().replace(0, np.nan)
            prox = (close / roll_high).clip(upper=1.05)
            results["high_52w_proximity"] = _rank_normalize_wide(prox, groups=tiers)

        # 4. Sector-Neutral 5-Day Short-Term Reversal
        if "reversal_5d_sector_neutral" in requested:
            ret_5d = close / close.shift(5) - 1.0
            if sectors:
                sec_series = pd.Series({c: sectors.get(str(c), "Unknown") for c in ret_5d.columns})
                sec_means = ret_5d.T.groupby(sec_series).transform("mean").T
                rel_5d = ret_5d - sec_means
            else:
                rel_5d = ret_5d.sub(ret_5d.mean(axis=1, skipna=True), axis=0)
            results["reversal_5d_sector_neutral"] = _rank_normalize_wide(-rel_5d)

        # 5. Low-Volatility / Betting Against Beta (Frazzini & Pedersen 2014)
        if "low_volatility_bab" in requested:
            vol60 = rets.rolling(60, min_periods=40).std(ddof=1)
            down_vol60 = rets.clip(upper=0.0).rolling(60, min_periods=40).std(ddof=1)
            r_vol = _rank_normalize_wide(-vol60, groups=tiers)
            r_dvol = _rank_normalize_wide(-down_vol60, groups=tiers)
            results["low_volatility_bab"] = _rank_normalize_wide(
                0.5 * r_vol + 0.5 * r_dvol, groups=tiers
            )

        # 6. Overnight Drift (Lou, Polk & Skouras 2019)
        if "overnight_drift" in requested:
            ratio = (open_px / close.shift(1).replace(0, np.nan)).clip(lower=0.80, upper=1.25)
            ov_log = np.log(ratio)
            ov_20d = ov_log.rolling(20, min_periods=15).sum()
            results["overnight_drift"] = _rank_normalize_wide(ov_20d, groups=tiers)

        return results

    def compute_fundamental_quality_value(
        self,
        db_engine: Engine,
        close_wide: pd.DataFrame,
        *,
        tiers: Optional[Dict[str, str]] = None,
        sectors: Optional[Dict[str, str]] = None,
    ) -> pd.DataFrame:
        """Compute lag-safe (+60d SEBI lag), FX- and split-safe cross-sectional Quality + Value.

        Safeguards against real-world Indian equity data pitfalls:
          - Coalesces yfinance `.NS` column drift (``operating_revenue``,
            ``normalized_ebitda``, ``current_debt``, ``share_issued`` per ticker).
          - Enforces strict ``total_assets > 0`` guards so negative-asset rows never
            invert profitability/leverage ratios.
          - Masks USD/INR statement currency mismatches (e.g., ``INFY.NS`` / ``HCLTECH.NS``)
            and extreme split-adjusted-close × unadjusted-shares anomalies out of
            price-denominated ``fcf_yield``, while including currency- & split-invariant
            ``free_cash_flow / total_assets`` for every stock.
          - Excludes Financial Services / Banks from ``-total_debt / total_assets`` so
            deposit-funded banks are not systematically penalized against industrials.
          - Supports sector-neutral ranking when ``sectors`` is supplied (falling back to
            ``tiers`` otherwise).
        """
        if close_wide.empty:
            return pd.DataFrame()

        tickers = [str(c) for c in close_wide.columns]
        fx_mismatched: Set[str] = set()
        db_sectors: Dict[str, str] = {}

        with db_engine.connect() as conn:
            insp = inspect(conn)
            existing_tables = set(insp.get_table_names())
            required_tables = {"balance_sheet", "income_statement", "cash_flow"}
            if not required_tables.issubset(existing_tables):
                return pd.DataFrame(np.nan, index=close_wide.index, columns=close_wide.columns)

            # Inspect company_info for USD/INR financialcurrency mismatch and sector metadata
            if "company_info" in existing_tables:
                ci_cols = {c["name"] for c in insp.get_columns("company_info")}
                wanted_ci = [
                    c for c in ("currency", "financialcurrency", "sector", "updated_at") if c in ci_cols
                ]
                if wanted_ci:
                    cols_sql = ", ".join(["ticker"] + [f'"{c}"' for c in wanted_ci])
                    parts = []
                    for i in range(0, len(tickers), 100):
                        batch = tickers[i : i + 100]
                        q = text(
                            f"SELECT {cols_sql} FROM company_info WHERE ticker IN :tickers"
                        ).bindparams(bindparam("tickers", expanding=True))
                        res = conn.execute(q, {"tickers": batch})
                        parts.append(pd.DataFrame(res.fetchall(), columns=list(res.keys())))
                    ci_df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
                    if not ci_df.empty:
                        if "updated_at" in ci_df.columns:
                            ci_df = ci_df.sort_values(
                                ["ticker", "updated_at"], ascending=[True, False]
                            )
                        ci_df = ci_df.drop_duplicates(subset=["ticker"], keep="first")
                        fx_mismatched = detect_currency_mismatches(ci_df)
                        if "sector" in ci_df.columns:
                            for _, r in ci_df[["ticker", "sector"]].dropna().iterrows():
                                db_sectors[str(r["ticker"])] = str(r["sector"])

            bs_cols = {c["name"] for c in insp.get_columns("balance_sheet")}
            inc_cols = {c["name"] for c in insp.get_columns("income_statement")}
            cf_cols = {c["name"] for c in insp.get_columns("cash_flow")}

            def _read_stmt(table: str, wanted: Set[str], available: set) -> pd.DataFrame:
                present = sorted(c for c in wanted if c in available)
                if not present:
                    return pd.DataFrame(columns=["ticker", "date"])
                cols_sql = ", ".join(["ticker", "date"] + [f'"{c}"' for c in present])
                parts = []
                for i in range(0, len(tickers), 100):
                    batch = tickers[i : i + 100]
                    q = text(
                        f"SELECT {cols_sql} FROM {table} WHERE ticker IN :tickers"
                    ).bindparams(bindparam("tickers", expanding=True))
                    res = conn.execute(q, {"tickers": batch})
                    parts.append(pd.DataFrame(res.fetchall(), columns=list(res.keys())))
                df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=["ticker", "date"])
                if df.empty:
                    return df
                df["date"] = pd.to_datetime(df["date"])
                for c in present:
                    df[c] = pd.to_numeric(df[c], errors="coerce")
                return df.drop_duplicates(subset=["ticker", "date"], keep="last")

            bs_wanted = expand_wanted_columns(
                ["total_assets", "total_debt", "long_term_debt", "short_term_debt", "ordinary_shares_number"]
            )
            inc_wanted = expand_wanted_columns(
                ["gross_profit", "net_income", "total_revenue", "operating_income", "ebitda"]
            ) | {"cost_of_revenue"}
            cf_wanted = expand_wanted_columns(
                ["operating_cash_flow", "free_cash_flow"]
            ) | {"capital_expenditure"}

            bs = _read_stmt("balance_sheet", bs_wanted, bs_cols)
            inc = _read_stmt("income_statement", inc_wanted, inc_cols)
            cf = _read_stmt("cash_flow", cf_wanted, cf_cols)

        if bs.empty and inc.empty and cf.empty:
            return pd.DataFrame(np.nan, index=close_wide.index, columns=close_wide.columns)

        merged = bs
        for other in (inc, cf):
            if not other.empty:
                merged = (
                    other
                    if merged.empty
                    else pd.merge(merged, other, on=["ticker", "date"], how="outer")
                )

        if merged.empty:
            return pd.DataFrame(np.nan, index=close_wide.index, columns=close_wide.columns)

        # Coalesce yfinance .NS column aliases and derive missing fields
        merged = enrich_statement_columns(merged)

        # Strict SEBI reporting filing lag (zero lookahead)
        merged["available_date"] = merged["date"] + pd.Timedelta(days=self.filing_lag_days)
        merged = merged.sort_values(["ticker", "available_date"])

        cal = close_wide.index
        limit_bars = int(self.max_stale_days * 252 / 365)

        def _to_daily_wide(col_name: str) -> pd.DataFrame:
            if col_name not in merged.columns:
                return pd.DataFrame(np.nan, index=cal, columns=close_wide.columns)
            sub = merged[["available_date", "ticker", col_name]].dropna(subset=[col_name])
            if sub.empty:
                return pd.DataFrame(np.nan, index=cal, columns=close_wide.columns)
            sub = sub.drop_duplicates(subset=["available_date", "ticker"], keep="last")
            wide = sub.pivot(index="available_date", columns="ticker", values=col_name).sort_index()
            union_idx = cal.union(wide.index).sort_values()
            aligned = wide.reindex(index=union_idx, columns=close_wide.columns).ffill(
                limit=limit_bars
            )
            return aligned.reindex(cal)

        # Strict assets > 0 guard so negative/zero assets never invert ratios
        assets = _to_daily_wide("total_assets")
        assets = assets.where(assets > 0)

        gross_profit = _to_daily_wide("gross_profit")
        net_income = _to_daily_wide("net_income")
        ocf = _to_daily_wide("operating_cash_flow")
        fcf = _to_daily_wide("free_cash_flow")
        debt = _to_daily_wide("total_debt")

        # Per-ticker fallback across share-count columns (never all().all())
        shares = _to_daily_wide("ordinary_shares_number")
        if "share_issued" in merged.columns:
            shares = shares.combine_first(_to_daily_wide("share_issued"))
        shares = shares.where(shares > 0)

        effective_sectors = dict(db_sectors)
        if sectors:
            effective_sectors.update(sectors)
        rank_groups = effective_sectors if effective_sectors else tiers

        sub_scores: List[pd.DataFrame] = []

        # 1. Gross Profitability (Novy-Marx) — currency & split invariant
        gp_assets = gross_profit / assets
        if gp_assets.notna().any().any():
            sub_scores.append(_rank_normalize_wide(gp_assets, groups=rank_groups))

        # 2. Cash-Flow Accruals Quality (Sloan) — currency & split invariant
        cf_quality = (ocf - net_income) / assets
        if cf_quality.notna().any().any():
            sub_scores.append(_rank_normalize_wide(cf_quality, groups=rank_groups))

        # 3a. Cash Return on Assets (FCF / Total Assets) — 100% FX & split invariant
        fcf_assets = fcf / assets
        if fcf_assets.notna().any().any():
            sub_scores.append(_rank_normalize_wide(fcf_assets, groups=rank_groups))

        # 3b. Price-based FCF Yield — guarded against USD/INR mismatch & split distortion
        mkt_cap = (close_wide * shares).where((close_wide > 0) & (shares > 0))
        fcf_yield = fcf / mkt_cap
        if fx_mismatched:
            mismatch_cols = [c for c in fcf_yield.columns if str(c) in fx_mismatched]
            if mismatch_cols:
                fcf_yield.loc[:, mismatch_cols] = np.nan
        # Guard against unadjusted-share split explosions (|FCF yield| > 100% is almost
        # always a split/bonus share-count seam rather than a genuine 200% cash yield).
        fcf_yield = fcf_yield.where(fcf_yield.abs() <= 1.0)
        if fcf_yield.notna().any().any():
            sub_scores.append(_rank_normalize_wide(fcf_yield, groups=rank_groups))

        # 4. Low Leverage (-Debt / Assets) — exclude banks/financials where debt is operating funding
        neg_lev = -(debt / assets)
        if effective_sectors:
            fin_cols = [
                c for c in neg_lev.columns if is_financial_sector(effective_sectors.get(str(c)))
            ]
            if fin_cols:
                neg_lev.loc[:, fin_cols] = np.nan
        if neg_lev.notna().any().any():
            sub_scores.append(_rank_normalize_wide(neg_lev, groups=rank_groups))

        if not sub_scores:
            return pd.DataFrame(np.nan, index=cal, columns=close_wide.columns)

        sum_panel = pd.DataFrame(0.0, index=cal, columns=close_wide.columns)
        cnt_panel = pd.DataFrame(0.0, index=cal, columns=close_wide.columns)
        for s in sub_scores:
            mask = s.notna()
            sum_panel = sum_panel + s.fillna(0.0)
            cnt_panel = cnt_panel + mask.astype(float)

        composite = sum_panel.div(cnt_panel.replace(0, np.nan))
        return _rank_normalize_wide(composite, groups=rank_groups)

    def latest_signals_frame(
        self,
        factor_panels: Dict[str, pd.DataFrame],
        *,
        factor_weights: Optional[Dict[str, float]] = None,
        top_quantile_threshold: float = 0.20,
    ) -> pd.DataFrame:
        """Convert latest date of factor panels into ``SignalStrengthAllocator`` long format."""
        rows: List[Dict] = []
        for f_name, panel in factor_panels.items():
            if panel is None or panel.empty:
                continue
            valid_rows = panel.dropna(how="all")
            if valid_rows.empty:
                continue
            last_dt = valid_rows.index[-1]
            last_series = valid_rows.iloc[-1].dropna()
            weight = (
                float(factor_weights.get(f_name, 1.0))
                if factor_weights is not None
                else 1.0
            )
            for tk, score in last_series.items():
                s = float(np.clip(score, -1.0, 1.0))
                if s >= top_quantile_threshold:
                    sig = 1
                elif s <= -top_quantile_threshold:
                    sig = -1
                else:
                    sig = 0
                rows.append(
                    {
                        "ticker": str(tk),
                        "date": pd.Timestamp(last_dt),
                        "strategy_name": f"factor_{f_name}",
                        "signal": sig,
                        "signal_strength": abs(s) if sig != 0 else 0.0,
                        "position": sig,
                        "strategy_weight": max(0.0, weight),
                    }
                )
        return pd.DataFrame(rows)
