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
  - ``upside_downside_vol``: Log ratio of 126d upside vs. downside semivolatility
    (Ang, Chen & Xing 2006) — rewards positive volatility asymmetry over crash vol.
  - ``amihud_liquidity_trend``: Sector-neutral improving rupee liquidity
    ``-log(Amihud_20d / Amihud_120d)`` (Amihud 2002) — captures institutional sponsorship.
  - ``peer_industry_momentum``: Leave-one-out peer-industry 126d return
    (Moskowitz & Grinblatt 1999) — pure cross-asset sector theme rotation (zero self-return).
  - ``low_downside_beta``: Sector-neutral negative crash-day beta ``-beta^-`` computed
    strictly on market down-days (Ang, Chen & Xing 2006).
  - ``pca_idiosyncratic_momentum``: Strictly causal multi-factor Dual-PCA residual
    information ratio removing top-K rolling statistical eigenfactors (Blitz, Huij & Martens 2011).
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
    compute_split_only_close,
    detect_currency_mismatches,
    enrich_statement_columns,
    expand_wanted_columns,
    is_financial_sector,
    reconcile_split_adjusted_shares,
)
from src.data._sql_utils import normalize_date_bounds
from src.data.returns import compute_safe_returns

logger = logging.getLogger(__name__)

CROSS_SECTIONAL_FACTORS: Tuple[str, ...] = (
    "momentum_12_1",
    "residual_momentum",
    "high_52w_proximity",
    "reversal_5d_sector_neutral",
    "low_volatility_bab",
    "overnight_drift",
    "upside_downside_vol",
    "amihud_liquidity_trend",
    "peer_industry_momentum",
    "low_downside_beta",
    "pca_idiosyncratic_momentum",
    "fundamental_quality_value",
)

# Validated production multi-factor suite (single source of truth for pipelines).
# Selected a priori from Train-validated factors (2016-2023: all 4 pass q_FDR <= 0.020,
# DSR >= 0.957, p_boot <= 0.007) across four distinct economic mechanisms with the lowest
# pairwise active-return correlation (mean 0.221) and lower beta than raw momentum_12_1:
# beta-stripped trend, overnight institutional auction drift, volatility asymmetry, and
# rupee liquidity acceleration. Defensive risk control belongs in RegimeConfig/vol targeting
# rather than diluting alpha with zero-alpha low-beta factors (low_volatility_bab t=-0.03).
PRODUCTION_FACTORS: Tuple[str, ...] = (
    "residual_momentum",
    "overnight_drift",
    "upside_downside_vol",
    "amihud_liquidity_trend",
)


def _compute_pca_idiosyncratic_momentum(
    rets: pd.DataFrame,
    lookback: int = 126,
    skip_recent: int = 10,
    n_components: int = 5,
    rebalance_step: int = 5,
) -> pd.DataFrame:
    """Strictly causal rolling Dual-PCA idiosyncratic residual momentum.

    Uses the ``(T x T)`` Gram matrix ``G = Z_dm @ Z_dm.T`` eigendecomposition
    (mathematically identical to SVD top-K factor extraction, ~50x faster when
    ``T << N``) on trailing ``lookback`` daily returns up to close ``t``:
      1. Estimates top-K common statistical factor realizations ``U_k`` from
         demeaned, volatility-standardized returns (removing market + sector/style factors).
      2. Projects raw vol-standardized returns onto ``U_k`` so idiosyncratic
         residuals retain each stock's true alpha drift.
      3. Scores each stock by its residual information ratio ``mean(e) / std(e)``
         skipping the last ``skip_recent`` bars to avoid microstructure noise.
    """
    arr = rets.to_numpy(dtype=float)
    n_t, n_s = arr.shape
    scores = np.full((n_t, n_s), np.nan, dtype=float)
    min_obs = max(30, int(lookback * 0.80))

    for t in range(lookback, n_t, max(1, int(rebalance_step))):
        win = arr[t - lookback : t + 1]
        valid_cols = np.sum(np.isfinite(win), axis=0) >= min_obs
        n_valid = int(np.sum(valid_cols))
        if n_valid < 6:
            continue

        w_sub = win[:, valid_cols]
        col_stds = np.nanstd(w_sub, axis=0)
        good_std = np.isfinite(col_stds) & (col_stds > 1e-6)
        idx_cols = np.where(valid_cols)[0][good_std]
        if len(idx_cols) < 6:
            continue

        w_clean = np.where(np.isfinite(win[:, idx_cols]), win[:, idx_cols], 0.0)
        sd = col_stds[good_std]
        z_mat = w_clean / sd
        z_dm = z_mat - np.mean(z_mat, axis=0, keepdims=True)

        try:
            gram = z_dm @ z_dm.T
            eigvals, eigvecs = np.linalg.eigh(gram)
        except np.linalg.LinAlgError:
            continue

        k = min(int(n_components), max(1, len(idx_cols) // 3), len(eigvals) - 1)
        if k < 1:
            continue

        u_k = eigvecs[:, -k:]
        betas = u_k.T @ z_mat
        resid = z_mat - u_k @ betas

        eval_resid = resid[:-skip_recent] if (skip_recent > 0 and resid.shape[0] > skip_recent + 5) else resid
        r_mean = np.mean(eval_resid, axis=0)
        r_std = np.std(eval_resid, axis=0)
        ir = r_mean / np.where(r_std > 1e-6, r_std, np.nan)

        end_fill = min(n_t, t + max(1, int(rebalance_step)))
        scores[t:end_fill, idx_cols] = ir

    return pd.DataFrame(scores, index=rets.index, columns=rets.columns)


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
        # Uses true downside semideviation sqrt(mean(min(r, 0)^2)) rather than std of
        # clipped returns (#70), preserving NaNs for missing bars.
        if "low_volatility_bab" in requested:
            vol60 = rets.rolling(60, min_periods=40).std(ddof=1)
            dn_sq60 = rets.clip(upper=0.0).pow(2)
            down_vol60 = np.sqrt(dn_sq60.rolling(60, min_periods=40).mean())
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

        # 7. Upside vs. Downside Semivolatility Asymmetry (Ang, Chen & Xing 2006)
        # Uses clip().pow(2) so NaN returns remain NaN instead of diluting rolling means (#92).
        if "upside_downside_vol" in requested:
            up_sq = rets.clip(lower=0.0).pow(2)
            dn_sq = rets.clip(upper=0.0).pow(2)
            up_vol = np.sqrt(up_sq.rolling(126, min_periods=63).mean())
            dn_vol = np.sqrt(dn_sq.rolling(126, min_periods=63).mean())
            ud_log = np.log((up_vol + 1e-6) / (dn_vol + 1e-6))
            results["upside_downside_vol"] = _rank_normalize_wide(ud_log, groups=tiers)

        # 8. Amihud Liquidity Improvement Trend (Amihud 2002)
        if "amihud_liquidity_trend" in requested:
            volume = panels.get("volume")
            if volume is not None and not volume.empty:
                turnover = (close * volume.astype(float).clip(lower=0.0)).replace(0.0, np.nan)
                amihud_daily = rets.abs() / turnover
                amihud_20 = amihud_daily.rolling(20, min_periods=12).mean()
                amihud_120 = amihud_daily.rolling(120, min_periods=60).mean()
                liq_imp = -np.log((amihud_20 + 1e-12) / (amihud_120 + 1e-12))
                results["amihud_liquidity_trend"] = _rank_normalize_wide(
                    liq_imp, groups=sectors if sectors else tiers
                )

        # 9. Leave-One-Out Peer Industry Momentum (Moskowitz & Grinblatt 1999)
        if "peer_industry_momentum" in requested:
            ret_126 = close.pct_change(126, fill_method=None)
            ind_mom = pd.DataFrame(np.nan, index=close.index, columns=close.columns)
            if sectors:
                sec_series = pd.Series({c: sectors.get(str(c), "Unknown") for c in close.columns})
                for sec, grp_idx in sec_series.groupby(sec_series).groups.items():
                    grp_cols = list(grp_idx)
                    if sec == "Unknown" or len(grp_cols) < 3:
                        continue
                    sub = ret_126[grp_cols]
                    row_sum = sub.sum(axis=1)
                    row_cnt = sub.notna().sum(axis=1)
                    for c in grp_cols:
                        loo_cnt = row_cnt - sub[c].notna().astype(int)
                        loo_sum = row_sum - sub[c].fillna(0.0)
                        ind_mom[c] = np.where(
                            loo_cnt >= 2, loo_sum / loo_cnt.replace(0, np.nan), np.nan
                        )
            else:
                # Fallback to leave-one-out universe momentum when sector map is absent
                row_sum = ret_126.sum(axis=1)
                row_cnt = ret_126.notna().sum(axis=1)
                for c in close.columns:
                    loo_cnt = row_cnt - ret_126[c].notna().astype(int)
                    loo_sum = row_sum - ret_126[c].fillna(0.0)
                    ind_mom[c] = np.where(
                        loo_cnt >= 2, loo_sum / loo_cnt.replace(0, np.nan), np.nan
                    )
            results["peer_industry_momentum"] = _rank_normalize_wide(ind_mom, groups=tiers)

        # 10. Low Downside Beta (-beta^- computed strictly on market down days)
        if "low_downside_beta" in requested:
            mkt_ret = rets.mean(axis=1, skipna=True)
            down_mkt = mkt_ret < 0.0
            mkt_dn = mkt_ret.where(down_mkt)
            r_dn = rets.where(down_mkt, np.nan)
            mkt_dn_var = mkt_dn.rolling(126, min_periods=30).var(ddof=1).replace(0.0, np.nan)
            cov_dn = r_dn.rolling(126, min_periods=30).cov(mkt_dn)
            downside_beta = cov_dn.div(mkt_dn_var, axis=0).clip(-3.0, 4.0)
            results["low_downside_beta"] = _rank_normalize_wide(
                -downside_beta, groups=sectors if sectors else tiers
            )

        # 11. Multi-Factor Dual-PCA Idiosyncratic Momentum (Blitz, Huij & Martens 2011)
        if "pca_idiosyncratic_momentum" in requested:
            pca_raw = _compute_pca_idiosyncratic_momentum(
                rets, lookback=126, skip_recent=10, n_components=5, rebalance_step=5
            )
            results["pca_idiosyncratic_momentum"] = _rank_normalize_wide(pca_raw, groups=tiers)

        return results

    def compute_fundamental_quality_value(
        self,
        db_engine: Engine,
        close_wide: pd.DataFrame,
        *,
        tiers: Optional[Dict[str, str]] = None,
        sectors: Optional[Dict[str, str]] = None,
        raw_close_wide: Optional[pd.DataFrame] = None,
        splits_df: Optional[pd.DataFrame] = None,
        require_raw_close: bool = False,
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
            if require_raw_close and (raw_close_wide is None or raw_close_wide.empty):
                raise ValueError(
                    "raw_close is required for split-only fundamental valuation"
                )
            return pd.DataFrame()

        tickers = [str(c) for c in close_wide.columns]
        fx_mismatched: Set[str] = set()
        db_sectors: Dict[str, str] = {}
        ref_shares: Dict[str, float] = {}
        loaded_splits: Optional[pd.DataFrame] = None
        loaded_raw_close: Optional[pd.DataFrame] = None

        with db_engine.connect() as conn:
            insp = inspect(conn)
            existing_tables = set(insp.get_table_names())
            required_tables = {"balance_sheet", "income_statement", "cash_flow"}
            statements_available = required_tables.issubset(existing_tables)

            # Inspect company_info for USD/INR financialcurrency mismatch and sector metadata
            if "company_info" in existing_tables:
                ci_cols = {c["name"] for c in insp.get_columns("company_info")}
                wanted_ci = [
                    c
                    for c in (
                        "currency",
                        "financialcurrency",
                        "sector",
                        "sharesoutstanding",
                        "updated_at",
                    )
                    if c in ci_cols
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
                        if "sharesoutstanding" in ci_df.columns:
                            for _, r in ci_df[["ticker", "sharesoutstanding"]].dropna().iterrows():
                                val = pd.to_numeric(r["sharesoutstanding"], errors="coerce")
                                if pd.notna(val) and np.isfinite(val) and float(val) > 0:
                                    ref_shares[str(r["ticker"])] = float(val)

            if splits_df is None and "corporate_actions" in existing_tables:
                ca_cols = {c["name"] for c in insp.get_columns("corporate_actions")}
                if {"ticker", "ex_date", "value"} <= ca_cols:
                    has_action_type = "action_type" in ca_cols
                    action_expr = (
                        "action_type" if has_action_type else "'split' AS action_type"
                    )
                    action_filter = (
                        " AND lower(action_type) LIKE '%split%'"
                        if has_action_type
                        else ""
                    )
                    ca_parts: List[pd.DataFrame] = []
                    for i in range(0, len(tickers), 100):
                        batch = tickers[i : i + 100]
                        q = text(
                            f"""
                            SELECT ticker, ex_date, {action_expr}, value
                            FROM corporate_actions
                            WHERE ticker IN :tickers
                              {action_filter}
                            """
                        ).bindparams(bindparam("tickers", expanding=True))
                        res = conn.execute(q, {"tickers": batch})
                        part = pd.DataFrame(
                            res.fetchall(), columns=list(res.keys())
                        )
                        if not part.empty:
                            ca_parts.append(part)
                    if ca_parts:
                        loaded_splits = pd.concat(ca_parts, ignore_index=True)

            if (
                (raw_close_wide is None or raw_close_wide.empty)
                and "daily_prices" in existing_tables
            ):
                price_cols = {c["name"] for c in insp.get_columns("daily_prices")}
                if "raw_close" in price_cols:
                    norm_from, norm_to = normalize_date_bounds(
                        close_wide.index.min(), close_wide.index.max()
                    )
                    raw_parts: List[pd.DataFrame] = []
                    for i in range(0, len(tickers), 100):
                        batch = tickers[i : i + 100]
                        where = "ticker IN :tickers AND raw_close IS NOT NULL"
                        params: Dict[str, object] = {"tickers": batch}
                        if norm_from is not None:
                            where += " AND date >= :from_date"
                            params["from_date"] = norm_from
                        if norm_to is not None:
                            to_op, to_val = norm_to
                            where += f" AND date {to_op} :to_date"
                            params["to_date"] = to_val
                        q = text(
                            f"""
                            SELECT ticker, date, raw_close
                            FROM daily_prices
                            WHERE {where}
                            """
                        ).bindparams(bindparam("tickers", expanding=True))
                        res = conn.execute(q, params)
                        part = pd.DataFrame(
                            res.fetchall(), columns=list(res.keys())
                        )
                        if not part.empty:
                            raw_parts.append(part)
                    if raw_parts:
                        raw_long = pd.concat(raw_parts, ignore_index=True)
                        raw_long["date"] = pd.to_datetime(
                            raw_long["date"], errors="coerce"
                        )
                        raw_long["raw_close"] = pd.to_numeric(
                            raw_long["raw_close"], errors="coerce"
                        )
                        raw_long = raw_long.dropna(subset=["date", "raw_close"])
                        if not raw_long.empty:
                            pivot = raw_long.pivot_table(
                                index="date",
                                columns="ticker",
                                values="raw_close",
                                aggfunc="last",
                            ).sort_index()
                            loaded_raw_close = pivot.reindex(
                                index=close_wide.index,
                                columns=close_wide.columns,
                            )

            if statements_available:
                bs_cols = {c["name"] for c in insp.get_columns("balance_sheet")}
                inc_cols = {c["name"] for c in insp.get_columns("income_statement")}
                cf_cols = {c["name"] for c in insp.get_columns("cash_flow")}

                def _read_stmt(
                    table: str, wanted: Set[str], available: set
                ) -> pd.DataFrame:
                    present = sorted(c for c in wanted if c in available)
                    if not present:
                        return pd.DataFrame(columns=["ticker", "date"])
                    cols_sql = ", ".join(
                        ["ticker", "date"] + [f'"{c}"' for c in present]
                    )
                    parts = []
                    for i in range(0, len(tickers), 100):
                        batch = tickers[i : i + 100]
                        q = text(
                            f"SELECT {cols_sql} FROM {table} WHERE ticker IN :tickers"
                        ).bindparams(bindparam("tickers", expanding=True))
                        res = conn.execute(q, {"tickers": batch})
                        parts.append(
                            pd.DataFrame(res.fetchall(), columns=list(res.keys()))
                        )
                    df = (
                        pd.concat(parts, ignore_index=True)
                        if parts
                        else pd.DataFrame(columns=["ticker", "date"])
                    )
                    if df.empty:
                        return df
                    df["date"] = pd.to_datetime(df["date"])
                    for c in present:
                        df[c] = pd.to_numeric(df[c], errors="coerce")
                    return df.drop_duplicates(
                        subset=["ticker", "date"], keep="last"
                    )

                bs_wanted = expand_wanted_columns(
                    [
                        "total_assets",
                        "total_debt",
                        "long_term_debt",
                        "short_term_debt",
                        "ordinary_shares_number",
                    ]
                )
                inc_wanted = expand_wanted_columns(
                    [
                        "gross_profit",
                        "net_income",
                        "total_revenue",
                        "operating_income",
                        "ebitda",
                    ]
                ) | {"cost_of_revenue"}
                cf_wanted = expand_wanted_columns(
                    ["operating_cash_flow", "free_cash_flow"]
                ) | {"capital_expenditure"}

                bs = _read_stmt("balance_sheet", bs_wanted, bs_cols)
                inc = _read_stmt("income_statement", inc_wanted, inc_cols)
                cf = _read_stmt("cash_flow", cf_wanted, cf_cols)
            else:
                bs = pd.DataFrame(columns=["ticker", "date"])
                inc = pd.DataFrame(columns=["ticker", "date"])
                cf = pd.DataFrame(columns=["ticker", "date"])

        effective_splits = splits_df if splits_df is not None else loaded_splits
        if raw_close_wide is not None and not raw_close_wide.empty:
            raw_prices = raw_close_wide.reindex(
                index=close_wide.index, columns=close_wide.columns
            )
        elif loaded_raw_close is not None and not loaded_raw_close.empty:
            raw_prices = loaded_raw_close
        else:
            raw_prices = None

        if require_raw_close and (
            raw_prices is None or raw_prices.dropna(how="all").empty
        ):
            raise ValueError(
                "raw_close is required for split-only fundamental valuation; "
                "refusing to fall back to dividend-adjusted close"
            )
        if raw_prices is not None and not raw_prices.dropna(how="all").empty:
            valuation_close = compute_split_only_close(
                raw_prices, effective_splits
            )
        else:
            logger.warning(
                "raw_close unavailable for fundamental_quality_value; "
                "falling back to existing close series"
            )
            valuation_close = close_wide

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
        if effective_splits is not None and not effective_splits.empty:
            merged = reconcile_split_adjusted_shares(
                merged,
                effective_splits,
                reference_shares=ref_shares or None,
            )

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
        mkt_cap = (valuation_close * shares).where(
            (valuation_close > 0) & (shares > 0)
        )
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
        top_pct: float = 0.10,
        top_quantile_threshold: Optional[float] = None,
    ) -> pd.DataFrame:
        """Convert latest date of factor panels into ``SignalStrengthAllocator`` long format.

        Rank-normalized scores live uniformly on ``[-1, +1]``, so selecting the
        top/bottom ``top_pct`` quantile requires ``|score| >= 1 - 2 * top_pct``
        (e.g., ``top_pct=0.10`` -> ``0.80``, matching ``simulate_factor_portfolio``; #56).
        Passing ``top_quantile_threshold`` overrides the raw score cutoff explicitly.
        """
        score_cutoff = (
            float(top_quantile_threshold)
            if top_quantile_threshold is not None
            else float(1.0 - 2.0 * np.clip(top_pct, 0.01, 0.49))
        )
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
                if s >= score_cutoff:
                    sig = 1
                elif s <= -score_cutoff:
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
