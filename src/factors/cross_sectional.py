# trading_system/src/factors/cross_sectional.py

"""Vectorized cross-sectional equity alpha factors (zero lookahead).

All factors operate across the full cross-section of stocks on each trading day
and output clean, continuous scores normalized to ``[-1.0, +1.0]``:
  - ``momentum_12_1``: 12-month return skipping the most recent month (Jegadeesh & Titman).
  - ``residual_momentum``: Beta-stripped 12-1M idiosyncratic Sharpe (Blitz, Huij & Martens).
  - ``high_52w_proximity``: Close / 252-day rolling high (George & Hwang).
  - ``reversal_5d_sector_neutral``: Sector-demeaned 5-day contrarian reversal.
  - ``low_volatility_bab``: Low realized & downside volatility rank (Frazzini & Pedersen).
  - ``overnight_drift``: 20-day cumulative overnight log-return (Lou, Polk & Skouras).
  - ``fundamental_quality_value``: Lag-safe (+60-day SEBI filing lag) composite of
    Gross Profitability, Cash-Flow Accruals Quality, FCF Yield, and Low Leverage.
"""

import logging
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine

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

    If ``groups`` (e.g., market-cap tier or sector) is supplied, ranks within
    each group on every date (falling back to full-universe rank for tiny groups)
    so factor exposures remain cap- or sector-neutral.
    """
    if panel.empty:
        return panel.copy()

    def _to_unit_interval(df_sub: pd.DataFrame) -> pd.DataFrame:
        n_valid = df_sub.notna().sum(axis=1)
        ranks = df_sub.rank(axis=1, method="average", ascending=True)
        # Map [1..N] -> [-1..+1]; single-element rows map to 0.0
        denom = (n_valid - 1).replace(0, np.nan)
        scaled = 2.0 * (ranks - 1.0).div(denom, axis=0) - 1.0
        scaled = scaled.where(n_valid > 1, np.where(df_sub.notna(), 0.0, np.nan))
        return scaled

    if not groups:
        return _to_unit_interval(panel)

    # Group columns by label
    col_groups: Dict[str, List[str]] = {}
    for col in panel.columns:
        g = groups.get(str(col), "__OTHER__")
        col_groups.setdefault(g, []).append(col)

    out = pd.DataFrame(np.nan, index=panel.index, columns=panel.columns, dtype=float)
    fallback_cols: List[str] = []
    for _, cols in col_groups.items():
        if len(cols) >= min_group_size:
            out[cols] = _to_unit_interval(panel[cols])
        else:
            fallback_cols.extend(cols)

    if fallback_cols:
        full_ranked = _to_unit_interval(panel)
        out[fallback_cols] = full_ranked[fallback_cols]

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

        rets = close.pct_change(fill_method=None)
        results: Dict[str, pd.DataFrame] = {}

        # 1. Momentum 12-1M (skipping last 21 trading days to avoid short-term reversal)
        if "momentum_12_1" in requested:
            mom_raw = close.shift(21) / close.shift(252) - 1.0
            results["momentum_12_1"] = _rank_normalize_wide(mom_raw, groups=tiers)

        # 2. Residual Momentum (Blitz, Huij & Martens 2011): beta-stripped 12-1M Sharpe
        if "residual_momentum" in requested:
            mkt_ret = rets.mean(axis=1, skipna=True)
            mkt_var = mkt_ret.rolling(252, min_periods=126).var(ddof=1).replace(0, np.nan)
            rolling_cov = rets.rolling(252, min_periods=126).cov(mkt_ret)
            beta = rolling_cov.div(mkt_var, axis=0).clip(-3.0, 3.0)
            # Lag beta by 1 day so day-t residual uses strictly prior beta estimate
            resid = rets - beta.shift(1).mul(mkt_ret, axis=0)
            resid_skip = resid.shift(21)
            resid_sum = resid_skip.rolling(231, min_periods=126).sum()
            resid_std = resid_skip.rolling(231, min_periods=126).std(ddof=1).replace(0, np.nan)
            resid_mom = resid_sum / resid_std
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
                # Demean within each NSE sector per day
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
            results["low_volatility_bab"] = _rank_normalize_wide(0.5 * r_vol + 0.5 * r_dvol, groups=tiers)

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
    ) -> pd.DataFrame:
        """Compute lag-safe (+60-day SEBI filing lag) cross-sectional Quality + Value panel.

        Combines:
          - Gross Profitability (``gross_profit / total_assets``, Novy-Marx)
          - Cash-Flow Quality / Low Accruals (``(operating_cash_flow - net_income) / total_assets``)
          - Free Cash Flow Yield (``free_cash_flow / market_cap``)
          - Low Leverage (``-total_debt / total_assets``)
        """
        if close_wide.empty:
            return pd.DataFrame()

        tickers = [str(c) for c in close_wide.columns]
        with db_engine.connect() as conn:
            insp = inspect(conn)
            required_tables = {"balance_sheet", "income_statement", "cash_flow"}
            if not required_tables.issubset(set(insp.get_table_names())):
                return pd.DataFrame(np.nan, index=close_wide.index, columns=close_wide.columns)

            bs_cols = {c["name"] for c in insp.get_columns("balance_sheet")}
            inc_cols = {c["name"] for c in insp.get_columns("income_statement")}
            cf_cols = {c["name"] for c in insp.get_columns("cash_flow")}

            def _read_stmt(table: str, wanted: List[str], available: set) -> pd.DataFrame:
                present = [c for c in wanted if c in available]
                if not present:
                    return pd.DataFrame(columns=["ticker", "date"])
                cols_sql = ", ".join(["ticker", "date"] + [f'"{c}"' for c in present])
                placeholders = ", ".join([f":t{i}" for i in range(len(tickers))])
                params = {f"t{i}": tk for i, tk in enumerate(tickers)}
                q = text(f"SELECT {cols_sql} FROM {table} WHERE ticker IN ({placeholders})")
                res = conn.execute(q, params)
                df = pd.DataFrame(res.fetchall(), columns=list(res.keys()))
                if df.empty:
                    return df
                df["date"] = pd.to_datetime(df["date"])
                for c in present:
                    df[c] = pd.to_numeric(df[c], errors="coerce")
                return df.drop_duplicates(subset=["ticker", "date"], keep="last")

            bs = _read_stmt(
                "balance_sheet",
                ["total_assets", "total_debt", "ordinary_shares_number", "share_issued"],
                bs_cols,
            )
            inc = _read_stmt(
                "income_statement",
                ["gross_profit", "net_income", "total_revenue", "operating_income"],
                inc_cols,
            )
            cf = _read_stmt(
                "cash_flow",
                ["operating_cash_flow", "free_cash_flow"],
                cf_cols,
            )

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

        # Apply strict filing lag so fiscal period-end statements are never used before publication
        merged["available_date"] = merged["date"] + pd.Timedelta(days=self.filing_lag_days)
        merged = merged.sort_values(["ticker", "available_date"])

        # Helper to forward-fill a statement metric onto the daily trading calendar with staleness cap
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
            # Reindex to union of filing dates & trading dates, forward-fill, then slice to trading dates
            union_idx = cal.union(wide.index).sort_values()
            aligned = wide.reindex(index=union_idx, columns=close_wide.columns).ffill(limit=limit_bars)
            return aligned.reindex(cal)

        assets = _to_daily_wide("total_assets").replace(0, np.nan)
        gross_profit = _to_daily_wide("gross_profit")
        net_income = _to_daily_wide("net_income")
        ocf = _to_daily_wide("operating_cash_flow")
        fcf = _to_daily_wide("free_cash_flow")
        debt = _to_daily_wide("total_debt")
        shares = _to_daily_wide("ordinary_shares_number")
        if shares.isna().all().all():
            shares = _to_daily_wide("share_issued")

        sub_scores: List[pd.DataFrame] = []

        # 1. Gross Profitability (Novy-Marx)
        gp_assets = gross_profit / assets
        if gp_assets.notna().any().any():
            sub_scores.append(_rank_normalize_wide(gp_assets, groups=tiers))

        # 2. Cash-Flow Accruals Quality (Sloan)
        cf_quality = (ocf - net_income) / assets
        if cf_quality.notna().any().any():
            sub_scores.append(_rank_normalize_wide(cf_quality, groups=tiers))

        # 3. Free Cash Flow Yield (uses live daily close * shares as market cap)
        mkt_cap = (close_wide * shares).replace(0, np.nan)
        fcf_yield = fcf / mkt_cap
        if fcf_yield.notna().any().any():
            sub_scores.append(_rank_normalize_wide(fcf_yield, groups=tiers))

        # 4. Low Leverage (-Debt / Assets)
        neg_lev = -(debt / assets)
        if neg_lev.notna().any().any():
            sub_scores.append(_rank_normalize_wide(neg_lev, groups=tiers))

        if not sub_scores:
            return pd.DataFrame(np.nan, index=cal, columns=close_wide.columns)

        # Average available sub-factor scores per (date, ticker) without requiring all 4 present
        sum_panel = pd.DataFrame(0.0, index=cal, columns=close_wide.columns)
        cnt_panel = pd.DataFrame(0.0, index=cal, columns=close_wide.columns)
        for s in sub_scores:
            mask = s.notna()
            sum_panel = sum_panel + s.fillna(0.0)
            cnt_panel = cnt_panel + mask.astype(float)

        composite = sum_panel.div(cnt_panel.replace(0, np.nan))
        return _rank_normalize_wide(composite, groups=tiers)

    def latest_signals_frame(
        self,
        factor_panels: Dict[str, pd.DataFrame],
        *,
        factor_weights: Optional[Dict[str, float]] = None,
        top_quantile_threshold: float = 0.20,
    ) -> pd.DataFrame:
        """Convert latest date of factor panels into ``SignalStrengthAllocator`` long format.

        Maps continuous scores ``s in [-1, +1]`` to:
          - ``signal = +1`` if ``s >= top_quantile_threshold`` (top ~40% or tighter)
          - ``signal = -1`` if ``s <= -top_quantile_threshold``
          - ``signal = 0`` otherwise
          - ``signal_strength = abs(s)`` in ``[0, 1]``
        """
        rows: List[Dict] = []
        for f_name, panel in factor_panels.items():
            if panel is None or panel.empty:
                continue
            # Use the latest row that has at least 1 non-NaN score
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
