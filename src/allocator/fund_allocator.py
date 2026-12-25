# trading_system/src/allocator/fund_allocator.py

"""Rules-based signal-strength portfolio allocator (Phase 4 & RL baseline).

Combines multi-strategy signals weighted by out-of-sample validated strategy
quality, sizes positions inversely to realized volatility, enforces single-stock
and sector concentration caps, preserves cash when few opportunities qualify,
and emits concrete BUY / ADD / HOLD / TRIM / SELL actions.
"""

from dataclasses import dataclass
from typing import Dict, Optional

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class AllocationConfig:
    """Configuration for signal-strength risk-managed portfolio allocation."""

    capital: float = 1_000_000.0
    long_only: bool = True
    min_conviction: float = 0.15
    max_positions: int = 20
    max_position_weight: float = 0.10
    max_sector_weight: float = 0.25
    max_gross_exposure: float = 1.00
    min_volatility: float = 0.10
    default_volatility: float = 0.30
    rebalance_threshold: float = 0.01
    use_position: bool = True


OUTPUT_COLUMNS = [
    "ticker",
    "sector",
    "conviction",
    "annualized_vol",
    "close",
    "current_weight",
    "target_weight",
    "delta_weight",
    "target_value",
    "delta_value",
    "est_shares",
    "action",
]


class SignalStrengthAllocator:
    """Allocates capital across stocks using validated strategy conviction and inverse volatility."""

    def __init__(self, config: Optional[AllocationConfig] = None) -> None:
        self.config = config or AllocationConfig()

    def compute_ticker_convictions(
        self,
        signals_df: pd.DataFrame,
        strategy_weights: Optional[Dict[str, float]] = None,
    ) -> pd.Series:
        """Aggregate per-(ticker, strategy) signals into a [-1, +1] conviction score per ticker."""
        if signals_df.empty:
            return pd.Series(dtype=float)

        required = {"ticker", "strategy_name", "signal"}
        missing = required - set(signals_df.columns)
        if missing:
            raise ValueError(f"signals_df missing required columns: {sorted(missing)}")

        df = signals_df.copy()
        if strategy_weights is not None:
            # Explicit strategy_weights override maps per strategy name
            weights = {k: float(v) for k, v in strategy_weights.items() if v is not None and v > 0}
            df["strategy_weight"] = df["strategy_name"].map(weights).fillna(0.0)
        elif "strategy_weight" in df.columns:
            # Scope-aware per-(ticker, strategy) validation quality weight
            df["strategy_weight"] = pd.to_numeric(df["strategy_weight"], errors="coerce").fillna(0.0)
        else:
            df["strategy_weight"] = 1.0

        df = df[df["strategy_weight"] > 0.0]
        if df.empty:
            return pd.Series(dtype=float)

        if self.config.use_position and "position" in df.columns:
            pos_vals = pd.to_numeric(df["position"], errors="coerce")
            sig_vals = pd.to_numeric(df["signal"], errors="coerce")
            sig = pos_vals.where(pos_vals.notna(), sig_vals).fillna(0.0)
        else:
            sig = pd.to_numeric(df["signal"], errors="coerce").fillna(0.0)
        sig_dir = np.sign(sig)

        if "signal_strength" in df.columns:
            raw_strength = pd.to_numeric(df["signal_strength"], errors="coerce").abs()
            # Binary strategies that emit strength=0 or NaN on active signals default to 1.0
            strength = np.where(
                (sig_dir != 0) & (raw_strength.isna() | (raw_strength == 0)),
                1.0,
                raw_strength.fillna(0.0).clip(0.0, 1.0),
            )
        else:
            strength = np.where(sig_dir != 0, 1.0, 0.0)

        df["weighted_vote"] = df["strategy_weight"] * sig_dir * strength

        grouped = df.groupby("ticker", sort=True).agg(
            vote_sum=("weighted_vote", "sum"),
            weight_sum=("strategy_weight", "sum"),
        )
        convictions = (grouped["vote_sum"] / grouped["weight_sum"]).clip(-1.0, 1.0)
        convictions.name = "conviction"
        return convictions

    def _project_weights(
        self,
        raw_weights: pd.Series,
        sectors: Dict[str, str],
    ) -> pd.Series:
        """Project raw weights onto position, sector, and gross exposure caps.

        Preserves cash naturally: if fewer positions qualify than needed to reach
        ``max_gross_exposure`` under ``max_position_weight`` / ``max_sector_weight``,
        remaining capital stays unallocated rather than violating caps.
        """
        cfg = self.config
        if raw_weights.empty:
            return pd.Series(dtype=float)

        # Keep top max_positions by magnitude
        ordered = raw_weights.reindex(raw_weights.abs().sort_values(ascending=False).index)
        selected = ordered.iloc[: cfg.max_positions].copy()
        signs = np.sign(selected)
        mags = selected.abs()

        total_mag = float(mags.sum())
        if total_mag <= 1e-12:
            return pd.Series(0.0, index=selected.index)

        # Scale toward max_gross_exposure first, then iteratively enforce caps
        mags = mags * (cfg.max_gross_exposure / total_mag)

        for _ in range(25):
            prev = mags.copy()

            # 1. Sector concentration cap first so intra-sector inverse-vol ratios are preserved
            if sectors:
                ticker_sectors = pd.Series(
                    {t: sectors.get(t, "Unknown") for t in mags.index}
                )
                sector_totals = mags.groupby(ticker_sectors).sum()
                for sec, sec_total in sector_totals.items():
                    if sec_total > cfg.max_sector_weight + 1e-12:
                        sec_mask = ticker_sectors == sec
                        mags.loc[sec_mask] *= cfg.max_sector_weight / sec_total

            # 2. Single-position cap
            mags = mags.clip(upper=cfg.max_position_weight)

            # 3. Redistribute remaining headroom only to uncapped tickers in uncapped sectors
            current_gross = float(mags.sum())
            slack = cfg.max_gross_exposure - current_gross
            if slack > 1e-9:
                if sectors:
                    ticker_sectors = pd.Series(
                        {t: sectors.get(t, "Unknown") for t in mags.index}
                    )
                    sec_totals = mags.groupby(ticker_sectors).sum()
                    sec_uncapped = ticker_sectors.map(
                        lambda s: sec_totals.get(s, 0.0) < cfg.max_sector_weight - 1e-9
                    )
                else:
                    sec_uncapped = pd.Series(True, index=mags.index)

                pos_uncapped = mags < cfg.max_position_weight - 1e-9
                eligible = pos_uncapped & sec_uncapped
                eligible_sum = float(mags[eligible].sum())
                if eligible.any() and eligible_sum > 1e-12:
                    mags.loc[eligible] += slack * (mags.loc[eligible] / eligible_sum)

            if np.allclose(mags.to_numpy(), prev.to_numpy(), atol=1e-9):
                break

        # Final hard safety clamp so floating-point rounding never exceeds caps
        mags = mags.clip(upper=cfg.max_position_weight)
        if sectors:
            ticker_sectors = pd.Series({t: sectors.get(t, "Unknown") for t in mags.index})
            for sec, sec_total in mags.groupby(ticker_sectors).sum().items():
                if sec_total > cfg.max_sector_weight:
                    mags.loc[ticker_sectors == sec] *= cfg.max_sector_weight / sec_total
        gross = float(mags.sum())
        if gross > cfg.max_gross_exposure:
            mags *= cfg.max_gross_exposure / gross

        return mags * signs

    def allocate(
        self,
        signals_df: pd.DataFrame,
        *,
        strategy_weights: Optional[Dict[str, float]] = None,
        volatilities: Optional[Dict[str, float]] = None,
        sectors: Optional[Dict[str, str]] = None,
        close_prices: Optional[Dict[str, float]] = None,
        current_holdings: Optional[Dict[str, float]] = None,
    ) -> pd.DataFrame:
        """Compute target weights, rupee allocations, and BUY/SELL actions."""
        cfg = self.config
        vol_map = volatilities or {}
        sec_map = sectors or {}
        price_map = close_prices or {}
        curr_map = {k: float(v) for k, v in (current_holdings or {}).items() if abs(v) > 1e-9}

        convictions = self.compute_ticker_convictions(signals_df, strategy_weights)

        if cfg.long_only:
            qualifying = convictions[convictions >= cfg.min_conviction]
        else:
            qualifying = convictions[convictions.abs() >= cfg.min_conviction]

        if not qualifying.empty:
            raw_weights = pd.Series(
                {
                    t: conv / max(float(vol_map.get(t, cfg.default_volatility)), cfg.min_volatility)
                    for t, conv in qualifying.items()
                },
                dtype=float,
            )
            target_weights = self._project_weights(raw_weights, sec_map)
        else:
            target_weights = pd.Series(dtype=float)

        all_tickers = sorted(set(target_weights.index) | set(curr_map.keys()))
        if not all_tickers:
            return pd.DataFrame(columns=OUTPUT_COLUMNS)

        rows = []
        for ticker in all_tickers:
            curr_w = curr_map.get(ticker, 0.0)
            tgt_w = float(target_weights.get(ticker, 0.0))
            delta_w = tgt_w - curr_w

            if abs(curr_w) <= 1e-9 and tgt_w > cfg.rebalance_threshold:
                action = "BUY"
            elif abs(curr_w) <= 1e-9 and tgt_w < -cfg.rebalance_threshold:
                action = "SHORT"
            elif abs(tgt_w) <= 1e-9 and abs(curr_w) > 1e-9:
                action = "SELL" if curr_w > 0 else "COVER"
            elif abs(delta_w) <= cfg.rebalance_threshold:
                action = "HOLD"
            elif delta_w > 0:
                action = "ADD"
            else:
                action = "TRIM"

            close_px = price_map.get(ticker)
            tgt_val = tgt_w * cfg.capital
            delta_val = delta_w * cfg.capital
            est_shares = (
                int(abs(delta_val) // close_px)
                if close_px is not None and close_px > 0
                else 0
            )

            rows.append(
                {
                    "ticker": ticker,
                    "sector": sec_map.get(ticker, "Unknown"),
                    "conviction": float(convictions.get(ticker, 0.0)),
                    "annualized_vol": max(
                        float(vol_map.get(ticker, cfg.default_volatility)),
                        cfg.min_volatility,
                    ),
                    "close": float(close_px) if close_px is not None else np.nan,
                    "current_weight": curr_w,
                    "target_weight": tgt_w,
                    "delta_weight": delta_w,
                    "target_value": tgt_val,
                    "delta_value": delta_val,
                    "est_shares": est_shares,
                    "action": action,
                }
            )

        result = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
        return result.sort_values(
            by=["target_weight", "conviction"], ascending=[False, False]
        ).reset_index(drop=True)
