# trading_system/src/allocator/fund_allocator.py

"""Rules-based signal-strength portfolio allocator (Phase 4 & RL baseline).

Combines multi-strategy signals weighted by out-of-sample validated strategy
quality, sizes positions inversely to realized volatility, enforces single-stock,
sector, gross-exposure, and optional portfolio-volatility caps, preserves cash
when few opportunities qualify, and emits concrete BUY / SHORT / ADD / HOLD /
TRIM / SELL / COVER / REVERSE_LONG / REVERSE_SHORT actions.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional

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
    # Moderate default strength when a holding position has signal_strength==0/NaN
    # (prevents stale impulse holds from outvoting fresh normalized entries).
    default_hold_strength: float = 0.50
    # Divide votes by full configured strategy weight sum so IPOs missing warmup on
    # most strategies cannot receive inflated 1.0 conviction from 1 lone strategy.
    use_full_weight_denominator: bool = True
    # Optional annualized portfolio volatility ceiling (e.g., 0.18). None = disabled.
    target_portfolio_vol: Optional[float] = None
    assumed_avg_correlation: float = 0.35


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
        """Aggregate per-(ticker, strategy) signals into a [-1, +1] conviction score per ticker.

        Safeguards:
          - Never flips contradicting signed strengths into positive confirmation
            (e.g., bearish ``signal_strength < 0`` while ``position == +1`` yields ``0.0``).
          - Uses ``default_hold_strength`` (default 0.50) rather than 1.00 when a held
            position carries ``signal_strength == 0`` or ``NaN``, eliminating entry-vs-hold
            conviction inversion.
          - Uses the full configured strategy weight sum as denominator so stocks with
            sparse strategy coverage (recent IPOs) cannot get artificially inflated conviction.
        """
        if signals_df.empty:
            return pd.Series(dtype=float)

        required = {"ticker", "strategy_name", "signal"}
        missing = required - set(signals_df.columns)
        if missing:
            raise ValueError(f"signals_df missing required columns: {sorted(missing)}")

        df = signals_df.copy()
        configured_total_weight: Optional[float] = None

        if strategy_weights is not None:
            weights = {
                k: float(v) for k, v in strategy_weights.items() if v is not None and v > 0
            }
            df["strategy_weight"] = df["strategy_name"].map(weights).fillna(0.0)
            configured_total_weight = float(sum(weights.values())) if weights else 0.0
        elif "strategy_weight" in df.columns:
            df["strategy_weight"] = pd.to_numeric(
                df["strategy_weight"], errors="coerce"
            ).fillna(0.0)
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
        sig_dir = np.sign(sig).to_numpy(dtype=float)

        hold_str = float(np.clip(self.config.default_hold_strength, 0.0, 1.0))
        if "signal_strength" in df.columns:
            raw_s = pd.to_numeric(df["signal_strength"], errors="coerce").to_numpy(dtype=float)
            # Signed-strength alignment:
            # - Positive raw_s confirms either long or short (unsigned magnitude in [0, 1])
            # - Negative raw_s only confirms a short (sig_dir < 0); contradicts a long (-> 0.0)
            # - Zero/NaN on an active position uses moderate default_hold_strength
            is_missing_or_zero = (~np.isfinite(raw_s)) | (raw_s == 0.0)
            contradicts_long = (sig_dir > 0) & np.isfinite(raw_s) & (raw_s < 0.0)
            magnitude = np.clip(np.abs(np.where(np.isfinite(raw_s), raw_s, 0.0)), 0.0, 1.0)
            strength = np.where(
                sig_dir == 0,
                0.0,
                np.where(
                    contradicts_long,
                    0.0,
                    np.where(is_missing_or_zero, hold_str, magnitude),
                ),
            )
        else:
            strength = np.where(sig_dir != 0, hold_str, 0.0)

        df["weighted_vote"] = df["strategy_weight"].to_numpy(dtype=float) * sig_dir * strength

        grouped = df.groupby("ticker", sort=True).agg(
            vote_sum=("weighted_vote", "sum"),
            weight_sum=("strategy_weight", "sum"),
        )

        if self.config.use_full_weight_denominator:
            if configured_total_weight is not None and configured_total_weight > 0.0:
                denom = np.maximum(grouped["weight_sum"], configured_total_weight)
            else:
                # Infer full active strategy weight sum across strategies present in df
                per_strat_weight = df.groupby("strategy_name")["strategy_weight"].median()
                inferred_total = float(per_strat_weight.sum())
                denom = np.maximum(grouped["weight_sum"], inferred_total)
        else:
            denom = grouped["weight_sum"]

        convictions = (grouped["vote_sum"] / denom.replace(0, np.nan)).fillna(0.0).clip(-1.0, 1.0)
        convictions.name = "conviction"
        return convictions

    def _project_weights(
        self,
        raw_weights: pd.Series,
        sectors: Dict[str, str],
        volatilities: Optional[Dict[str, float]] = None,
    ) -> pd.Series:
        """Project raw weights onto position, sector, gross-exposure, and vol-target caps."""
        cfg = self.config
        if raw_weights.empty:
            return pd.Series(dtype=float)

        ordered = raw_weights.reindex(raw_weights.abs().sort_values(ascending=False).index)
        # Sector-aware candidate selection BEFORE truncating to max_positions (#73):
        # prevents a single overcrowded sector from consuming all slots and leaving
        # massive idle cash once max_sector_weight caps that sector.
        if sectors and cfg.max_sector_weight < cfg.max_gross_exposure - 1e-9:
            per_slot_ref = min(
                cfg.max_position_weight,
                cfg.max_gross_exposure / max(1, cfg.max_positions),
            )
            pass1_per_sector = max(
                1, int(np.ceil(cfg.max_sector_weight / max(1e-9, per_slot_ref)))
            )
            picked: List[str] = []
            skipped: List[str] = []
            sec_counts: Dict[str, int] = {}
            for tk in ordered.index:
                if len(picked) >= cfg.max_positions:
                    break
                sec = sectors.get(str(tk), "Unknown")
                if sec_counts.get(sec, 0) < pass1_per_sector:
                    picked.append(tk)
                    sec_counts[sec] = sec_counts.get(sec, 0) + 1
                else:
                    skipped.append(tk)
            # Backfill remaining slots only for sectors that haven't saturated max_sector_weight
            if len(picked) < cfg.max_positions and skipped:
                for tk in skipped:
                    if len(picked) >= cfg.max_positions:
                        break
                    sec = sectors.get(str(tk), "Unknown")
                    if sec_counts.get(sec, 0) * cfg.max_position_weight < cfg.max_sector_weight - 1e-9:
                        picked.append(tk)
                        sec_counts[sec] = sec_counts.get(sec, 0) + 1
            selected = ordered.loc[picked].copy()
        else:
            selected = ordered.iloc[: cfg.max_positions].copy()
        signs = np.sign(selected)
        mags = selected.abs()

        total_mag = float(mags.sum())
        if total_mag <= 1e-12:
            return pd.Series(0.0, index=selected.index)

        mags = mags * (cfg.max_gross_exposure / total_mag)

        for _ in range(25):
            prev = mags.copy()

            if sectors:
                ticker_sectors = pd.Series(
                    {t: sectors.get(t, "Unknown") for t in mags.index}
                )
                sector_totals = mags.groupby(ticker_sectors).sum()
                for sec, sec_total in sector_totals.items():
                    if sec_total > cfg.max_sector_weight + 1e-12:
                        sec_mask = ticker_sectors == sec
                        mags.loc[sec_mask] *= cfg.max_sector_weight / sec_total

            mags = mags.clip(upper=cfg.max_position_weight)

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

        mags = mags.clip(upper=cfg.max_position_weight)
        if sectors:
            ticker_sectors = pd.Series({t: sectors.get(t, "Unknown") for t in mags.index})
            for sec, sec_total in mags.groupby(ticker_sectors).sum().items():
                if sec_total > cfg.max_sector_weight:
                    mags.loc[ticker_sectors == sec] *= cfg.max_sector_weight / sec_total
        gross = float(mags.sum())
        if gross > cfg.max_gross_exposure:
            mags *= cfg.max_gross_exposure / gross

        signed_w = mags * signs

        # Optional portfolio-level volatility targeting (de-risks smoothly, never levers up)
        if cfg.target_portfolio_vol is not None and cfg.target_portfolio_vol > 0:
            vol_map = volatilities or {}
            wv = np.array(
                [
                    signed_w.loc[t] * max(float(vol_map.get(t, cfg.default_volatility)), cfg.min_volatility)
                    for t in signed_w.index
                ],
                dtype=float,
            )
            rho = float(np.clip(cfg.assumed_avg_correlation, 0.0, 1.0))
            diag_var = float(np.sum(wv ** 2))
            off_diag = float(np.sum(wv) ** 2 - diag_var)
            est_var = max(0.0, diag_var + rho * off_diag)
            est_vol = float(np.sqrt(est_var))
            if est_vol > cfg.target_portfolio_vol:
                signed_w = signed_w * (cfg.target_portfolio_vol / est_vol)

        return signed_w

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
        """Compute target weights, rupee allocations, and unambiguous trade actions."""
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
            target_weights = self._project_weights(raw_weights, sec_map, vol_map)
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

            is_unowned = abs(curr_w) <= 1e-9
            is_exiting = abs(tgt_w) <= 1e-9

            if is_unowned:
                if tgt_w > cfg.rebalance_threshold:
                    action = "BUY"
                elif tgt_w < -cfg.rebalance_threshold:
                    action = "SHORT"
                else:
                    # Skip unowned sub-threshold noise rather than emitting bogus HOLD orders
                    continue
            elif is_exiting:
                action = "SELL" if curr_w > 0 else "COVER"
            elif curr_w * tgt_w < 0.0:
                # Explicit sign flip across zero (long <-> short reversal)
                action = "REVERSE_SHORT" if tgt_w < 0 else "REVERSE_LONG"
            elif abs(delta_w) <= cfg.rebalance_threshold:
                action = "HOLD"
            elif abs(tgt_w) > abs(curr_w):
                # Increasing magnitude on either long or short side
                action = "ADD"
            else:
                # Reducing magnitude on either long or short side
                action = "TRIM"

            close_px = price_map.get(ticker)
            tgt_val = tgt_w * cfg.capital
            delta_val = 0.0 if action == "HOLD" else delta_w * cfg.capital
            est_shares = (
                0
                if action == "HOLD"
                else (
                    int(abs(delta_val) // close_px)
                    if close_px is not None and close_px > 0
                    else 0
                )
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
                    "delta_weight": 0.0 if action == "HOLD" else delta_w,
                    "target_value": tgt_val,
                    "delta_value": delta_val,
                    "est_shares": est_shares,
                    "action": action,
                }
            )

        if not rows:
            return pd.DataFrame(columns=OUTPUT_COLUMNS)

        result = pd.DataFrame(rows, columns=OUTPUT_COLUMNS)
        return result.sort_values(
            by=["target_weight", "conviction"], ascending=[False, False]
        ).reset_index(drop=True)
