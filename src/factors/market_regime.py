# trading_system/src/factors/market_regime.py

"""Market breadth, cross-sectional dispersion, and volatility regime detector.

Computes observable market-state features strictly from prices up to close ``t``
(zero lookahead) and maps them into a gross exposure multiplier so the allocator
automatically scales down risk and raises cash during market stress.
"""

from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class RegimeConfig:
    """Thresholds for regime classification and exposure throttling."""

    breadth_short_window: int = 50
    breadth_long_window: int = 200
    vol_short_window: int = 20
    vol_long_window: int = 120
    dispersion_window: int = 20
    caution_vol_ratio: float = 1.35
    crisis_vol_ratio: float = 1.75
    caution_breadth_200: float = 0.50
    crisis_breadth_50: float = 0.25
    crisis_breadth_200: float = 0.35
    bull_exposure: float = 1.00
    caution_exposure: float = 0.60
    crisis_exposure: float = 0.25


def compute_market_regime(
    close_wide: pd.DataFrame,
    config: Optional[RegimeConfig] = None,
) -> pd.DataFrame:
    """Compute daily market breadth, volatility regime, and exposure throttle.

    Args:
        close_wide: Wide DataFrame of daily closing prices indexed by ``date``
            with ticker symbols as columns.
        config: Optional ``RegimeConfig`` thresholds.

    Returns:
        DataFrame indexed by ``date`` with columns:
        ``breadth_50dma``, ``breadth_200dma``, ``market_vol_20d``,
        ``market_vol_120d``, ``vol_ratio``, ``dispersion_20d``,
        ``regime``, and ``exposure_multiplier``.
    """
    cfg = config or RegimeConfig()
    if close_wide is None or close_wide.empty:
        return pd.DataFrame(
            columns=[
                "breadth_50dma",
                "breadth_200dma",
                "market_vol_20d",
                "market_vol_120d",
                "vol_ratio",
                "dispersion_20d",
                "regime",
                "exposure_multiplier",
            ]
        )

    closes = close_wide.sort_index()
    sma_short = closes.rolling(cfg.breadth_short_window, min_periods=max(10, cfg.breadth_short_window // 2)).mean()
    sma_long = closes.rolling(cfg.breadth_long_window, min_periods=max(20, cfg.breadth_long_window // 2)).mean()

    valid_short = closes.notna() & sma_short.notna()
    valid_long = closes.notna() & sma_long.notna()
    breadth_50 = ((closes > sma_short) & valid_short).sum(axis=1) / valid_short.sum(axis=1).replace(0, np.nan)
    breadth_200 = ((closes > sma_long) & valid_long).sum(axis=1) / valid_long.sum(axis=1).replace(0, np.nan)

    rets = closes.pct_change(fill_method=None)
    mkt_ret = rets.mean(axis=1, skipna=True)
    vol_short = mkt_ret.rolling(cfg.vol_short_window, min_periods=max(5, cfg.vol_short_window // 2)).std(ddof=1) * np.sqrt(252.0)
    vol_long = mkt_ret.rolling(cfg.vol_long_window, min_periods=max(20, cfg.vol_long_window // 2)).std(ddof=1) * np.sqrt(252.0)
    vol_ratio = (vol_short / vol_long.replace(0, np.nan)).fillna(1.0)

    xs_disp = rets.std(axis=1, skipna=True).rolling(cfg.dispersion_window, min_periods=5).mean()

    b50 = breadth_50.fillna(0.5)
    b200 = breadth_200.fillna(0.5)

    is_crisis = (vol_ratio >= cfg.crisis_vol_ratio) | (
        (b50 < cfg.crisis_breadth_50) & (b200 < cfg.crisis_breadth_200)
    )
    is_caution = (~is_crisis) & (
        (vol_ratio >= cfg.caution_vol_ratio) | (b200 < cfg.caution_breadth_200)
    )

    regime = np.where(is_crisis, "CRISIS_DEFENSIVE", np.where(is_caution, "CHOPPY_CAUTION", "BULL_CALM"))
    exposure = np.where(
        is_crisis,
        cfg.crisis_exposure,
        np.where(is_caution, cfg.caution_exposure, cfg.bull_exposure),
    )

    return pd.DataFrame(
        {
            "breadth_50dma": breadth_50.astype(float),
            "breadth_200dma": breadth_200.astype(float),
            "market_vol_20d": vol_short.astype(float),
            "market_vol_120d": vol_long.astype(float),
            "vol_ratio": vol_ratio.astype(float),
            "dispersion_20d": xs_disp.astype(float),
            "regime": regime,
            "exposure_multiplier": exposure.astype(float),
        },
        index=closes.index,
    )
