"""Gap-safe return computation and price-jump anomaly helpers.

Calling ``close_df.pct_change(fill_method=None)`` directly on panels with
interior NaN trading halts or missing-bar holes sets the resumption day's
return to NaN, silently erasing valid multi-day gap returns. Forward-filling
first and masking back to originally observed bars preserves exact
bar-to-bar compounded returns without fabricating returns on missing days.
"""

from typing import Union

import numpy as np
import pandas as pd


def compute_safe_returns(
    close: Union[pd.Series, pd.DataFrame],
) -> Union[pd.Series, pd.DataFrame]:
    """Compute simple returns preserving multi-day resumption returns over interior NaNs.

    For any series/panel where an asset has an interior NaN gap (e.g., trading
    halt or missing bar):
    - Missing days themselves remain ``NaN`` (no fabricated 0% return).
    - The first valid bar after the gap receives the true multi-day return
      ``close[t] / close[t_prev_valid] - 1`` instead of being erased to ``NaN``.
    """
    if close.empty:
        return close.copy()
    filled = close.ffill()
    rets = filled.pct_change(fill_method=None)
    return rets.where(close.notna())


def detect_unadjusted_jumps(
    close: Union[pd.Series, pd.DataFrame],
    jump_threshold: float = 0.35,
) -> Union[pd.Series, pd.DataFrame]:
    """Return boolean mask flagging single-bar jumps exceeding ``jump_threshold``.

    Useful for flagging unadjusted stock splits, bonus issues, demerger cliffs,
    or corrupted Muhurat-session print spikes where ``|ret| > jump_threshold``.
    """
    rets = compute_safe_returns(close)
    return rets.abs() > float(jump_threshold)


def compute_buy_and_hold_returns(close_wide: pd.DataFrame) -> pd.Series:
    """Compute true drifting equal-weight Buy-and-Hold daily returns (#74).

    Unlike ``compute_safe_returns(close_wide).mean(axis=1)`` (which silently
    rebalances to equal weights every single day and captures a phantom
    rebalancing bonus), this starts equal-weighted across all initially valid
    tickers and lets portfolio weights drift naturally with realized returns.
    New mid-period listings enter smoothly at ``1 / n_active`` funded pro-rata
    from existing holdings (no wealth discontinuity on listing day).
    """
    if close_wide is None or close_wide.empty:
        return pd.Series(dtype=float)

    closes = close_wide.sort_index().astype(float)
    rets = compute_safe_returns(closes)
    n_rows, n_cols = closes.shape
    if n_rows < 2 or n_cols == 0:
        return pd.Series(dtype=float)

    close_vals = closes.to_numpy(dtype=float)
    ret_vals = rets.to_numpy(dtype=float)
    valid_px = np.isfinite(close_vals) & (close_vals > 0.0)

    weights = np.zeros(n_cols, dtype=float)
    ever_active = np.zeros(n_cols, dtype=bool)
    port_rets = np.full(n_rows, np.nan, dtype=float)
    initialized = False

    for t in range(n_rows):
        v_t = valid_px[t]
        if not initialized:
            n_init = int(v_t.sum())
            if n_init > 0:
                weights[v_t] = 1.0 / n_init
                ever_active |= v_t
                initialized = True
            continue

        # Realize day-t return on weights held entering day t
        r_t = ret_vals[t]
        active_w = weights > 0.0
        obs_ret = active_w & np.isfinite(r_t)
        if not obs_ret.any():
            port_rets[t] = 0.0
        else:
            # Missing bars carry 0% return until their resumption bar delivers the multi-day return
            eff_r = np.where(obs_ret, r_t, 0.0)
            r_p = float(np.dot(weights, eff_r))
            port_rets[t] = r_p
            denom = max(1e-12, 1.0 + r_p)
            weights = weights * (1.0 + eff_r) / denom
            w_sum = float(weights.sum())
            if w_sum > 1e-12:
                weights /= w_sum

        # Admit newly listed tickers smoothly at close t (earning from t+1 onward)
        new_listings = v_t & (~ever_active)
        m_new = int(new_listings.sum())
        if m_new > 0:
            k_old = int(ever_active.sum())
            total = k_old + m_new
            weights *= k_old / total
            weights[new_listings] = 1.0 / total
            ever_active |= new_listings

    return pd.Series(port_rets, index=closes.index, dtype=float).dropna()
