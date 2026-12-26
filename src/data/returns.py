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
