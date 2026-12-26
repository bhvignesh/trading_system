# trading_system/src/strategies/risk_management.py

"""
Stateful Risk Management & Triple-Barrier Exit Module for Trading Strategies.

Supports both legacy fixed-percentage barriers and volatility-scaled ATR /
Triple-Barrier exits (Lopez de Prado, *Advances in Financial Machine Learning*):
  - Fixed-% barriers: ``stop_loss_pct``, ``take_profit_pct``, ``trailing_stop_pct``.
  - ATR-scaled barriers: ``stop_loss_atr``, ``take_profit_atr``, ``trailing_stop_atr``
    (Chandelier Exit), scaled by Wilder's ``ATR(atr_period)`` so low-vol and
    high-vol stocks face the same statistical risk unit.
  - Optional uncapped upside: set ``take_profit_pct=None`` / ``0.0`` (or omit
    ``take_profit_atr`` in ATR mode) to preserve positive right-tail skewness
    on trend-following and momentum strategies.
  - Optional Time Barrier: ``max_holding_days`` exits stagnant trades cleanly.
  - Realistic gap-through stop fills using bar ``open`` when available (never
    filling an overnight gap-down stop at an untraded interior stop price).
  - Exact daily mark-to-market net-of-cost return stream (``mtm_return``) whose
    compounded product matches realized trade equity (for both longs & shorts).
"""

import logging
from typing import Dict, Optional, Tuple, Union

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

_UNSET = object()


def _compute_atr_array(
    high: np.ndarray,
    low: np.ndarray,
    close: np.ndarray,
    period: int = 14,
) -> np.ndarray:
    """Compute Wilder's Average True Range (ATR) causally and resiliently to NaNs.

    A single missing/NaN bar carries the previous ATR forward rather than
    permanently poisoning all subsequent ATR values.
    """
    n = len(close)
    if n == 0:
        return np.array([], dtype=float)

    atr = np.zeros(n, dtype=float)
    alpha = 1.0 / max(1, int(period))

    prev_close = np.nan
    prev_atr = 0.0
    initialized = False

    for i in range(n):
        h = high[i]
        lo = low[i]
        c = close[i]

        if np.isfinite(h) and np.isfinite(lo):
            hl = max(0.0, h - lo)
            if np.isfinite(prev_close):
                tr_i = max(hl, abs(h - prev_close), abs(lo - prev_close))
            else:
                tr_i = hl

            if not initialized:
                prev_atr = tr_i
                initialized = True
            else:
                prev_atr = alpha * tr_i + (1.0 - alpha) * prev_atr

        atr[i] = prev_atr
        if np.isfinite(c):
            prev_close = c

    return atr


class RiskManager:
    """
    Applies stateful risk management rules to trading signals, supporting both
    fixed-percentage and ATR-scaled Triple-Barrier / Chandelier exits.
    """

    def __init__(
        self,
        stop_loss_pct: Optional[float] = _UNSET,
        take_profit_pct: Optional[float] = _UNSET,
        trailing_stop_pct: Optional[float] = 0.0,
        slippage_pct: float = 0.001,
        transaction_cost_pct: float = 0.001,
        *,
        stop_loss_atr: Optional[float] = None,
        take_profit_atr: Optional[float] = None,
        trailing_stop_atr: Optional[float] = None,
        atr_period: int = 14,
        max_holding_days: Optional[int] = None,
        reenter_on_same_signal: bool = False,
        exit_on_zero_signal: bool = True,
    ):
        """
        Initialize the RiskManager.

        Backwards-compatible defaults:
          - Calling ``RiskManager()`` uses ``stop_loss_pct=0.05``, ``take_profit_pct=0.10``,
            ``trailing_stop_pct=0.0``.
          - When any ATR barrier (``stop_loss_atr``, ``take_profit_atr``, ``trailing_stop_atr``)
            is provided, omitted ``stop_loss_pct`` / ``take_profit_pct`` default to ``0.0``
            (disabled) so ATR Chandelier strategies enjoy uncapped upside automatically.
          - Passing ``take_profit_pct=None`` or ``0.0`` disables take-profit in percentage mode.
        """
        using_atr = any(
            v is not None and v > 0
            for v in (stop_loss_atr, take_profit_atr, trailing_stop_atr)
        )

        if stop_loss_pct is _UNSET:
            stop_loss_pct = 0.0 if (stop_loss_atr is not None and stop_loss_atr > 0) else 0.05
        if take_profit_pct is _UNSET:
            take_profit_pct = 0.0 if using_atr else 0.10

        stop_loss_pct = 0.0 if stop_loss_pct is None else float(stop_loss_pct)
        take_profit_pct = 0.0 if take_profit_pct is None else float(take_profit_pct)
        trailing_stop_pct = 0.0 if trailing_stop_pct is None else float(trailing_stop_pct)

        stop_loss_atr_val = 0.0 if stop_loss_atr is None else float(stop_loss_atr)
        take_profit_atr_val = 0.0 if take_profit_atr is None else float(take_profit_atr)
        trailing_stop_atr_val = 0.0 if trailing_stop_atr is None else float(trailing_stop_atr)

        for name, val in (
            ("stop_loss_pct", stop_loss_pct),
            ("take_profit_pct", take_profit_pct),
            ("trailing_stop_pct", trailing_stop_pct),
            ("stop_loss_atr", stop_loss_atr_val),
            ("take_profit_atr", take_profit_atr_val),
            ("trailing_stop_atr", trailing_stop_atr_val),
        ):
            if val < 0:
                raise ValueError(f"{name} cannot be negative.")
        if atr_period < 1:
            raise ValueError("atr_period must be >= 1.")
        if max_holding_days is not None and max_holding_days < 1:
            raise ValueError("max_holding_days must be >= 1 when specified.")

        self.stop_loss_pct = stop_loss_pct
        self.take_profit_pct = take_profit_pct
        self.trailing_stop_pct = trailing_stop_pct
        self.stop_loss_atr = stop_loss_atr_val
        self.take_profit_atr = take_profit_atr_val
        self.trailing_stop_atr = trailing_stop_atr_val
        self.atr_period = int(atr_period)
        self.max_holding_days = int(max_holding_days) if max_holding_days is not None else None
        self.reenter_on_same_signal = bool(reenter_on_same_signal)
        self.exit_on_zero_signal = bool(exit_on_zero_signal)

        self.slippage_pct = float(slippage_pct)
        self.transaction_cost_pct = float(transaction_cost_pct)
        self._entry_cost_factor = self.slippage_pct + self.transaction_cost_pct
        self._exit_cost_factor = self.slippage_pct + self.transaction_cost_pct

        sl_desc = (
            f"{self.stop_loss_atr:.2f}xATR"
            if self.stop_loss_atr > 0
            else (f"{self.stop_loss_pct:.2%}" if self.stop_loss_pct > 0 else "Disabled")
        )
        tp_desc = (
            f"{self.take_profit_atr:.2f}xATR"
            if self.take_profit_atr > 0
            else (f"{self.take_profit_pct:.2%}" if self.take_profit_pct > 0 else "Disabled")
        )
        tsl_desc = (
            f"{self.trailing_stop_atr:.2f}xATR"
            if self.trailing_stop_atr > 0
            else (f"{self.trailing_stop_pct:.2%}" if self.trailing_stop_pct > 0 else "Disabled")
        )
        tb_desc = f"{self.max_holding_days}d" if self.max_holding_days else "Disabled"

        logger.info(
            f"RiskManager initialized with: SL={sl_desc}, TP={tp_desc}, "
            f"TSL={tsl_desc}, TimeBarrier={tb_desc}, "
            f"Slip={self.slippage_pct:.3%}, Cost={self.transaction_cost_pct:.3%}"
        )

    @staticmethod
    def _trade_equity(side: int, entry_px: float, mark_px: float, eps: float = 1e-9) -> float:
        """Mark-to-market unit-capital equity factor for an open or closed trade."""
        if side == 1:
            return max(eps, mark_px / (entry_px + eps))
        # Short: unit notional sold at entry_px, marked/covered at mark_px
        return max(eps, 1.0 + (entry_px - mark_px) / (entry_px + eps))

    def _simulate_arrays(
        self,
        signals: np.ndarray,
        closes: np.ndarray,
        highs: np.ndarray,
        lows: np.ndarray,
        initial_position: int,
        opens: Optional[np.ndarray] = None,
    ) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Stateful single-ticker trade simulation (zero lookahead, gap-aware, exact MTM).

        Returns:
            ``(positions, trade_returns, cum_returns, exit_types, mtm_returns)``
        """
        n = len(closes)
        positions = np.zeros(n, dtype=int)
        returns = np.zeros(n, dtype=float)
        cum_returns = np.zeros(n, dtype=float)
        mtm_returns = np.zeros(n, dtype=float)
        exit_types = np.full(n, "none", dtype=object)

        if n == 0:
            return positions, returns, cum_returns, exit_types, mtm_returns

        need_atr = (
            self.stop_loss_atr > 0
            or self.take_profit_atr > 0
            or self.trailing_stop_atr > 0
        )
        atr = (
            _compute_atr_array(highs, lows, closes, self.atr_period)
            if need_atr
            else np.zeros(n, dtype=float)
        )

        eps = 1e-9
        entry_cost = self._entry_cost_factor
        exit_cost = self._exit_cost_factor
        sl_pct = self.stop_loss_pct
        tp_pct = self.take_profit_pct
        tsl_pct = self.trailing_stop_pct
        sl_atr = self.stop_loss_atr
        tp_atr = self.take_profit_atr
        tsl_atr = self.trailing_stop_atr
        max_hold = self.max_holding_days
        reenter_same = self.reenter_on_same_signal
        exit_on_zero = self.exit_on_zero_signal

        pos = int(np.sign(initial_position)) if initial_position != 0 else 0
        entry_px = np.nan
        entry_atr = 0.0
        peak_high = np.nan
        trough_low = np.nan
        trade_eq_prev = 1.0
        bars_held = 0
        stopped_dir = 0
        cum_mult = 1.0
        initial_initialized = pos == 0

        for i in range(n):
            sig_raw = signals[i]
            sig = 0 if (sig_raw != sig_raw) else int(np.sign(sig_raw))
            c = closes[i]
            h = highs[i]
            lo = lows[i]
            o = opens[i] if opens is not None else np.nan
            o_valid = bool(np.isfinite(o))

            if not np.isfinite(c) or not np.isfinite(h) or not np.isfinite(lo):
                positions[i] = pos
                cum_returns[i] = cum_mult - 1.0
                mtm_returns[i] = 0.0
                continue

            # Initialize pre-existing initial_position strictly at first valid bar close
            # WITHOUT checking exits on that same bar (prevents bar-0 lookahead).
            if not initial_initialized:
                entry_px = c
                entry_atr = atr[i]
                peak_high = h if pos == 1 else np.nan
                trough_low = lo if pos == -1 else np.nan
                trade_eq_prev = 1.0
                bars_held = 0
                initial_initialized = True
                positions[i] = pos
                cum_returns[i] = cum_mult - 1.0
                mtm_returns[i] = 0.0
                continue

            atr_prev = atr[i - 1] if i > 0 else atr[0]

            if stopped_dir != 0 and sig != stopped_dir:
                stopped_dir = 0

            exited_by_barrier = False
            exit_reason = "none"
            exit_px = np.nan
            bar_mtm_ret = 0.0

            # --- 1. Check exits on an open position (strictly i > entry bar) ---
            if pos != 0:
                bars_held += 1
                prev_pos = pos

                stop_lvl = np.nan
                if sl_atr > 0 and entry_atr > 0:
                    stop_lvl = (
                        entry_px - sl_atr * entry_atr
                        if pos == 1
                        else entry_px + sl_atr * entry_atr
                    )
                elif sl_pct > 0:
                    stop_lvl = (
                        entry_px * (1.0 - sl_pct)
                        if pos == 1
                        else entry_px * (1.0 + sl_pct)
                    )

                target_lvl = np.nan
                if tp_atr > 0 and entry_atr > 0:
                    target_lvl = (
                        entry_px + tp_atr * entry_atr
                        if pos == 1
                        else entry_px - tp_atr * entry_atr
                    )
                elif tp_pct > 0:
                    target_lvl = (
                        entry_px * (1.0 + tp_pct)
                        if pos == 1
                        else entry_px * (1.0 - tp_pct)
                    )

                tsl_lvl = np.nan
                if tsl_atr > 0 and atr_prev > 0:
                    tsl_lvl = (
                        peak_high - tsl_atr * atr_prev
                        if pos == 1
                        else trough_low + tsl_atr * atr_prev
                    )
                elif tsl_pct > 0:
                    tsl_lvl = (
                        peak_high * (1.0 - tsl_pct)
                        if pos == 1
                        else trough_low * (1.0 + tsl_pct)
                    )

                eff_low = min(lo, o) if o_valid else lo
                eff_high = max(h, o) if o_valid else h

                tsl_hit = (
                    (pos == 1 and np.isfinite(tsl_lvl) and eff_low <= tsl_lvl)
                    or (pos == -1 and np.isfinite(tsl_lvl) and eff_high >= tsl_lvl)
                )
                sl_hit = (
                    (pos == 1 and np.isfinite(stop_lvl) and eff_low <= stop_lvl)
                    or (pos == -1 and np.isfinite(stop_lvl) and eff_high >= stop_lvl)
                )
                tp_hit = (
                    (pos == 1 and np.isfinite(target_lvl) and eff_high >= target_lvl)
                    or (pos == -1 and np.isfinite(target_lvl) and eff_low <= target_lvl)
                )
                time_hit = max_hold is not None and bars_held >= max_hold
                sig_exit = (exit_on_zero and sig == 0) or (sig == -pos)

                raw_fill_px = np.nan
                if tsl_hit and sl_hit:
                    if (pos == 1 and tsl_lvl >= stop_lvl) or (
                        pos == -1 and tsl_lvl <= stop_lvl
                    ):
                        exit_reason = "trailing_stop"
                        raw_fill_px = (
                            (min(o, tsl_lvl) if pos == 1 else max(o, tsl_lvl))
                            if o_valid
                            else tsl_lvl
                        )
                    else:
                        exit_reason = "stop_loss"
                        raw_fill_px = (
                            (min(o, stop_lvl) if pos == 1 else max(o, stop_lvl))
                            if o_valid
                            else stop_lvl
                        )
                    exited_by_barrier = True
                elif tsl_hit:
                    exit_reason = "trailing_stop"
                    raw_fill_px = (
                        (min(o, tsl_lvl) if pos == 1 else max(o, tsl_lvl))
                        if o_valid
                        else tsl_lvl
                    )
                    exited_by_barrier = True
                elif sl_hit:
                    exit_reason = "stop_loss"
                    raw_fill_px = (
                        (min(o, stop_lvl) if pos == 1 else max(o, stop_lvl))
                        if o_valid
                        else stop_lvl
                    )
                    exited_by_barrier = True
                elif tp_hit:
                    exit_reason = "take_profit"
                    raw_fill_px = target_lvl
                    exited_by_barrier = True
                elif time_hit:
                    exit_reason = "time_barrier"
                    raw_fill_px = c
                    exited_by_barrier = True
                elif sig_exit:
                    exit_reason = "signal_exit"
                    raw_fill_px = c

                if exit_reason != "none":
                    exit_px = raw_fill_px * (1.0 - prev_pos * exit_cost)
                    if prev_pos == 1:
                        trade_ret = (exit_px / (entry_px + eps)) - 1.0
                    else:
                        # Exact linear short P&L: (entry_px - exit_px) / entry_px
                        trade_ret = 1.0 - (exit_px / (entry_px + eps))
                    if not np.isfinite(trade_ret):
                        trade_ret = 0.0

                    returns[i] = trade_ret
                    trade_eq_exit = max(eps, 1.0 + trade_ret)
                    bar_mtm_ret = (trade_eq_exit / max(eps, trade_eq_prev)) - 1.0
                    cum_mult *= trade_eq_exit
                    exit_types[i] = exit_reason

                    pos = 0
                    entry_px = np.nan
                    entry_atr = 0.0
                    peak_high = np.nan
                    trough_low = np.nan
                    trade_eq_prev = 1.0
                    bars_held = 0

                    if exited_by_barrier and not reenter_same:
                        stopped_dir = prev_pos
                    elif exit_reason == "signal_exit" and sig == -prev_pos:
                        # Clean direct reversal into opposite side at bar close
                        pos = sig
                        entry_px = c * (1.0 + pos * entry_cost)
                        entry_atr = atr[i]
                        peak_high = c if pos == 1 else np.nan
                        trough_low = c if pos == -1 else np.nan
                        trade_eq_new = self._trade_equity(pos, entry_px, c, eps)
                        bar_mtm_ret = (1.0 + bar_mtm_ret) * trade_eq_new - 1.0
                        trade_eq_prev = trade_eq_new
                        bars_held = 0
                else:
                    # Position survived bar i -> mark to close and update peak/trough
                    trade_eq_curr = self._trade_equity(pos, entry_px, c, eps)
                    bar_mtm_ret = (trade_eq_curr / max(eps, trade_eq_prev)) - 1.0
                    trade_eq_prev = trade_eq_curr
                    if pos == 1 and h > peak_high:
                        peak_high = h
                    elif pos == -1 and lo < trough_low:
                        trough_low = lo

            # --- 2. Check fresh entry when flat ---
            if pos == 0 and not exited_by_barrier and sig != 0 and sig != stopped_dir:
                pos = sig
                entry_px = c * (1.0 + pos * entry_cost)
                entry_atr = atr[i]
                peak_high = c if pos == 1 else np.nan
                trough_low = c if pos == -1 else np.nan
                trade_eq_new = self._trade_equity(pos, entry_px, c, eps)
                bar_mtm_ret = (1.0 + bar_mtm_ret) * trade_eq_new - 1.0
                trade_eq_prev = trade_eq_new
                bars_held = 0

            positions[i] = pos
            mtm_returns[i] = bar_mtm_ret if np.isfinite(bar_mtm_ret) else 0.0
            cum_returns[i] = cum_mult - 1.0

        return positions, returns, cum_returns, exit_types, mtm_returns

    def _apply_logic_single_ticker(self, df_single: pd.DataFrame, initial_position: int) -> pd.DataFrame:
        """Internal method with stateful RM logic for a single ticker."""
        if not isinstance(df_single.index, pd.DatetimeIndex):
            logger.error(
                f"Internal RM logic received non-DatetimeIndex: {type(df_single.index)}. Returning input."
            )
            df_single["position"] = initial_position
            df_single["return"] = 0.0
            df_single["cumulative_return"] = 0.0
            df_single["exit_type"] = "error_bad_index_internal"
            df_single["mtm_return"] = 0.0
            return df_single

        df = df_single.copy()
        signals = pd.to_numeric(df["signal"], errors="coerce").fillna(0.0).to_numpy(dtype=float)
        closes = pd.to_numeric(df["close"], errors="coerce").to_numpy(dtype=float)
        highs = pd.to_numeric(df["high"], errors="coerce").to_numpy(dtype=float)
        lows = pd.to_numeric(df["low"], errors="coerce").to_numpy(dtype=float)
        opens = (
            pd.to_numeric(df["open"], errors="coerce").to_numpy(dtype=float)
            if "open" in df.columns
            else None
        )

        positions, rets, cum_rets, exit_types, mtm_rets = self._simulate_arrays(
            signals, closes, highs, lows, initial_position, opens=opens
        )

        df["position"] = positions
        df["return"] = rets
        df["cumulative_return"] = cum_rets
        df["exit_type"] = exit_types
        df["mtm_return"] = mtm_rets

        output_cols = ["position", "return", "cumulative_return", "exit_type", "mtm_return"]
        original_cols_filtered = [col for col in df_single.columns if col not in output_cols]
        return df[original_cols_filtered + output_cols]

    def apply(
        self,
        signals_df: pd.DataFrame,
        initial_position: Union[int, Dict[str, int]] = 0,
    ) -> pd.DataFrame:
        """
        Apply risk management rules to single-ticker (DatetimeIndex) or multi-ticker
        (MultiIndex ['ticker', 'date'] or 'ticker' column) signals DataFrames.
        """
        required_cols = ["signal", "close", "high", "low"]
        if not all(col in signals_df.columns for col in required_cols):
            missing = [col for col in required_cols if col not in signals_df.columns]
            raise ValueError(f"Input DataFrame is missing required columns: {missing}")

        if signals_df.empty:
            logger.warning("Input DataFrame to RiskManager is empty. Returning empty DataFrame.")
            output_cols = list(signals_df.columns) + [
                "position",
                "return",
                "cumulative_return",
                "exit_type",
                "mtm_return",
            ]
            return pd.DataFrame(columns=output_cols, index=signals_df.index)

        is_multi_index = isinstance(signals_df.index, pd.MultiIndex)
        has_ticker_col = "ticker" in signals_df.columns

        if is_multi_index or has_ticker_col:
            logger.debug("RiskManager applying to multi-ticker input.")
            df_multi = signals_df.copy()

            if is_multi_index:
                ticker_level = df_multi.index.names[0] if df_multi.index.names[0] else 0
                group_by_factor = df_multi.index.get_level_values(ticker_level)
                input_index = df_multi.index
                df_multi = df_multi.reset_index()
                date_col_name = input_index.names[1] if input_index.names[1] else "level_1"
                if date_col_name not in df_multi.columns:
                    raise ValueError(
                        f"Could not find date column '{date_col_name}' after resetting MultiIndex."
                    )
                df_multi = df_multi.set_index(date_col_name)
                if not isinstance(df_multi.index, pd.DatetimeIndex):
                    df_multi.index = pd.to_datetime(df_multi.index)

                group_col_name = input_index.names[0] if input_index.names[0] else "level_0"
                if group_col_name not in df_multi.columns:
                    raise ValueError(
                        f"Could not find ticker column '{group_col_name}' after resetting MultiIndex."
                    )

            elif has_ticker_col:
                group_col_name = "ticker"
                group_by_factor = df_multi[group_col_name]
                if not isinstance(df_multi.index, pd.DatetimeIndex):
                    try:
                        df_multi.index = pd.to_datetime(df_multi.index)
                        if not isinstance(df_multi.index, pd.DatetimeIndex):
                            raise ValueError("Conv failed")
                    except Exception as e:
                        raise TypeError(
                            f"Failed to convert index to DatetimeIndex for 'ticker' column input: {e}"
                        )
                input_index = df_multi.index
            else:
                raise ValueError("Inconsistent state in RiskManager input format detection.")

            if isinstance(initial_position, int):
                unique_tickers = group_by_factor.unique()
                initial_positions_dict = {ticker: initial_position for ticker in unique_tickers}
            elif isinstance(initial_position, dict):
                initial_positions_dict = initial_position
            else:
                raise TypeError("initial_position must be an int or a Dict[str, int]")

            parts = []
            keys = []
            for ticker_name, group_df in df_multi.groupby(group_col_name, sort=False):
                ticker_initial_pos = initial_positions_dict.get(ticker_name, 0)
                group_to_process = group_df.drop(columns=[group_col_name], errors="ignore")
                parts.append(self._apply_logic_single_ticker(group_to_process, ticker_initial_pos))
                keys.append(ticker_name)

            date_level_name = (
                input_index.names[1] if is_multi_index and input_index.names[1] else "date"
            )
            all_results = pd.concat(parts, keys=keys, names=[group_col_name, date_level_name])

            if is_multi_index:
                try:
                    all_results.index.names = input_index.names
                except Exception as name_err:
                    logger.warning(f"Could not rename output MultiIndex levels: {name_err}")
                result_df = all_results
            elif has_ticker_col:
                ticker_index_name = all_results.index.names[0]
                result_df = all_results.reset_index()
                date_col_from_index = (
                    all_results.index.names[1] if all_results.index.names[1] else "date"
                )
                result_df = result_df.rename(
                    columns={ticker_index_name: "ticker", date_col_from_index: "date_col_temp"}
                )
                result_df = result_df.set_index(pd.to_datetime(result_df["date_col_temp"]))
                result_df.index.name = input_index.name
                result_df = result_df.drop(columns=["date_col_temp"])
            else:
                result_df = all_results
        else:
            logger.debug("RiskManager applying to single-ticker input.")
            if not isinstance(signals_df.index, pd.DatetimeIndex):
                raise TypeError("Single-ticker input DataFrame index must be a DatetimeIndex.")

            if isinstance(initial_position, dict):
                logger.warning("Initial position dict provided for single ticker. Using 0.")
                single_ticker_initial_pos = 0
            elif isinstance(initial_position, int):
                single_ticker_initial_pos = initial_position
            else:
                raise TypeError("initial_position must be int for single ticker input")

            result_df = self._apply_logic_single_ticker(signals_df.copy(), single_ticker_initial_pos)

        return result_df

    @staticmethod
    def _cummax_numba(arr: np.ndarray) -> np.ndarray:
        """Cumulative maximum of a 1-D array (kept for backwards compatibility)."""
        arr = np.asarray(arr)
        if arr.size == 0:
            return arr.copy()
        return np.maximum.accumulate(arr)

    @staticmethod
    def _cummin_numba(arr: np.ndarray) -> np.ndarray:
        """Cumulative minimum of a 1-D array (kept for backwards compatibility)."""
        arr = np.asarray(arr)
        if arr.size == 0:
            return arr.copy()
        return np.minimum.accumulate(arr)
