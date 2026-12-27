# trading_system/src/optimizer/performance_evaluator.py

"""
Performance metrics calculation module for trading strategy evaluation.

Uses RiskManager's net-of-cost daily mark-to-market return stream (``mtm_return``)
whenever available so intraday stop-loss/take-profit fills, overnight gap fills,
slippage, and transaction costs are reflected faithfully in both single-asset
and multi-asset portfolio evaluations. Enforces per-position concentration caps
and rebalancing turnover costs across multi-ticker portfolios.
"""

import logging
import re
from typing import Dict, List, Optional, Tuple

import mlflow
import numpy as np
import pandas as pd

from src.config.settings import INDIA_RISK_FREE_RATE_ANNUAL
from src.data.returns import compute_safe_returns

logger = logging.getLogger(__name__)

MetricsDict = Dict[str, float]


class PerformanceEvaluator:
    """Calculates portfolio-level and single-asset performance metrics."""

    @staticmethod
    def _accuracy_returns(
        close: pd.Series,
        open_prices: Optional[pd.Series] = None,
    ) -> pd.Series:
        """Return open->close return when a valid open exists, else close-to-close (#72)."""
        close_numeric = pd.to_numeric(close, errors="coerce")
        close_returns = compute_safe_returns(close_numeric)
        if open_prices is None:
            return close_returns
        open_numeric = pd.to_numeric(open_prices, errors="coerce")
        valid_open = open_numeric > 0
        if not bool(valid_open.any()):
            return close_returns
        intraday = (close_numeric - open_numeric) / open_numeric.where(valid_open)
        intraday = intraday.where(valid_open & close_numeric.notna())
        return intraday.combine_first(close_returns)

    @staticmethod
    def _calculate_metrics_from_returns(
        returns: pd.Series,
        annualization_factor: int = 252,
        rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
        min_annualize_days: int = 60,
    ) -> MetricsDict:
        """Calculate standard performance metrics from a daily return series.

        Uses India's 91-day T-bill risk-free benchmark (``rf_annual=0.065`` by
        default) as both the Sharpe excess-return hurdle and the Sortino/Omega
        minimum acceptable return (MAR). Guards against geometric annualization
        explosion on short windows (< ``min_annualize_days``) by returning the
        unannualized cumulative return (GIPS-compliant).
        """
        if returns.empty:
            logger.warning("Input return series is empty. Returning zero metrics.")
            return {
                k: 0.0
                for k in PerformanceEvaluator._get_metric_names()
                if k != "signal_accuracy"
            }

        returns = returns.astype(float)
        cumulative_return = float((1.0 + returns).prod() - 1.0)
        n_periods = len(returns)
        if n_periods > 0:
            base = 1.0 + cumulative_return
            if base <= 0:
                annualized_return = -1.0
                logger.warning("Cumulative return <= -100%. Annualized return capped at -100%.")
            elif n_periods < max(1, int(min_annualize_days)):
                annualized_return = cumulative_return
            else:
                annualized_return = float((base ** (annualization_factor / n_periods)) - 1.0)
        else:
            annualized_return = 0.0

        rf_daily = (
            float((1.0 + rf_annual) ** (1.0 / annualization_factor) - 1.0)
            if rf_annual != 0.0
            else 0.0
        )
        excess_returns = returns - rf_daily

        mean_excess = float(excess_returns.mean())
        std_ret = float(returns.std())

        sharpe_ratio = (
            (mean_excess / std_ret * np.sqrt(annualization_factor)) if std_ret > 1e-9 else 0.0
        )

        downside_diff = np.minimum(excess_returns.to_numpy(dtype=float), 0.0)
        downside_std = float(np.sqrt(np.mean(downside_diff ** 2)))
        sortino_ratio = (
            (mean_excess / downside_std * np.sqrt(annualization_factor))
            if downside_std > 1e-9
            else 0.0
        )

        equity_curve = (1.0 + returns).cumprod()
        rolling_max = equity_curve.cummax()
        drawdowns = (equity_curve / rolling_max) - 1.0
        max_drawdown = float(drawdowns.min())

        in_drawdown = (equity_curve < rolling_max).astype(int)
        drawdown_streaks = in_drawdown * (
            in_drawdown.groupby((in_drawdown != in_drawdown.shift()).cumsum()).cumcount() + 1
        )
        drawdown_duration = float(drawdown_streaks.max())

        rf_for_calmar = (
            rf_annual
            if n_periods >= max(1, int(min_annualize_days))
            else float((1.0 + rf_daily) ** n_periods - 1.0)
        )
        calmar_ratio = (
            ((annualized_return - rf_for_calmar) / abs(max_drawdown))
            if max_drawdown < -1e-9
            else 0.0
        )

        gain = float(excess_returns[excess_returns > 0].sum())
        loss = float(abs(excess_returns[excess_returns < 0].sum()))
        omega_ratio = (gain / loss) if loss > 1e-9 else (10.0 if gain > 1e-9 else 1.0)

        active_mask = excess_returns.abs() > 1e-12
        win_rate = (
            float((returns[active_mask] > 1e-9).mean())
            if bool(active_mask.any())
            else 0.0
        )
        recovery_factor = (
            (cumulative_return / abs(max_drawdown)) if max_drawdown < -1e-9 else 0.0
        )
        annualized_volatility = float(std_ret * np.sqrt(annualization_factor))
        ulcer_index = float(np.sqrt((drawdowns ** 2).mean())) if not drawdowns.empty else 0.0

        metrics: MetricsDict = {
            "cumulative_return": cumulative_return,
            "annualized_return": annualized_return,
            "sharpe_ratio": float(sharpe_ratio),
            "sortino_ratio": float(sortino_ratio),
            "calmar_ratio": float(calmar_ratio),
            "omega_ratio": float(omega_ratio),
            "win_rate": win_rate,
            "recovery_factor": float(recovery_factor),
            "max_drawdown": max_drawdown,
            "drawdown_duration": drawdown_duration,
            "annualized_volatility": annualized_volatility,
            "ulcer_index": ulcer_index,
        }

        metrics["harmonic_mean"] = PerformanceEvaluator.harmonic_mean(metrics)
        metrics["composite_risk_adjusted"] = PerformanceEvaluator.composite_risk_adjusted(metrics)
        metrics["active_days"] = float(active_mask.sum())

        for k, v in metrics.items():
            if not np.isfinite(v):
                logger.warning(f"Metric '{k}' resulted in NaN or Inf, setting to 0.0")
                metrics[k] = 0.0

        return metrics

    @staticmethod
    def build_portfolio_series(
        signals_dict: Dict[str, pd.DataFrame],
        allocation_rule: str = "equal_weight_active",
        max_weight: Optional[float] = None,
        rebalance_cost_bps: float = 15.0,
        credit_cash_rf: bool = True,
        rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
        annualization_factor: int = 252,
    ) -> Tuple[pd.DataFrame, pd.DataFrame, pd.Series, pd.DataFrame, pd.DataFrame]:
        """Construct aligned portfolio weights, asset returns, and net portfolio returns.

        When ``mtm_return`` (emitted by ``RiskManager``) is available, consumes those
        actual net-of-cost barrier/gap returns directly instead of reconstructing
        costless gross ``close.pct_change() * position.shift(1)`` returns. When
        ``target_position`` is also present (from next-open ``execution_lag >= 1``),
        portfolio weights on bar ``t`` are sized strictly from ``target_position[t-1]``
        (zero intraday survival lookahead).

        Also enforces a per-position concentration cap (default ``0.10`` when the
        universe has >= 10 tickers) and charges incremental rebalancing turnover cost.

        Returns:
            ``(weights_df, asset_returns_df, portfolio_returns, exposure_df, signal_df)``
        """
        empty_df = pd.DataFrame()
        empty_s = pd.Series(dtype=float)

        if not signals_dict or allocation_rule != "equal_weight_active":
            return empty_df, empty_df, empty_s, empty_df, empty_df

        processed_dfs: Dict[str, pd.DataFrame] = {}
        valid_tickers: List[str] = []
        has_mtm_all = True
        has_target_all = True

        for ticker, df in signals_dict.items():
            if (
                df is None
                or df.empty
                or "close" not in df.columns
                or ("position" not in df.columns and "signal" not in df.columns)
            ):
                continue
            exposure_col = "position" if "position" in df.columns else "signal"
            signal_col = "signal" if "signal" in df.columns else "position"
            frame_data = {
                "close": df["close"],
                "exposure": df[exposure_col],
                "signal": df[signal_col],
            }
            if "mtm_return" in df.columns:
                frame_data["mtm_return"] = df["mtm_return"]
            else:
                has_mtm_all = False
            if "target_position" in df.columns:
                frame_data["target_position"] = df["target_position"]
            else:
                has_target_all = False
            processed_dfs[ticker] = pd.DataFrame(frame_data, index=df.index)
            valid_tickers.append(ticker)

        if not processed_dfs:
            return empty_df, empty_df, empty_s, empty_df, empty_df

        combined_df = pd.concat(processed_dfs, axis=1, keys=valid_tickers)
        combined_df.index = pd.to_datetime(combined_df.index)
        combined_df = combined_df.sort_index()

        close_df = combined_df.xs("close", level=1, axis=1)
        exposure_df = combined_df.xs("exposure", level=1, axis=1)
        signal_df = combined_df.xs("signal", level=1, axis=1)
        returns_df = compute_safe_returns(close_df)

        # Concentration cap: prevent 100% single-stock concentration in multi-stock books
        effective_cap = (
            float(max_weight)
            if max_weight is not None
            else (0.10 if len(valid_tickers) >= 10 else 1.0)
        )
        effective_cap = min(1.0, max(1e-6, effective_cap))

        exposure_curr = exposure_df.fillna(0.0)
        exposure_prev = exposure_df.shift(1).fillna(0.0)

        active_prev_count = (exposure_prev != 0).sum(axis=1)
        raw_w_prev = exposure_prev.div(active_prev_count.replace(0, np.nan), axis=0).fillna(0.0)
        weights_prev = raw_w_prev.clip(lower=-effective_cap, upper=effective_cap)

        active_curr_count = (exposure_curr != 0).sum(axis=1)
        raw_w_curr = exposure_curr.div(active_curr_count.replace(0, np.nan), axis=0).fillna(0.0)
        weights_curr = raw_w_curr.clip(lower=-effective_cap, upper=effective_cap)

        cost_rate = max(0.0, float(rebalance_cost_bps)) / 10_000.0
        rf_daily = (
            float((1.0 + rf_annual) ** (1.0 / annualization_factor) - 1.0)
            if (credit_cash_rf and rf_annual != 0.0)
            else 0.0
        )

        if has_mtm_all:
            mtm_df = combined_df.xs("mtm_return", level=1, axis=1).fillna(0.0)
            abs_w_prev = weights_prev.abs()
            abs_w_curr = weights_curr.abs()

            if has_target_all:
                target_df = combined_df.xs("target_position", level=1, axis=1).fillna(0.0)
                open_target_df = target_df.shift(1).fillna(0.0)
                active_target_count = (open_target_df != 0).sum(axis=1)
                raw_w_target = open_target_df.div(
                    active_target_count.replace(0, np.nan), axis=0
                ).fillna(0.0)
                weights_target = raw_w_target.clip(lower=-effective_cap, upper=effective_cap)
                abs_w_target = weights_target.abs()

                # Priority strictly causal from t-1:
                # 1) open_target_df != 0 -> continuing holds, fresh entries at open[t],
                #    AND same-day intraday stops on fresh entries (no survival lookahead!)
                # 2) exposure_prev != 0 -> overnight exit at open[t]
                # 3) exposure_curr != 0 -> explicit execution_lag=0 close entry cost
                eff_abs_w = abs_w_target.where(
                    open_target_df != 0,
                    abs_w_prev.where(
                        exposure_prev != 0,
                        abs_w_curr.where(exposure_curr != 0, 0.0),
                    ),
                )
                continuing_mask = (open_target_df != 0) & (
                    open_target_df.shift(1).fillna(0.0) != 0
                )
                rebal_delta = (
                    abs_w_target.diff().abs().where(continuing_mask, 0.0).sum(axis=1).fillna(0.0)
                )
                returned_weights = weights_target.where(open_target_df != 0, weights_prev)
            else:
                entering_mask = (exposure_prev == 0) & (exposure_curr != 0)
                eff_abs_w = abs_w_prev.where(~entering_mask, abs_w_curr)
                continuing_mask = (exposure_prev != 0) & (
                    exposure_prev.shift(1).fillna(0.0) != 0
                )
                rebal_delta = (
                    abs_w_prev.diff().abs().where(continuing_mask, 0.0).sum(axis=1).fillna(0.0)
                )
                returned_weights = weights_prev

            gross_mtm = (eff_abs_w * mtm_df).sum(axis=1)
            cash_yield = (
                (1.0 - eff_abs_w.sum(axis=1).clip(lower=0.0, upper=1.0)) * rf_daily
                if rf_daily != 0.0
                else 0.0
            )
            portfolio_returns = (gross_mtm - rebal_delta * cost_rate + cash_yield).iloc[1:]
        else:
            weighted_returns = weights_prev * returns_df
            gross_ret = weighted_returns.sum(axis=1, min_count=1)
            turnover = weights_prev.diff().abs().sum(axis=1).fillna(0.0)
            cash_yield = (
                (1.0 - weights_prev.abs().sum(axis=1).clip(lower=0.0, upper=1.0)) * rf_daily
                if rf_daily != 0.0
                else 0.0
            )
            portfolio_returns = (gross_ret - turnover * cost_rate + cash_yield).dropna()
            returned_weights = weights_prev

        common_idx = portfolio_returns.index
        return (
            returned_weights.loc[common_idx],
            returns_df.loc[common_idx],
            portfolio_returns,
            exposure_df,
            signal_df,
        )

    @staticmethod
    def compute_portfolio_metrics(
        signals_dict: Dict[str, pd.DataFrame],
        allocation_rule: str = "equal_weight_active",
        annualization_factor: int = 252,
        max_weight: Optional[float] = None,
        rebalance_cost_bps: float = 15.0,
        rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
        credit_cash_rf: bool = True,
    ) -> MetricsDict:
        """Calculate performance metrics for a single- or multi-asset portfolio.

        ``num_trades`` counts per-ticker non-zero position-entry/change events
        (not completed round trips); walk-forward CV sums it across folds.
        """
        if not signals_dict:
            logger.warning("Signals dictionary is empty. Cannot compute portfolio metrics.")
            return {
                **{k: 0.0 for k in PerformanceEvaluator._get_metric_names()},
                "signal_accuracy": 0.0,
            }

        if len(signals_dict) == 1:
            ticker, df_single = list(signals_dict.items())[0]
            logger.info(f"Calculating metrics for single ticker: {ticker}. Delegating.")
            if "position" not in df_single.columns:
                logger.error(
                    f"Single ticker DataFrame for {ticker} missing 'position' column. Cannot calculate performance."
                )
                accuracy = PerformanceEvaluator._single_signal_accuracy(df_single)
                return {
                    **{k: 0.0 for k in PerformanceEvaluator._get_metric_names()},
                    "signal_accuracy": accuracy,
                }

            metrics_single = PerformanceEvaluator.compute_single_asset_metrics(
                df_single,
                annualization_factor=annualization_factor,
                ticker_name=ticker,
                rf_annual=rf_annual,
                credit_cash_rf=credit_cash_rf,
            )
            metrics_single["signal_accuracy"] = PerformanceEvaluator._single_signal_accuracy(
                df_single
            )
            return metrics_single

        logger.info(f"Calculating portfolio metrics for {len(signals_dict)} tickers.")
        _, returns_df, portfolio_returns, exposure_df, signal_df = (
            PerformanceEvaluator.build_portfolio_series(
                signals_dict,
                allocation_rule=allocation_rule,
                max_weight=max_weight,
                rebalance_cost_bps=rebalance_cost_bps,
                credit_cash_rf=credit_cash_rf,
                rf_annual=rf_annual,
                annualization_factor=annualization_factor,
            )
        )

        if portfolio_returns.empty:
            logger.warning("Portfolio returns series is empty. Cannot compute metrics.")
            return {
                **{k: 0.0 for k in PerformanceEvaluator._get_metric_names()},
                "signal_accuracy": 0.0,
            }

        metrics = PerformanceEvaluator._calculate_metrics_from_returns(
            portfolio_returns, annualization_factor, rf_annual=rf_annual
        )

        filled_exp_curr = exposure_df.fillna(0.0)
        # num_trades = per-ticker non-zero position-entry/change events (not round trips).
        trade_entries = (filled_exp_curr != filled_exp_curr.shift(1).fillna(0.0)) & (
            filled_exp_curr != 0.0
        )
        metrics["num_trades"] = float(trade_entries.to_numpy().sum())

        accuracy_returns_df = returns_df.copy()
        open_returns = {}
        for ticker_key, df in signals_dict.items():
            if (
                isinstance(df, pd.DataFrame)
                and not df.empty
                and "open" in df.columns
                and "close" in df.columns
            ):
                open_returns[ticker_key] = PerformanceEvaluator._accuracy_returns(
                    df["close"], df["open"]
                )
        if open_returns:
            try:
                open_df = pd.DataFrame(open_returns).reindex(
                    index=returns_df.index, columns=returns_df.columns
                )
                accuracy_returns_df = open_df.combine_first(returns_df)
            except Exception as e_acc:
                logger.warning(
                    f"Could not align open-to-close accuracy returns: {e_acc}"
                )

        signals_prev_df = signal_df.shift(1).reindex(returns_df.index)
        valid_mask = (
            signals_prev_df.notna()
            & accuracy_returns_df.notna()
            & (signals_prev_df != 0)
        )
        total_non_zero_signals = int(valid_mask.to_numpy().sum())
        if total_non_zero_signals > 0:
            correct_mask = (
                valid_mask
                & (np.sign(signals_prev_df) == np.sign(accuracy_returns_df))
                & (accuracy_returns_df != 0)
            )
            signal_accuracy = float(correct_mask.to_numpy().sum() / total_non_zero_signals)
        else:
            signal_accuracy = 0.0
        metrics["signal_accuracy"] = signal_accuracy

        if mlflow.active_run():
            mlflow.log_metrics(
                {f"portfolio_{k}": v for k, v in metrics.items() if np.isfinite(v)}
            )

        return metrics

    @staticmethod
    def _single_signal_accuracy(df_single: pd.DataFrame) -> float:
        try:
            if "signal" in df_single.columns and "close" in df_single.columns:
                open_prices = (
                    df_single["open"] if "open" in df_single.columns else None
                )
                accuracy_returns = PerformanceEvaluator._accuracy_returns(
                    df_single["close"], open_prices
                )
                signal_prev = pd.to_numeric(
                    df_single["signal"], errors="coerce"
                ).shift(1)
                valid = (
                    signal_prev.notna() & (signal_prev != 0) & accuracy_returns.notna()
                )
                if not bool(valid.any()):
                    return 0.0
                correct = (
                    valid
                    & (np.sign(signal_prev) == np.sign(accuracy_returns))
                    & (accuracy_returns != 0)
                )
                return float(correct.sum() / valid.sum())
        except Exception as e_acc:
            logger.warning(f"Could not calculate signal accuracy: {e_acc}")
        return 0.0

    @staticmethod
    def build_single_asset_returns(
        df: pd.DataFrame,
        annualization_factor: int = 252,
        rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
        credit_cash_rf: bool = True,
    ) -> pd.Series:
        """Build daily single-asset strategy returns (with optional cash Rf credit)."""
        pos_series = df["position"].fillna(0.0)
        pos_prev = pos_series.shift(1).fillna(0.0)
        rf_daily = (
            float((1.0 + rf_annual) ** (1.0 / annualization_factor) - 1.0)
            if (credit_cash_rf and rf_annual != 0.0)
            else 0.0
        )

        if "mtm_return" in df.columns:
            strategy_returns = pd.to_numeric(df["mtm_return"], errors="coerce").fillna(0.0)
            if rf_daily != 0.0:
                if "target_position" in df.columns:
                    tgt_prev = df["target_position"].shift(1).fillna(0.0)
                    is_flat = (pos_prev == 0.0) & (tgt_prev == 0.0) & (strategy_returns.abs() <= 1e-12)
                else:
                    is_flat = (pos_prev == 0.0) & (pos_series == 0.0) & (strategy_returns.abs() <= 1e-12)
                strategy_returns = strategy_returns.where(~is_flat, rf_daily)
        else:
            daily_ret = compute_safe_returns(df["close"])
            strategy_returns = (daily_ret * pos_prev).fillna(0.0)
            if rf_daily != 0.0:
                strategy_returns = strategy_returns.where(pos_prev != 0.0, rf_daily)
        return strategy_returns

    @staticmethod
    def compute_single_asset_metrics(
        df: pd.DataFrame,
        annualization_factor: int = 252,
        ticker_name: Optional[str] = None,
        rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
        credit_cash_rf: bool = True,
    ) -> MetricsDict:
        """Calculate performance metrics for a single asset strategy simulation.

        Uses ``mtm_return`` directly when provided by ``RiskManager``; otherwise
        falls back to gap-safe close-to-close ``position.shift(1) * ret``. When
        ``credit_cash_rf=True`` (default, #46), flat/uninvested cash days earn
        ``rf_daily`` so cash earns T-bill yield rather than suffering phantom
        negative excess returns.
        """
        if df.empty or "position" not in df.columns or "close" not in df.columns:
            logger.warning("Invalid input data for single-asset performance calculation")
            return {
                k: 0.0
                for k in PerformanceEvaluator._get_metric_names()
                if k != "signal_accuracy"
            }

        pos_series = df["position"].fillna(0.0)
        pos_prev = pos_series.shift(1).fillna(0.0)
        strategy_returns = PerformanceEvaluator.build_single_asset_returns(
            df,
            annualization_factor=annualization_factor,
            rf_annual=rf_annual,
            credit_cash_rf=credit_cash_rf,
        )

        metrics = PerformanceEvaluator._calculate_metrics_from_returns(
            strategy_returns, annualization_factor, rf_annual=rf_annual
        )
        # num_trades = non-zero position-entry/change events (not completed round trips).
        trade_entries = (pos_series != pos_prev) & (pos_series != 0.0)
        metrics["num_trades"] = float(trade_entries.sum())

        if mlflow.active_run():
            resolved_name = ticker_name or getattr(df, "name", None) or "single_asset"
            safe_name = re.sub(r"[^A-Za-z0-9_.\- /]", "_", str(resolved_name))
            mlflow.log_metrics(
                {f"asset_{safe_name}_{k}": v for k, v in metrics.items() if np.isfinite(v)}
            )

        return metrics

    @staticmethod
    def harmonic_mean(metrics: Dict[str, float]) -> float:
        """Compute the harmonic mean of selected positive performance metrics."""
        positive_metric_keys = [
            "sharpe_ratio",
            "sortino_ratio",
            "calmar_ratio",
            "omega_ratio",
            "win_rate",
            "recovery_factor",
        ]

        values = []
        for key in positive_metric_keys:
            v = metrics.get(key)
            if v is not None and np.isfinite(v) and v > 1e-9:
                values.append(v)

        if not values:
            return 0.0

        try:
            return float(len(values) / np.sum([1.0 / v for v in values]))
        except ZeroDivisionError:
            return 0.0

    @staticmethod
    def composite_risk_adjusted(metrics: Dict[str, float]) -> float:
        """Compute scale-consistent risk-adjusted score: 0.5 * clip(Sortino) + 0.5 * clip(Calmar)."""
        sortino = metrics.get("sortino_ratio", 0.0)
        calmar = metrics.get("calmar_ratio", 0.0)
        sortino = float(np.clip(sortino if np.isfinite(sortino) else 0.0, -5.0, 5.0))
        calmar = float(np.clip(calmar if np.isfinite(calmar) else 0.0, -5.0, 5.0))
        return 0.5 * sortino + 0.5 * calmar

    @staticmethod
    def _get_metric_names() -> List[str]:
        return [
            "cumulative_return",
            "annualized_return",
            "sharpe_ratio",
            "sortino_ratio",
            "calmar_ratio",
            "omega_ratio",
            "win_rate",
            "recovery_factor",
            "max_drawdown",
            "drawdown_duration",
            "annualized_volatility",
            "ulcer_index",
            "harmonic_mean",
            "composite_risk_adjusted",
            "active_days",
            "num_trades",
            "signal_accuracy",
        ]

    @staticmethod
    def compute_multi_ticker_metrics(
        signals_dict: Dict[str, pd.DataFrame],
        weights: Optional[Dict[str, float]] = None,
        annualization_factor: int = 252,
    ) -> Tuple[Dict[str, MetricsDict], MetricsDict]:
        """DEPRECATED - Use ``compute_portfolio_metrics`` for portfolio evaluation."""
        logger.warning(
            "`compute_multi_ticker_metrics` is deprecated for portfolio evaluation. "
            "Use `compute_portfolio_metrics` instead."
        )

        if not signals_dict:
            return {}, {}

        ticker_metrics = {}
        valid_tickers = []
        for ticker, df in signals_dict.items():
            if "position" not in df.columns:
                continue
            metrics = PerformanceEvaluator.compute_single_asset_metrics(
                df, annualization_factor=annualization_factor, ticker_name=ticker
            )
            if any(v != 0.0 for k, v in metrics.items() if k != "signal_accuracy"):
                ticker_metrics[ticker] = metrics
                valid_tickers.append(ticker)

        if not ticker_metrics:
            return {}, {}

        if weights is None:
            num_valid = len(valid_tickers)
            ticker_weights = {t: 1.0 / num_valid for t in valid_tickers}
        else:
            raw_weights = {t: weights.get(t, 0.0) for t in valid_tickers}
            total_weight = sum(raw_weights.values())
            if abs(total_weight) > 1e-10:
                ticker_weights = {t: w / total_weight for t, w in raw_weights.items()}
            else:
                num_valid = len(valid_tickers)
                ticker_weights = {t: 1.0 / num_valid for t in valid_tickers}

        averaged_metrics: MetricsDict = {}
        metric_keys = [
            k for k in PerformanceEvaluator._get_metric_names() if k != "signal_accuracy"
        ]
        for key in metric_keys:
            averaged_metrics[key] = sum(
                ticker_metrics[t].get(key, 0.0) * ticker_weights.get(t, 0.0)
                for t in valid_tickers
            )

        if "harmonic_mean" in averaged_metrics:
            averaged_metrics["harmonic_mean"] = PerformanceEvaluator.harmonic_mean(
                averaged_metrics
            )

        if mlflow.active_run():
            mlflow.log_metrics(
                {f"avg_asset_{k}": v for k, v in averaged_metrics.items() if np.isfinite(v)}
            )

        return ticker_metrics, averaged_metrics
