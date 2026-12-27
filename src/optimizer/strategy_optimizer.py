"""
Strategy optimization module using walk-forward cross-validation and portfolio metrics.

Fixes & safeguards:
  - Disjoint integer-day walk-forward folds with configurable purge/embargo gap.
  - Averages already-clipped per-fold ``composite_risk_adjusted`` scores so one
    outlier fold cannot mask three losing folds.
  - Stitches daily portfolio returns across folds to measure true multi-year
    drawdown and drawdown duration for risk penalties.
  - Logs ticker count + deterministic hash as MLflow params and stores full
    ticker list as an artifact (avoids MLflow's 6,000-char param crash limit).
  - Reuses a single multiprocessing ``Pool`` across trials instead of spawning
    and tearing down worker processes on every trial.
  - Scope-tagged artifact filenames so multi-tier runs never overwrite each other.
"""

from datetime import datetime, timezone
from functools import partial
import hashlib
import json
import logging
from multiprocessing import Pool, cpu_count
from pathlib import Path
import re
import shutil
import traceback
from typing import Any, Dict, List, Optional, Tuple, Type, Union

from hyperopt import STATUS_OK, Trials, fmin, space_eval, tpe
import mlflow
import numpy as np
import pandas as pd

from src.config.settings import DEFAULT_ARTIFACTS_DIR
from src.data.run_provenance import configure_mlflow_tracking
from src.optimizer.performance_evaluator import MetricsDict, PerformanceEvaluator
from src.optimizer.strategy_factory import (
    create_data_repositories,
    instantiate_strategy,
)

logger = logging.getLogger(__name__)

DEFAULT_NO_TRADE_LOSS = 100.0
DEFAULT_EVAL_FAILURE_LOSS = 100.0


def _sanitize_filename_token(token: Optional[str]) -> str:
    if not token:
        return ""
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(token)).strip("_")
    return cleaned


def _safe_best_trial(trials: Trials) -> Optional[Dict[str, Any]]:
    """Safely extract ``trials.best_trial`` even when all trials failed."""
    try:
        return trials.best_trial
    except Exception:
        return None


class StrategyOptimizer:
    """Optimizes trading strategy parameters via purged walk-forward CV + Hyperopt."""

    def __init__(
        self,
        strategy_class: Type,
        db_config: Any,
        search_space: Dict[str, Any],
        tickers: List[str],
        start_date: str,
        end_date: str,
        initial_position: int = 0,
        cv_folds: int = 3,
        risk_thresholds: Optional[Dict[str, float]] = None,
        optimization_metric: str = "composite_risk_adjusted",
        min_trades: int = 10,
        max_evals: int = 50,
        run_name: str = "StrategyOptimization",
        n_jobs: int = -1,
        artifacts_dir: Optional[Union[str, Path]] = None,
        purge_days: int = 5,
        scope_tag: Optional[str] = None,
        seed: int = 42,
    ):
        if not tickers:
            raise ValueError("Tickers list cannot be empty.")

        self.strategy_class = strategy_class
        self.db_config = db_config
        self.search_space = search_space
        self._engine = None
        self._price_repo = None
        self._fundamentals_repo = None
        self._signal_repo = None
        self._pool = None
        self.tickers = list(tickers)
        self.start_date = pd.to_datetime(start_date).normalize()
        self.end_date = pd.to_datetime(end_date).normalize()
        if self.end_date <= self.start_date:
            raise ValueError("End date must be after start date.")

        self.run_name = run_name
        self.scope_tag = _sanitize_filename_token(scope_tag)
        self.seed = int(seed)
        self.initial_position = initial_position
        self.cv_folds = max(1, int(cv_folds))
        self.purge_days = max(0, int(purge_days))
        self.max_evals = max_evals
        self.optimization_metric = optimization_metric
        self.min_trades = max(0, min_trades)

        self.risk_thresholds = risk_thresholds or {
            "max_drawdown": -0.30,
            "annualized_volatility": 0.40,
            "drawdown_duration": 90,
        }
        if "max_drawdown" in self.risk_thresholds and self.risk_thresholds["max_drawdown"] > 0:
            logger.warning("max_drawdown threshold should be negative. Adjusting.")
            self.risk_thresholds["max_drawdown"] = -abs(self.risk_thresholds["max_drawdown"])

        self.n_jobs = n_jobs if n_jobs > 0 else max(1, cpu_count())
        self.artifacts_dir = (
            Path(artifacts_dir) if artifacts_dir is not None else DEFAULT_ARTIFACTS_DIR
        )
        self._evaluation_cache: Dict[
            str, Tuple[Optional[MetricsDict], Optional[Dict[str, MetricsDict]]]
        ] = {}
        self._fold_ranges = self._compute_fold_ranges()

        logger.info(
            f"Initialized StrategyOptimizer for {strategy_class.__name__} with {len(self.tickers)} tickers."
        )
        logger.info(
            f"Period: {start_date} to {end_date}, Folds: {self.cv_folds}, "
            f"Purge: {self.purge_days}d, Max Evals: {max_evals}"
        )

    def _compute_fold_ranges(self) -> List[Tuple[pd.Timestamp, pd.Timestamp]]:
        """Compute strictly disjoint integer-day walk-forward folds with purge gap."""
        total_days = int((self.end_date - self.start_date).days)
        if total_days < 1:
            return []

        n_folds = min(self.cv_folds, max(1, total_days))
        if n_folds != self.cv_folds:
            logger.warning(
                f"Total duration ({total_days} days) is less than cv_folds ({self.cv_folds}). "
                f"Reducing folds to {n_folds}."
            )
            self.cv_folds = n_folds

        if n_folds == 1:
            return [(self.start_date, self.end_date)]

        # Effective purge shrinks gracefully on very short unit-test windows.
        max_total_gaps = max(0, total_days - n_folds * 2)
        per_gap = min(
            self.purge_days,
            max_total_gaps // max(1, n_folds - 1),
        )
        usable_days = total_days - per_gap * (n_folds - 1)
        base_span = usable_days // n_folds
        remainder = usable_days % n_folds

        fold_ranges: List[Tuple[pd.Timestamp, pd.Timestamp]] = []
        cursor = self.start_date
        for fold in range(n_folds):
            span = base_span + (1 if fold < remainder else 0)
            fold_end = (
                self.end_date
                if fold == n_folds - 1
                else min(self.end_date, cursor + pd.Timedelta(days=max(1, span) - 1))
            )
            if fold_end >= cursor:
                fold_ranges.append((cursor, fold_end))
            cursor = fold_end + pd.Timedelta(days=1 + per_gap)
            if cursor > self.end_date:
                break

        if not fold_ranges:
            return [(self.start_date, self.end_date)]

        logger.debug(f"Computed Disjoint Fold Ranges: {fold_ranges}")
        return fold_ranges

    def _params_to_key(self, params: Dict[str, Any]) -> str:
        try:
            serializable_params = {
                k: str(v) if isinstance(v, (np.integer, np.floating)) else v
                for k, v in params.items()
            }
            serialized = json.dumps(serializable_params, sort_keys=True, default=str)
            return hashlib.md5(serialized.encode()).hexdigest()
        except TypeError as e:
            logger.error(f"Error creating cache key for params {params}: {e}. Using fallback hash.")
            return hashlib.md5(str(params).encode()).hexdigest()

    def _generate_signals_batch(
        self,
        strategy_instance: Any,
        fold_start: pd.Timestamp,
        fold_end: pd.Timestamp,
        *,
        raise_on_error: bool = False,
    ) -> Dict[str, pd.DataFrame]:
        try:
            df_signals_raw = strategy_instance.generate_signals(
                ticker=self.tickers,
                start_date=fold_start.strftime("%Y-%m-%d"),
                end_date=fold_end.strftime("%Y-%m-%d"),
                initial_position=self.initial_position,
                latest_only=False,
            )

            signals_dict: Dict[str, pd.DataFrame] = {}
            if isinstance(df_signals_raw, pd.DataFrame) and not df_signals_raw.empty:
                if isinstance(df_signals_raw.index, pd.MultiIndex):
                    ticker_level_name = (
                        df_signals_raw.index.names[0] if df_signals_raw.index.names[0] else 0
                    )
                    signals_dict = {
                        str(ticker_key): df.reset_index(level=ticker_level_name, drop=True)
                        for ticker_key, df in df_signals_raw.groupby(level=ticker_level_name)
                    }
                elif "ticker" in df_signals_raw.columns:
                    signals_dict = {
                        str(ticker_key): group.drop(columns=["ticker"]).set_index(
                            group.index.name or "date"
                        )
                        for ticker_key, group in df_signals_raw.groupby("ticker")
                    }
                elif len(self.tickers) == 1:
                    if not isinstance(df_signals_raw.index, pd.DatetimeIndex):
                        try:
                            df_signals_raw.index = pd.to_datetime(df_signals_raw.index)
                        except Exception as e:
                            logger.warning(
                                f"Failed to convert index to DatetimeIndex for {self.tickers[0]}: {e}"
                            )
                            return {}
                    signals_dict = {str(self.tickers[0]): df_signals_raw}
                else:
                    logger.warning(
                        f"Unexpected DataFrame format from strategy for multiple tickers on fold {fold_start.date()}-{fold_end.date()}."
                    )
                    return {}
            elif isinstance(df_signals_raw, dict):
                signals_dict = {str(k): v for k, v in df_signals_raw.items()}
            else:
                return {}

            final_signals: Dict[str, pd.DataFrame] = {}
            required_cols = ["signal", "close"]
            for ticker_key_orig, df in signals_dict.items():
                ticker = str(ticker_key_orig)
                if not isinstance(df, pd.DataFrame) or df.empty:
                    continue
                if not isinstance(df.index, pd.DatetimeIndex):
                    try:
                        df.index = pd.to_datetime(df.index)
                    except Exception:
                        continue

                if any(col not in df.columns for col in required_cols):
                    continue

                current_df_index_tz = df.index.tz
                if current_df_index_tz is not None and fold_start.tzinfo is None:
                    fold_start_aware = fold_start.tz_localize(current_df_index_tz)
                    fold_end_aware = fold_end.tz_localize(current_df_index_tz)
                elif current_df_index_tz is None and fold_start.tzinfo is not None:
                    fold_start_aware = fold_start.tz_localize(None)
                    fold_end_aware = fold_end.tz_localize(None)
                else:
                    fold_start_aware = fold_start
                    fold_end_aware = fold_end

                df_filtered = df.loc[fold_start_aware:fold_end_aware].copy()
                if not df_filtered.empty:
                    final_signals[ticker] = df_filtered

            return final_signals

        except Exception as e:
            logger.error(
                f"Error generating signals batch for fold {fold_start.date()}-{fold_end.date()}: {e}"
            )
            logger.error(traceback.format_exc())
            if raise_on_error:
                raise
            return {}

    def close(self) -> None:
        """Dispose database engine and cleanly close any shared multiprocessing pool."""
        if self._pool is not None:
            try:
                self._pool.close()
                self._pool.join()
            except Exception:
                self._pool.terminate()
            finally:
                self._pool = None
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None
        self._price_repo = None
        self._fundamentals_repo = None
        self._signal_repo = None

    def __enter__(self) -> "StrategyOptimizer":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __getstate__(self) -> Dict[str, Any]:
        """Exclude live SQLAlchemy engine, repos, and Pool when pickling workers."""
        state = self.__dict__.copy()
        state["_engine"] = None
        state["_price_repo"] = None
        state["_fundamentals_repo"] = None
        state["_signal_repo"] = None
        state["_pool"] = None
        return state

    def _get_repos(self):
        if self._price_repo is None and self.db_config is not None:
            (
                self._engine,
                self._price_repo,
                self._fundamentals_repo,
                self._signal_repo,
            ) = create_data_repositories(self.db_config)
        return self._price_repo, self._fundamentals_repo, self._signal_repo

    def _create_strategy(self, params: Dict[str, Any]):
        price_repo, fundamentals_repo, signal_repo = self._get_repos()
        return instantiate_strategy(
            self.strategy_class,
            params,
            db_config=self.db_config,
            price_repo=price_repo,
            fundamentals_repo=fundamentals_repo,
            signal_repo=signal_repo,
        )

    def _get_pool(self, num_processes: int) -> Pool:
        if self._pool is None:
            self._pool = Pool(processes=num_processes)
        return self._pool

    def _evaluate_fold(self, params: Dict[str, Any], fold_idx: int) -> Dict[str, Any]:
        if fold_idx >= len(self._fold_ranges) or not self._fold_ranges:
            return {"status": "error", "fold": fold_idx, "error": "Invalid fold index"}

        fold_start, fold_end = self._fold_ranges[fold_idx]
        fold_label = f"{fold_start.date()}_to_{fold_end.date()}"
        logger.info(f"Evaluating Fold {fold_idx + 1}/{self.cv_folds} ({fold_label})")

        try:
            strategy_instance = self._create_strategy(params)
            signals_dict = self._generate_signals_batch(
                strategy_instance, fold_start, fold_end, raise_on_error=True
            )

            has_non_empty_signals = bool(signals_dict) and any(
                isinstance(df, pd.DataFrame) and not df.empty
                for df in signals_dict.values()
            )
            if not has_non_empty_signals:
                zero_portfolio_metrics = {
                    **{k: 0.0 for k in PerformanceEvaluator._get_metric_names()},
                    "signal_accuracy": 0.0,
                }
                return {
                    "status": "empty",
                    "fold": fold_idx,
                    "portfolio_metrics": zero_portfolio_metrics,
                    "portfolio_returns": pd.Series(dtype=float),
                    "ticker_metrics": {},
                    "notes": "No valid signals generated",
                }

            portfolio_metrics = PerformanceEvaluator.compute_portfolio_metrics(signals_dict)

            # Capture daily portfolio return stream for stitched multi-year DD evaluation
            if len(signals_dict) == 1:
                _, df_s = next(iter(signals_dict.items()))
                if "mtm_return" in df_s.columns:
                    fold_ret_series = pd.to_numeric(df_s["mtm_return"], errors="coerce").fillna(0.0)
                elif "position" in df_s.columns:
                    fold_ret_series = (
                        df_s["close"].ffill().pct_change(fill_method=None).where(df_s["close"].notna())
                        * df_s["position"].shift(1)
                    ).fillna(0.0)
                else:
                    fold_ret_series = pd.Series(dtype=float)
            else:
                _, _, fold_ret_series, _, _ = PerformanceEvaluator.build_portfolio_series(
                    signals_dict
                )

            ticker_metrics_individual: Dict[str, MetricsDict] = {}
            try:
                valid_signals_dict_for_indiv = {
                    k: v
                    for k, v in signals_dict.items()
                    if isinstance(v, pd.DataFrame) and "position" in v.columns
                }
                if valid_signals_dict_for_indiv:
                    ticker_metrics_individual = {
                        tk: PerformanceEvaluator.compute_single_asset_metrics(
                            df_tk, ticker_name=tk
                        )
                        for tk, df_tk in valid_signals_dict_for_indiv.items()
                    }
            except Exception as e_ticker:
                logger.warning(
                    f"Fold {fold_idx + 1}: Failed informational individual ticker metrics: {e_ticker}"
                )

            return {
                "status": "ok",
                "fold": fold_idx,
                "portfolio_metrics": portfolio_metrics,
                "portfolio_returns": fold_ret_series,
                "ticker_metrics": ticker_metrics_individual,
            }

        except Exception as e:
            logger.error(f"Error evaluating fold {fold_idx + 1} ({fold_label}): {e}")
            logger.error(traceback.format_exc())
            return {"status": "error", "fold": fold_idx, "error": str(e)}

    def walk_forward_cv(
        self,
        params: Dict[str, Any],
    ) -> Tuple[Optional[MetricsDict], Optional[Dict[str, MetricsDict]]]:
        """Run walk-forward CV, averaging clipped per-fold scores & stitching multi-year DD."""
        params_key = self._params_to_key(params)
        if params_key in self._evaluation_cache:
            return self._evaluation_cache[params_key]

        if not self._fold_ranges:
            self._evaluation_cache[params_key] = (None, None)
            return None, None

        n_folds = len(self._fold_ranges)
        if n_folds > 1 and self.n_jobs != 1:
            try:
                fold_eval_func = partial(self._evaluate_fold, params)
                num_processes = min(self.n_jobs if self.n_jobs > 0 else cpu_count(), n_folds)
                pool = self._get_pool(num_processes)
                fold_results = pool.map(fold_eval_func, range(n_folds))
            except Exception as pool_error:
                logger.error(
                    f"Multiprocessing pool failed: {pool_error}. Falling back to sequential execution."
                )
                fold_results = [self._evaluate_fold(params, i) for i in range(n_folds)]
        else:
            fold_results = [self._evaluate_fold(params, i) for i in range(n_folds)]

        valid_results = sorted(
            [r for r in fold_results if r.get("status") == "ok"],
            key=lambda r: r.get("fold", 0),
        )
        failed_results = [r for r in fold_results if r.get("status") != "ok"]

        if failed_results or len(valid_results) < n_folds:
            failed_folds = [r.get("fold") for r in failed_results]
            logger.warning(
                f"Walk-forward CV rejecting params: {len(failed_results)}/{n_folds} "
                f"fold(s) failed ({failed_folds}). Refusing to average partial folds."
            )
            self._evaluation_cache[params_key] = (None, None)
            return None, None

        all_portfolio_metrics = [r["portfolio_metrics"] for r in valid_results]
        avg_portfolio_metrics_df = pd.DataFrame(all_portfolio_metrics)
        avg_portfolio_metrics = avg_portfolio_metrics_df.mean().fillna(0.0).to_dict()

        # Average ALREADY-CLIPPED per-fold composite_risk_adjusted so a single lucky
        # fold (+100 Calmar) can NEVER overwhelm 3 losing folds!
        if "composite_risk_adjusted" in avg_portfolio_metrics_df.columns:
            per_fold_comp = avg_portfolio_metrics_df["composite_risk_adjusted"].fillna(0.0)
            avg_portfolio_metrics["composite_risk_adjusted"] = float(per_fold_comp.mean())
        else:
            avg_portfolio_metrics["composite_risk_adjusted"] = (
                PerformanceEvaluator.composite_risk_adjusted(avg_portfolio_metrics)
            )

        if "harmonic_mean" in avg_portfolio_metrics_df.columns:
            avg_portfolio_metrics["harmonic_mean"] = float(
                avg_portfolio_metrics_df["harmonic_mean"].fillna(0.0).mean()
            )
        else:
            avg_portfolio_metrics["harmonic_mean"] = PerformanceEvaluator.harmonic_mean(
                avg_portfolio_metrics
            )

        # Stitch fold return series to compute true multi-year drawdown & duration
        # (prevents two consecutive -25% folds from appearing as -25% instead of -43.75%).
        fold_series_list = [
            r["portfolio_returns"]
            for r in valid_results
            if isinstance(r.get("portfolio_returns"), pd.Series)
            and not r["portfolio_returns"].empty
        ]
        if fold_series_list:
            stitched = pd.concat(fold_series_list).sort_index()
            stitched = stitched[~stitched.index.duplicated(keep="last")]
            if not stitched.empty:
                stitched_metrics = PerformanceEvaluator._calculate_metrics_from_returns(stitched)
                avg_portfolio_metrics["max_drawdown"] = float(
                    min(
                        avg_portfolio_metrics.get("max_drawdown", 0.0),
                        stitched_metrics["max_drawdown"],
                    )
                )
                avg_portfolio_metrics["drawdown_duration"] = float(
                    max(
                        avg_portfolio_metrics.get("drawdown_duration", 0.0),
                        stitched_metrics["drawdown_duration"],
                    )
                )
                avg_portfolio_metrics["stitched_max_drawdown"] = float(
                    stitched_metrics["max_drawdown"]
                )
                avg_portfolio_metrics["stitched_drawdown_duration"] = float(
                    stitched_metrics["drawdown_duration"]
                )

        # Sum trades across folds rather than averaging (#72) so min_trades=10
        # means >= 10 trades over the training period rather than ~40 across 4 folds.
        if "num_trades" in avg_portfolio_metrics_df.columns:
            avg_portfolio_metrics["num_trades"] = float(
                avg_portfolio_metrics_df["num_trades"].fillna(0.0).sum()
            )
        all_ticker_metrics_by_fold = [r.get("ticker_metrics", {}) for r in valid_results]
        aggregated_ticker_metrics: Dict[str, List[MetricsDict]] = {}
        for fold_ticker_metrics in all_ticker_metrics_by_fold:
            for ticker, metrics in fold_ticker_metrics.items():
                if not isinstance(metrics, dict):
                    continue
                aggregated_ticker_metrics.setdefault(ticker, []).append(metrics)

        avg_ticker_metrics_result: Optional[Dict[str, MetricsDict]] = {}
        if aggregated_ticker_metrics:
            for ticker, metrics_list in aggregated_ticker_metrics.items():
                if metrics_list:
                    avg_metrics_df = pd.DataFrame(metrics_list)
                    avg_metrics_for_ticker = avg_metrics_df.mean().fillna(0.0).to_dict()
                    if "harmonic_mean" in avg_metrics_df.columns:
                        avg_metrics_for_ticker["harmonic_mean"] = float(
                            avg_metrics_df["harmonic_mean"].fillna(0.0).mean()
                        )
                    avg_ticker_metrics_result[ticker] = avg_metrics_for_ticker
        else:
            avg_ticker_metrics_result = None

        result = (avg_portfolio_metrics, avg_ticker_metrics_result)
        self._evaluation_cache[params_key] = result
        return result

    def evaluate_period(
        self,
        params: Dict[str, Any],
        start_date: str,
        end_date: str,
    ) -> Optional[MetricsDict]:
        """Evaluate fixed ``params`` on a single untouched Validation or OOS date window."""
        period_start = pd.to_datetime(start_date)
        period_end = pd.to_datetime(end_date)
        if period_end <= period_start:
            raise ValueError("end_date must be after start_date")

        strategy_instance = self._create_strategy(params)
        signals_dict = self._generate_signals_batch(strategy_instance, period_start, period_end)
        if not signals_dict:
            return None
        return PerformanceEvaluator.compute_portfolio_metrics(signals_dict)

    @staticmethod
    def _extract_portfolio_returns(
        signals_dict: Dict[str, pd.DataFrame],
    ) -> Optional[pd.Series]:
        """Extract the daily portfolio return stream consistent with metric evaluation."""
        if not signals_dict:
            return None
        if len(signals_dict) == 1:
            _, df_s = next(iter(signals_dict.items()))
            if df_s.empty or "position" not in df_s.columns or "close" not in df_s.columns:
                return None
            return PerformanceEvaluator.build_single_asset_returns(df_s)

        _, _, portfolio_returns, _, _ = PerformanceEvaluator.build_portfolio_series(
            signals_dict
        )
        return portfolio_returns

    def evaluate_period_with_returns(
        self,
        params: Dict[str, Any],
        start_date: str,
        end_date: str,
    ) -> Tuple[Optional[MetricsDict], Optional[pd.Series]]:
        """Evaluate fixed params and return both metrics and daily portfolio returns."""
        period_start = pd.to_datetime(start_date)
        period_end = pd.to_datetime(end_date)
        if period_end <= period_start:
            raise ValueError("end_date must be after start_date")

        strategy_instance = self._create_strategy(params)
        signals_dict = self._generate_signals_batch(
            strategy_instance, period_start, period_end
        )
        if not signals_dict:
            return None, None
        metrics = PerformanceEvaluator.compute_portfolio_metrics(signals_dict)
        return metrics, self._extract_portfolio_returns(signals_dict)

    def _calculate_risk_penalty(self, portfolio_metrics: MetricsDict) -> float:
        if not portfolio_metrics:
            return 100.0

        penalty = 0.0
        max_dd_thresh = self.risk_thresholds.get("max_drawdown", -1.0)
        max_dd = portfolio_metrics.get("max_drawdown", 0.0)
        if max_dd < max_dd_thresh:
            penalty += abs(max_dd - max_dd_thresh) * 2.0

        vol_thresh = self.risk_thresholds.get("annualized_volatility", 1.0)
        vol = portfolio_metrics.get("annualized_volatility", 0.0)
        if vol > vol_thresh:
            penalty += vol - vol_thresh

        dd_dur_thresh = self.risk_thresholds.get("drawdown_duration", 365 * 10)
        dd_dur = portfolio_metrics.get("drawdown_duration", 0.0)
        if dd_dur > dd_dur_thresh:
            penalty += (dd_dur - dd_dur_thresh) / 252.0

        ulcer_thresh = self.risk_thresholds.get("ulcer_index")
        if ulcer_thresh is not None:
            ulcer = portfolio_metrics.get("ulcer_index", 0.0)
            if ulcer > ulcer_thresh:
                penalty += (ulcer - ulcer_thresh) * 2.0

        return penalty

    def _objective_function(self, params: Dict[str, Any]) -> Dict[str, Any]:
        trial_run_name = f"Trial_{params_to_short_str(params)}"
        if len(trial_run_name) > 250:
            trial_run_name = trial_run_name[:250]

        with mlflow.start_run(nested=True, run_name=trial_run_name):
            serializable_params_for_mlflow = {}
            for key, value in params.items():
                if isinstance(value, np.integer):
                    serializable_params_for_mlflow[key] = int(value)
                elif isinstance(value, np.floating):
                    serializable_params_for_mlflow[key] = float(value)
                elif isinstance(value, np.ndarray):
                    serializable_params_for_mlflow[key] = str(list(value))
                else:
                    serializable_params_for_mlflow[key] = value

            try:
                mlflow.log_params(serializable_params_for_mlflow)
            except Exception as e_mlflow_param:
                logger.error(f"Failed to log some params to MLflow: {e_mlflow_param}")

            mlflow.set_tag("strategy_class", self.strategy_class.__name__)

            avg_portfolio_metrics, avg_ticker_metrics = self.walk_forward_cv(params)

            if avg_portfolio_metrics is None:
                mlflow.log_metric("objective_score", -DEFAULT_EVAL_FAILURE_LOSS)
                mlflow.log_metric("risk_penalty", 0.0)
                return {
                    "loss": DEFAULT_EVAL_FAILURE_LOSS,
                    "status": STATUS_OK,
                    "params": params,
                    "portfolio_metrics": None,
                    "ticker_metrics": None,
                    "objective_score": -DEFAULT_EVAL_FAILURE_LOSS,
                    "risk_penalty": 0.0,
                    "notes": "Walk-forward CV failed",
                }

            is_no_effective_trade = (
                (
                    np.isclose(avg_portfolio_metrics.get("annualized_volatility", 0.0), 0.0, atol=1e-7)
                    and np.isclose(avg_portfolio_metrics.get("max_drawdown", 0.0), 0.0, atol=1e-7)
                    and avg_portfolio_metrics.get("active_days", 0.0) <= 0.0
                )
                or (
                    self.min_trades > 0
                    and avg_portfolio_metrics.get("num_trades", 0.0) < self.min_trades
                )
            )

            if is_no_effective_trade:
                objective_score_no_trade = -DEFAULT_NO_TRADE_LOSS
                mlflow.log_metric("objective_score", objective_score_no_trade)
                mlflow.log_metric("risk_penalty", 0.0)
                mlflow.log_metrics(
                    {
                        f"avg_portfolio_{k}": v
                        for k, v in avg_portfolio_metrics.items()
                        if np.isfinite(v)
                    }
                )
                return {
                    "loss": DEFAULT_NO_TRADE_LOSS,
                    "status": STATUS_OK,
                    "params": params,
                    "portfolio_metrics": avg_portfolio_metrics,
                    "ticker_metrics": avg_ticker_metrics,
                    "objective_score": objective_score_no_trade,
                    "risk_penalty": 0.0,
                    "notes": "No effective trading activity",
                }

            primary_metric_value = avg_portfolio_metrics.get(self.optimization_metric, 0.0)
            penalty = self._calculate_risk_penalty(avg_portfolio_metrics)
            objective_score = primary_metric_value - penalty
            loss = -objective_score

            mlflow.log_metric(f"avg_portfolio_{self.optimization_metric}", primary_metric_value)
            mlflow.log_metric("risk_penalty", penalty)
            mlflow.log_metric("objective_score", objective_score)
            mlflow.log_metrics(
                {
                    f"avg_portfolio_{k}": v
                    for k, v in avg_portfolio_metrics.items()
                    if k != self.optimization_metric and np.isfinite(v)
                }
            )

            return {
                "loss": loss,
                "status": STATUS_OK,
                "params": params,
                "portfolio_metrics": avg_portfolio_metrics,
                "ticker_metrics": avg_ticker_metrics,
                "objective_score": objective_score,
                "risk_penalty": penalty,
            }

    def run_optimization(self) -> Tuple[Dict[str, Any], pd.DataFrame, pd.DataFrame]:
        """Execute Hyperopt TPE optimization and persist MLflow & CSV/JSON artifacts."""
        configure_mlflow_tracking()
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        main_run_name = f"{self.run_name}_{self.strategy_class.__name__}_{ts}"
        with mlflow.start_run(run_name=main_run_name):
            tickers_hash = hashlib.sha256(
                ",".join(sorted(self.tickers)).encode("utf-8")
            ).hexdigest()[:16]
            mlflow.log_param("strategy_class", self.strategy_class.__name__)
            mlflow.log_param("start_date", self.start_date.strftime("%Y-%m-%d"))
            mlflow.log_param("end_date", self.end_date.strftime("%Y-%m-%d"))
            # Avoid MLflow 6,000-char param crash on >540 tickers; store full list as artifact.
            mlflow.log_param("num_tickers", len(self.tickers))
            mlflow.log_param("tickers_hash", tickers_hash)
            mlflow.log_param("cv_folds", self.cv_folds)
            mlflow.log_param("purge_days", self.purge_days)
            mlflow.log_param("max_evals", self.max_evals)
            mlflow.log_param("seed", self.seed)
            mlflow.log_param("optimization_metric", self.optimization_metric)
            mlflow.log_param("risk_thresholds", json.dumps(self.risk_thresholds))
            try:
                mlflow.log_text("\n".join(self.tickers), "tickers.txt")
            except Exception as text_err:
                logger.debug(f"Could not log tickers.txt artifact: {text_err}")

            trials = Trials()
            try:
                best_hyperparams_raw = fmin(
                    fn=self._objective_function,
                    space=self.search_space,
                    algo=tpe.suggest,
                    max_evals=self.max_evals,
                    trials=trials,
                    show_progressbar=True,
                    rstate=np.random.default_rng(self.seed),
                )
                best_params = space_eval(self.search_space, best_hyperparams_raw)
            except Exception as e:
                logger.error(f"Hyperopt optimization failed: {e}")
                logger.error(traceback.format_exc())
                best_trial_fallback = _safe_best_trial(trials)
                if (
                    best_trial_fallback
                    and "result" in best_trial_fallback
                    and "loss" in best_trial_fallback["result"]
                ):
                    logger.warning("Optimization interrupted. Using best trial found so far.")
                    best_params = space_eval(
                        self.search_space, best_trial_fallback["misc"]["vals"]
                    )
                else:
                    logger.error("No usable trials completed. Returning empty results.")
                    return {}, pd.DataFrame(), pd.DataFrame()

            best_trial = _safe_best_trial(trials)
            portfolio_report_df = pd.DataFrame()
            param_history_df = pd.DataFrame()

            if (
                best_trial
                and "result" in best_trial
                and best_trial["result"].get("status") == STATUS_OK
            ):
                serializable_best_params_for_mlflow = {}
                for k, v_val in best_params.items():
                    if isinstance(v_val, np.integer):
                        serializable_best_params_for_mlflow[f"best_{k}"] = int(v_val)
                    elif isinstance(v_val, np.floating):
                        serializable_best_params_for_mlflow[f"best_{k}"] = float(v_val)
                    else:
                        serializable_best_params_for_mlflow[f"best_{k}"] = v_val
                mlflow.log_params(serializable_best_params_for_mlflow)

                best_trial_result = best_trial["result"]
                if np.isfinite(best_trial_result.get("objective_score", np.nan)):
                    mlflow.log_metric("best_objective_score", best_trial_result["objective_score"])
                if np.isfinite(best_trial_result.get("risk_penalty", np.nan)):
                    mlflow.log_metric("best_risk_penalty", best_trial_result["risk_penalty"])

                best_portfolio_metrics = best_trial_result.get("portfolio_metrics")
                if best_portfolio_metrics:
                    mlflow.log_metrics(
                        {
                            f"best_portfolio_{k}": v
                            for k, v in best_portfolio_metrics.items()
                            if np.isfinite(v)
                        }
                    )
                    portfolio_report_df = pd.DataFrame([best_portfolio_metrics])
                    for p_name, p_val in best_params.items():
                        try:
                            portfolio_report_df[f"param_{p_name}"] = (
                                p_val.item() if hasattr(p_val, "item") else p_val
                            )
                        except Exception:
                            portfolio_report_df[f"param_{p_name}"] = str(p_val)

                param_history = []
                for i, trial_item in enumerate(trials.trials):
                    result = trial_item.get("result", {})
                    if result.get("status") == STATUS_OK:
                        row: Dict[str, Any] = {"trial": i}
                        current_trial_params = result.get("params") or space_eval(
                            self.search_space, trial_item["misc"]["vals"]
                        )
                        for k_param, v_param in current_trial_params.items():
                            row[k_param] = v_param.item() if hasattr(v_param, "item") else v_param

                        pf_metrics = result.get("portfolio_metrics")
                        if pf_metrics:
                            row.update({f"portfolio_{k}": v for k, v in pf_metrics.items()})

                        row["objective_score"] = result.get("objective_score", np.nan)
                        row["risk_penalty"] = result.get("risk_penalty", np.nan)
                        row["loss"] = result.get("loss", np.nan)
                        row["notes"] = result.get("notes", "")
                        param_history.append(row)
                param_history_df = pd.DataFrame(param_history)

                try:
                    self.artifacts_dir.mkdir(parents=True, exist_ok=True)
                    artifact_run_id = (
                        mlflow.active_run().info.run_id
                        if mlflow.active_run() is not None
                        else ts
                    )
                    report_suffix = (
                        f"{self.strategy_class.__name__}_{self.scope_tag}"
                        if self.scope_tag
                        else self.strategy_class.__name__
                    )
                    portfolio_csv = (
                        self.artifacts_dir
                        / f"optimization_artifact_{report_suffix}_portfolio_performance.csv"
                    )
                    history_csv = (
                        self.artifacts_dir
                        / f"optimization_artifact_{report_suffix}_param_history.csv"
                    )
                    params_json_file = (
                        self.artifacts_dir
                        / f"optimization_artifact_{report_suffix}_bestparams.json"
                    )

                    if not portfolio_report_df.empty:
                        portfolio_report_df.to_csv(portfolio_csv, index=False)
                        mlflow.log_artifact(str(portfolio_csv))
                    if not param_history_df.empty:
                        param_history_df.to_csv(history_csv, index=False)
                        mlflow.log_artifact(str(history_csv))

                    serializable_best_params_for_json = {}
                    for k, v_val in best_params.items():
                        if isinstance(v_val, np.integer):
                            serializable_best_params_for_json[k] = int(v_val)
                        elif isinstance(v_val, np.floating):
                            serializable_best_params_for_json[k] = float(v_val)
                        elif isinstance(v_val, np.bool_):
                            serializable_best_params_for_json[k] = bool(v_val)
                        elif isinstance(v_val, np.ndarray):
                            serializable_best_params_for_json[k] = v_val.tolist()
                        else:
                            serializable_best_params_for_json[k] = v_val

                    with open(params_json_file, "w") as f:
                        json.dump(serializable_best_params_for_json, f, indent=4)
                    mlflow.log_artifact(str(params_json_file))
                    # Preserve run-scoped copies while keeping the legacy "latest" filenames (#90).
                    run_artifact_dir = self.artifacts_dir / "runs" / artifact_run_id
                    run_artifact_dir.mkdir(parents=True, exist_ok=True)
                    for artifact_path in (portfolio_csv, history_csv, params_json_file):
                        if artifact_path.exists():
                            shutil.copy2(
                                artifact_path, run_artifact_dir / artifact_path.name
                            )
                    logger.info(
                        f"Saved reports: {portfolio_csv}, {history_csv}, {params_json_file}"
                    )
                except Exception as io_error:
                    logger.error(f"Error saving optimization artifacts: {io_error}")
            else:
                logger.error("Best trial data not found or trial failed. Cannot generate final reports.")

            return best_params, portfolio_report_df, param_history_df

    def get_evaluation_cache(
        self,
    ) -> Dict[str, Tuple[Optional[MetricsDict], Optional[Dict[str, MetricsDict]]]]:
        return self._evaluation_cache


def params_to_short_str(params: Dict[str, Any], max_len: int = 50) -> str:
    """Create a compact string representation of parameters for MLflow run names."""
    items = []
    for k, v in sorted(params.items()):
        if isinstance(v, np.integer):
            v = int(v)
        elif isinstance(v, np.floating):
            v = float(v)
        elif isinstance(v, np.bool_):
            v = bool(v)

        if isinstance(v, float):
            v_str = f"{v:.3g}"
        elif isinstance(v, (list, tuple)):
            v_str = "-".join(map(str, v))
        else:
            v_str = str(v)

        item_str = f"{k}={v_str}"
        if len(item_str) > max_len / 2:
            item_str = item_str[: int(max_len / 2)] + "~"
        items.append(item_str)

    full_str = "_".join(items)
    return (full_str[: max_len - 3] + "...") if len(full_str) > max_len else full_str
