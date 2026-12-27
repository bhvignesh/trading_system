# trading_system/src/optimizer/sensitivity_analyzer.py

"""Sensitivity analysis module for trading strategy parameters based on portfolio performance."""

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import traceback
from typing import Any, Dict, List, Optional, Tuple

import mlflow
import numpy as np
import pandas as pd
from scipy.stats import spearmanr
from tqdm.auto import tqdm

from src.config.settings import DEFAULT_ARTIFACTS_DIR
from src.data.run_provenance import configure_mlflow_tracking
from .strategy_optimizer import StrategyOptimizer

logger = logging.getLogger(__name__)


class SensitivityAnalyzer:
    """Conducts parameter sensitivity analysis using ``StrategyOptimizer.walk_forward_cv``."""

    def __init__(
        self,
        strategy_optimizer: StrategyOptimizer,
        base_params: Dict[str, Any],
        numeric_perturbation: float = 0.10,
        num_samples_per_param: int = 5,
        num_random_samples: int = 20,
        artifacts_dir: Optional[Path] = None,
    ):
        if not isinstance(strategy_optimizer, StrategyOptimizer):
            raise TypeError("strategy_optimizer must be an instance of StrategyOptimizer")
        if not base_params:
            raise ValueError("base_params cannot be empty.")
        if not 0 < numeric_perturbation < 1:
            logger.warning(
                f"numeric_perturbation ({numeric_perturbation}) is outside the typical (0, 1) range."
            )

        self.optimizer = strategy_optimizer
        self.base_params = base_params.copy()
        self.numeric_perturbation = numeric_perturbation
        self.num_samples_per_param = max(1, num_samples_per_param)
        self.num_random_samples = max(0, num_random_samples)
        self.artifacts_dir = Path(
            artifacts_dir
            if artifacts_dir is not None
            else getattr(strategy_optimizer, "artifacts_dir", DEFAULT_ARTIFACTS_DIR)
        )

        self.numeric_params = {
            k: v
            for k, v in base_params.items()
            if isinstance(v, (int, float)) and not isinstance(v, bool)
        }
        self.non_numeric_params = {
            k: v for k, v in base_params.items() if k not in self.numeric_params
        }

        if not self.numeric_params:
            logger.warning("No numeric parameters found in base_params. Sensitivity analysis might be limited.")
        else:
            logger.info(
                f"Identified {len(self.numeric_params)} numeric parameters for sensitivity analysis: "
                f"{list(self.numeric_params.keys())}"
            )

    def _generate_perturbations(self) -> List[Dict[str, Any]]:
        """Generate unique one-at-a-time and random combined perturbations around ``base_params``."""
        seen_keys = set()
        samples: List[Dict[str, Any]] = []

        def add_sample(param_dict: Dict[str, Any]) -> bool:
            key = json.dumps(param_dict, sort_keys=True, default=str)
            if key not in seen_keys:
                seen_keys.add(key)
                samples.append(param_dict.copy())
                return True
            return False

        add_sample(self.base_params)

        if self.numeric_params:
            steps = np.linspace(
                -self.numeric_perturbation,
                self.numeric_perturbation,
                self.num_samples_per_param,
            )
            for param_name, base_value in self.numeric_params.items():
                for step in steps:
                    if abs(step) < 1e-9:
                        continue

                    perturbed_value = base_value * (1 + step)
                    if isinstance(base_value, int):
                        perturbed_value = max(1, round(perturbed_value))
                        if perturbed_value == base_value:
                            continue
                    elif perturbed_value <= 0 and base_value > 0:
                        perturbed_value = base_value * 0.01

                    sample = self.base_params.copy()
                    sample[param_name] = perturbed_value
                    add_sample(sample)

        if self.numeric_params and self.num_random_samples > 0:
            rng = np.random.default_rng(seed=42)
            attempts = 0
            added_random = 0
            max_attempts = self.num_random_samples * 5

            while added_random < self.num_random_samples and attempts < max_attempts:
                attempts += 1
                sample = self.base_params.copy()
                perturbed_count = 0
                for param_name, base_value in self.numeric_params.items():
                    if rng.random() < 0.5:
                        continue

                    perturb_factor = rng.uniform(
                        -self.numeric_perturbation, self.numeric_perturbation
                    )
                    perturbed_value = base_value * (1 + perturb_factor)

                    if isinstance(base_value, int):
                        perturbed_value = max(1, round(perturbed_value))
                        if perturbed_value == base_value:
                            continue
                    elif perturbed_value <= 0 and base_value > 0:
                        perturbed_value = base_value * 0.01

                    sample[param_name] = perturbed_value
                    perturbed_count += 1

                if perturbed_count > 0 and add_sample(sample):
                    added_random += 1

        logger.info(f"Generated {len(samples)} unique parameter samples for sensitivity analysis.")
        return samples

    def _evaluate_sample(self, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Evaluate a single parameter sample using ``optimizer.walk_forward_cv``."""
        try:
            portfolio_metrics, _ = self.optimizer.walk_forward_cv(params)
            if portfolio_metrics is None:
                logger.warning(f"Evaluation failed or returned no metrics for params: {params}")
                return None

            result: Dict[str, Any] = {}
            for p_name, p_val in params.items():
                result[f"param_{p_name}"] = p_val
            for m_name, m_val in portfolio_metrics.items():
                result[f"metric_{m_name}"] = m_val

            return result

        except Exception as e:
            logger.error(f"Error evaluating sample with params {params}: {e}")
            logger.error(traceback.format_exc())
            return None

    def run(self) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """Run sensitivity analysis, write artifacts into ``self.artifacts_dir``, and return reports."""
        configure_mlflow_tracking()
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        analysis_run_name = (
            f"SensitivityAnalysis_{self.optimizer.strategy_class.__name__}_{ts}"
        )
        with mlflow.start_run(run_name=analysis_run_name, nested=True):
            logger.info(f"Starting sensitivity analysis run: {analysis_run_name}")
            mlflow.log_param("base_params", json.dumps(self.base_params, default=str))
            mlflow.log_param("numeric_perturbation", self.numeric_perturbation)
            mlflow.log_param("num_samples_per_param", self.num_samples_per_param)
            mlflow.log_param("num_random_samples", self.num_random_samples)

            samples = self._generate_perturbations()
            mlflow.log_param("total_samples_generated", len(samples))

            results = []
            for params in tqdm(samples, desc="Evaluating Sensitivity Samples"):
                result = self._evaluate_sample(params)
                if result:
                    results.append(result)

            if not results:
                logger.error("No successful sample evaluations. Cannot perform sensitivity analysis.")
                return pd.DataFrame(), pd.DataFrame()

            sensitivity_df = pd.DataFrame(results)
            param_cols = [
                col
                for col in sensitivity_df.columns
                if col.startswith("param_") and col.removeprefix("param_") in self.numeric_params
            ]
            metric_cols = [col for col in sensitivity_df.columns if col.startswith("metric_")]

            if not param_cols or not metric_cols:
                return sensitivity_df, pd.DataFrame()

            impact_data = []
            target_metrics = [
                "metric_composite_risk_adjusted",
                "metric_sortino_ratio",
                "metric_calmar_ratio",
                "metric_sharpe_ratio",
                "metric_annualized_return",
                "metric_max_drawdown",
                "metric_annualized_volatility",
                "metric_signal_accuracy",
            ]
            available_target_metrics = [m for m in target_metrics if m in sensitivity_df.columns]

            for p_col in param_cols:
                param_name = p_col.removeprefix("param_")
                row: Dict[str, Any] = {"parameter": param_name}

                if sensitivity_df[p_col].nunique() < 2:
                    for m_col in available_target_metrics:
                        metric_name = m_col.removeprefix("metric_")
                        row[f"{metric_name}_corr"] = np.nan
                        row[f"{metric_name}_pval"] = np.nan
                    impact_data.append(row)
                    continue

                for m_col in available_target_metrics:
                    metric_name = m_col.removeprefix("metric_")
                    if sensitivity_df[m_col].nunique() < 2:
                        row[f"{metric_name}_corr"] = np.nan
                        row[f"{metric_name}_pval"] = np.nan
                        continue

                    try:
                        valid_data = sensitivity_df[[p_col, m_col]].dropna()
                        if len(valid_data) < 3:
                            corr, p_value = np.nan, np.nan
                        else:
                            corr, p_value = spearmanr(valid_data[p_col], valid_data[m_col])
                            if np.isnan(corr):
                                corr, p_value = np.nan, np.nan
                        row[f"{metric_name}_corr"] = corr
                        row[f"{metric_name}_pval"] = p_value
                    except Exception as corr_err:
                        logger.warning(
                            f"Could not calculate Spearman correlation for {param_name} and {metric_name}: {corr_err}"
                        )
                        row[f"{metric_name}_corr"] = np.nan
                        row[f"{metric_name}_pval"] = np.nan

                impact_data.append(row)

            parameter_impact_df = pd.DataFrame(impact_data).set_index("parameter")

            try:
                self.artifacts_dir.mkdir(parents=True, exist_ok=True)
                strat_name = self.optimizer.strategy_class.__name__
                results_csv = self.artifacts_dir / f"sensitivity_analysis_{strat_name}_results.csv"
                impact_csv = self.artifacts_dir / f"sensitivity_analysis_{strat_name}_impact.csv"

                sensitivity_df.to_csv(results_csv, index=False)
                parameter_impact_df.to_csv(impact_csv)

                mlflow.log_artifact(str(results_csv))
                mlflow.log_artifact(str(impact_csv))
                logger.info(f"Saved sensitivity reports: {results_csv}, {impact_csv}")
            except Exception as io_error:
                logger.error(f"Error saving sensitivity analysis artifacts: {io_error}")

            return sensitivity_df, parameter_impact_df
