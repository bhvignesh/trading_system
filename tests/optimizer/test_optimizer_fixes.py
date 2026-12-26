"""Regression tests for strategy signature consistency and optimizer/evaluator fixes."""

import glob
import importlib
import inspect
import json
import os
import pickle
from unittest.mock import MagicMock

import mlflow
import numpy as np
import pandas as pd
from hyperopt import hp

from src.optimizer.performance_evaluator import PerformanceEvaluator as PortfolioEvaluator
from src.optimizer.sensitivity_analyzer import SensitivityAnalyzer as PortfolioSensitivity
from src.optimizer.strategy_optimizer import StrategyOptimizer as PortfolioOptimizer
from src.optimizer.ticker_level.performance_evaluator import (
    PerformanceEvaluator as TickerEvaluator,
)
from src.optimizer.ticker_level.sensitivity_analyzer import (
    SensitivityAnalyzer as TickerSensitivity,
)
from src.optimizer.ticker_level.strategy_optimizer import (
    StrategyOptimizer as TickerOptimizer,
)
from src.strategies.base_strat import BaseStrategy


def test_all_strategies_conform_to_base_generate_signals_ticker_param():
    """Enforce LSP: every BaseStrategy subclass must name its first arg 'ticker'."""
    mismatches = []
    discovered = 0
    for path in sorted(glob.glob("src/strategies/**/*.py", recursive=True)):
        modname = path[:-3].replace("/", ".")
        if modname.endswith(("base_strat", "risk_management")):
            continue
        mod = importlib.import_module(modname)
        for _, cls in inspect.getmembers(mod, inspect.isclass):
            if (
                issubclass(cls, BaseStrategy)
                and cls is not BaseStrategy
                and cls.__module__ == mod.__name__
            ):
                discovered += 1
                params = list(inspect.signature(cls.generate_signals).parameters)
                if len(params) < 2 or params[1] != "ticker":
                    mismatches.append((cls.__name__, params[1] if len(params) > 1 else None))

    assert discovered >= 45
    assert mismatches == []


def test_sortino_uses_mar_zero_rms_downside_deviation_in_both_evaluators():
    """Two identical loss days have std==0 around negative mean, but non-zero RMS below 0."""
    # Day-to-day returns after day 0: +10%, -5%, +10%, -5% (position=1 throughout)
    closes = [100.0, 110.0, 104.5, 114.95, 109.2025]
    dates = pd.date_range("2024-01-01", periods=len(closes), freq="D")
    df = pd.DataFrame({"close": closes, "position": [1] * len(closes), "signal": [1] * len(closes)}, index=dates)

    expected_rets = np.array([0.10, -0.05, 0.10, -0.05])
    expected_downside = np.sqrt(np.mean(np.minimum(expected_rets, 0.0) ** 2))
    expected_sortino = (expected_rets.mean() / expected_downside) * np.sqrt(252)

    ticker_metrics = TickerEvaluator.compute_metrics(df, rf_annual=0.0)
    portfolio_single = PortfolioEvaluator.compute_single_asset_metrics(df, rf_annual=0.0)
    # Note: single_asset_metrics includes day 0 as 0.0; check _calculate_metrics_from_returns directly too
    direct_metrics = PortfolioEvaluator._calculate_metrics_from_returns(
        pd.Series(expected_rets), rf_annual=0.0
    )

    assert np.isclose(ticker_metrics["sortino_ratio"], expected_sortino, rtol=1e-5)
    assert np.isclose(direct_metrics["sortino_ratio"], expected_sortino, rtol=1e-5)
    assert portfolio_single["sortino_ratio"] > 0.0

    # Default India 6.5% Rf strictly lowers Sharpe and Sortino relative to rf_annual=0.0
    default_direct = PortfolioEvaluator._calculate_metrics_from_returns(pd.Series(expected_rets))
    assert default_direct["sharpe_ratio"] < direct_metrics["sharpe_ratio"]
    assert default_direct["sortino_ratio"] < direct_metrics["sortino_ratio"]


def test_portfolio_metrics_uses_risk_managed_position_and_drops_day_zero():
    """Multi-ticker portfolio uses 'position' (holding) over impulse 'signal' and drops day 0."""
    dates = pd.date_range("2024-01-01", periods=4, freq="D")
    # Signal fires only on day 0, while position holds long on days 0, 1 and exits to 0 on day 2.
    # Day 1 return = +10% (earned because pos[0]==1), Day 2 return = +10% (earned because pos[1]==1),
    # Day 3 return = -20% (avoided because pos[2]==0).
    df_a = pd.DataFrame(
        {
            "close": [100.0, 110.0, 121.0, 96.8],
            "signal": [1, 0, 0, 0],
            "position": [1, 1, 0, 0],
        },
        index=dates,
    )
    df_b = df_a.copy()

    # Zero-cost, no-cash-yield mode reproduces exact theoretical 1.1 * 1.1 - 1 = 0.21
    metrics = PortfolioEvaluator.compute_portfolio_metrics(
        {"A.NS": df_a, "B.NS": df_b}, rebalance_cost_bps=0.0, credit_cash_rf=False
    )
    assert np.isclose(metrics["cumulative_return"], 0.21, rtol=1e-6)
    # Only 3 valid return days (days 1, 2, 3), 2 positive -> win_rate = 2/3 (day 0 not diluted in)
    assert np.isclose(metrics["win_rate"], 2.0 / 3.0, rtol=1e-6)
    assert metrics["max_drawdown"] == 0.0

    # Default realistic 15 bps turnover cost strictly reduces net return below 0.21
    net_metrics = PortfolioEvaluator.compute_portfolio_metrics(
        {"A.NS": df_a, "B.NS": df_b}, credit_cash_rf=False
    )
    assert 0.20 < net_metrics["cumulative_return"] < 0.21


def test_ticker_evaluator_handles_catastrophic_loss_without_complex_numbers():
    dates = pd.date_range("2024-01-01", periods=3, freq="D")
    # Position = 2 (leveraged) on a -60% move -> -120% return
    df = pd.DataFrame({"close": [100.0, 40.0, 40.0], "position": [2, 0, 0]}, index=dates)
    metrics = TickerEvaluator.compute_metrics(df)
    assert metrics["annualized_return"] == -1.0
    assert all(np.isfinite(v) for v in metrics.values())


class _FakeStrategy(BaseStrategy):
    def generate_signals(
        self,
        ticker,
        start_date=None,
        end_date=None,
        initial_position=0,
        latest_only=False,
    ) -> pd.DataFrame:
        tickers = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.date_range(start_date or "2024-01-01", end_date or "2024-01-20", freq="D")
        frames = []
        for t in tickers:
            closes = np.linspace(100.0, 110.0, len(dates))
            frames.append(
                pd.DataFrame(
                    {
                        "ticker": t,
                        "date": dates,
                        "close": closes,
                        "signal": 1,
                        "position": 1,
                    }
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def test_optimizers_context_manager_and_pickle_drop_engine():
    for cls in (PortfolioOptimizer, TickerOptimizer):
        mock_engine = MagicMock()
        opt = cls(
            strategy_class=_FakeStrategy,
            db_config=None,
            search_space={"window": hp.choice("window", [5])},
            tickers=["AAA.NS"],
            start_date="2024-01-01",
            end_date="2024-01-20",
            cv_folds=1,
            max_evals=1,
            n_jobs=1,
        )
        opt._engine = mock_engine
        opt._price_repo = object()

        # Must be picklable for multiprocessing even if _engine was set
        restored = pickle.loads(pickle.dumps(opt))
        assert restored._engine is None
        assert restored._price_repo is None

        with opt:
            mock_engine.dispose.assert_not_called()
        mock_engine.dispose.assert_called_once()
        assert opt._engine is None


def test_ticker_level_optimizer_runs_and_writes_best_params_json(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'mlflow.db'}")
    artifacts_dir = tmp_path / "optimization_artifacts"
    with TickerOptimizer(
        strategy_class=_FakeStrategy,
        db_config=None,
        search_space={"window": hp.choice("window", [10])},
        tickers=["AAA.NS", "BBB.NS"],
        start_date="2024-01-01",
        end_date="2024-01-20",
        cv_folds=1,
        max_evals=1,
        n_jobs=1,
        artifacts_dir=artifacts_dir,
    ) as opt:
        best_params, perf_df, hist_df = opt.run_optimization()

    assert best_params == {"window": 10}
    assert not perf_df.empty
    assert not hist_df.empty
    best_json = artifacts_dir / "optimization_artifact__FakeStrategy_bestparams.json"
    assert best_json.exists()
    assert json.loads(best_json.read_text()) == {"window": 10}

    default_opt = PortfolioOptimizer(
        strategy_class=_FakeStrategy,
        db_config=None,
        search_space={},
        tickers=["AAA.NS"],
        start_date="2024-01-01",
        end_date="2024-01-20",
        cv_folds=1,
        max_evals=1,
        n_jobs=1,
    )
    assert default_opt.artifacts_dir.name == "optimization_artifacts"


def test_sensitivity_analyzers_handle_lists_booleans_and_int_types():
    opt = PortfolioOptimizer(
        strategy_class=_FakeStrategy,
        db_config=None,
        search_space={},
        tickers=["AAA.NS"],
        start_date="2024-01-01",
        end_date="2024-01-20",
        cv_folds=1,
        max_evals=1,
        n_jobs=1,
    )
    # Portfolio sensitivity must handle list/dict params (like KSTStrategy) without TypeError
    ps = PortfolioSensitivity(
        opt,
        base_params={
            "window": 20,
            "long_only": True,
            "roc_periods": [8, 13, 21, 34],
            "risk_params": {"stop_loss_pct": 0.05},
        },
        num_samples_per_param=3,
        num_random_samples=2,
    )
    samples = ps._generate_perturbations()
    assert len(samples) >= 3
    assert all(s["long_only"] is True for s in samples)
    assert all(isinstance(s["window"], int) for s in samples)

    # Ticker-level sensitivity must exclude bool from numeric_params and keep positive int as int
    ts = TickerSensitivity(
        opt,
        base_params={"window": 20, "long_only": True, "threshold": 0.5},
        numeric_perturbation=0.1,
        num_samples=6,
        parallel=False,
    )
    assert "long_only" not in ts.numeric_params
    assert "long_only" in ts.categorical_params
    t_samples = ts._generate_perturbations()
    assert all(s["long_only"] is True for s in t_samples)
    assert all(isinstance(s["window"], int) for s in t_samples)
