"""Offline tests for composite objective, min_trades guard, and Train/Val/OOS pipeline."""

import mlflow
import numpy as np
import pandas as pd
from hyperopt import hp
from sqlalchemy import text

from src.data import StrategyParamsRepository
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.strategy_optimizer import DEFAULT_NO_TRADE_LOSS, StrategyOptimizer
from src.pipelines.optimize import (
    FAST_STRATEGY_REGISTRY,
    optimize_strategy_for_scope,
    resolve_scope_tickers,
)
from src.strategies.base_strat import BaseStrategy


def test_composite_risk_adjusted_avoids_win_rate_scale_distortion():
    # High-quality trend strategy (lower win_rate, strong Sortino & Calmar)
    trend = {
        "sharpe_ratio": 2.0,
        "sortino_ratio": 3.0,
        "calmar_ratio": 2.5,
        "omega_ratio": 2.2,
        "win_rate": 0.40,
        "recovery_factor": 4.0,
    }
    # Noisy low-edge strategy (higher win_rate, weak Sortino & Calmar)
    noisy = {
        "sharpe_ratio": 0.6,
        "sortino_ratio": 0.8,
        "calmar_ratio": 0.5,
        "omega_ratio": 1.1,
        "win_rate": 0.65,
        "recovery_factor": 0.7,
    }

    assert PerformanceEvaluator.composite_risk_adjusted(trend) > (
        PerformanceEvaluator.composite_risk_adjusted(noisy)
    )
    # Clipping prevents extreme single-trade outliers from dominating
    extreme = {"sortino_ratio": 500.0, "calmar_ratio": 500.0}
    assert PerformanceEvaluator.composite_risk_adjusted(extreme) == 5.0


class _TradingStrategy(BaseStrategy):
    """Deterministic fake strategy emitting periodic entries/exits for offline tests."""

    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        tickers = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.date_range(start_date or "2024-01-01", end_date or "2024-03-31", freq="D")
        step = int(self.params.get("step", 5))
        frames = []
        for t in tickers:
            closes = 100.0 * np.cumprod(1.0 + np.where(np.arange(len(dates)) % 3 == 0, -0.004, 0.008))
            positions = ((np.arange(len(dates)) // step) % 2).astype(int)
            frames.append(
                pd.DataFrame(
                    {
                        "ticker": t,
                        "date": dates,
                        "close": closes,
                        "signal": positions,
                        "position": positions,
                    }
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def test_optimizer_enforces_min_trades_and_evaluates_untouched_period(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'mlflow.db'}")

    with StrategyOptimizer(
        strategy_class=_TradingStrategy,
        db_config=None,
        search_space={"step": hp.choice("step", [5])},
        tickers=["AAA.NS"],
        start_date="2024-01-01",
        end_date="2024-03-31",
        cv_folds=1,
        max_evals=1,
        min_trades=100,  # Higher than actual entries -> must reject as no effective trade
        n_jobs=1,
    ) as opt:
        with mlflow.start_run(run_name="min_trades_test"):
            res = opt._objective_function({"step": 5})
        assert res["loss"] == DEFAULT_NO_TRADE_LOSS

        # Untouched validation period evaluation works cleanly
        val_metrics = opt.evaluate_period({"step": 5}, "2024-04-01", "2024-06-30")
        assert val_metrics is not None
        assert val_metrics["num_trades"] >= 5
        assert "composite_risk_adjusted" in val_metrics


def test_fast_strategy_registry_entries_all_load_cleanly():
    assert len(FAST_STRATEGY_REGISTRY) == 27
    for name, spec in FAST_STRATEGY_REGISTRY.items():
        cls, space = spec.load()
        assert issubclass(cls, BaseStrategy), f"{name} is not a BaseStrategy"
        assert isinstance(space, dict) and len(space) > 0


def test_optimize_strategy_for_scope_persists_train_val_oos_to_sqlite(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'mlflow.db'}")
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'opt.db'}")

    # Seed daily_prices so resolve_scope_tickers and equal-weight benchmark work end-to-end
    engine = create_db_engine(db_config)
    try:
        dates = pd.bdate_range("2024-01-01", "2024-12-31")
        price_rows = pd.DataFrame(
            {
                "date": dates.strftime("%Y-%m-%d"),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": np.linspace(100.0, 120.0, len(dates)),
                "volume": 10000,
                "ticker": "AAA.NS",
                "data_source": "yfinance",
            }
        )
        with engine.begin() as conn:
            price_rows.to_sql("daily_prices", conn, index=False)
        assert resolve_scope_tickers(engine, "global", "*") == ["AAA.NS"]
    finally:
        engine.dispose()

    summary = optimize_strategy_for_scope(
        strategy_name="fake_strat",
        strategy_class=_TradingStrategy,
        search_space={"step": hp.choice("step", [4])},
        db_config=db_config,
        tickers=["AAA.NS"],
        scope_type="global",
        scope_value="*",
        train_start="2023-01-01",
        train_end="2023-12-31",
        val_start="2024-01-01",
        val_end="2024-06-30",
        oos_start="2024-07-01",
        oos_end="2024-12-31",
        cv_folds=2,
        max_evals=1,
        min_trades=2,
        n_jobs=1,
        save_to_db=True,
    )

    assert summary["status"] == "ok"
    assert summary["best_params"] == {"step": 4}
    assert summary["train_score"] is not None
    assert summary["val_score"] is not None
    assert summary["oos_score"] is not None

    engine = create_db_engine(db_config)
    try:
        repo = StrategyParamsRepository(engine)
        assert repo.resolve_params("fake_strat") == {"step": 4}
        active = repo.list_active_params("fake_strat")
        assert len(active) == 1
        assert active["oos_score"].iloc[0] is not None
    finally:
        engine.dispose()


def test_resolve_scope_tickers_prefers_nse_and_deduplicates_global(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'dedup.db'}")
    engine = create_db_engine(db_config)
    try:
        rows = pd.DataFrame(
            {
                "date": ["2024-01-02"] * 4,
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
                "volume": 1000,
                "ticker": ["RELIANCE.BO", "RELIANCE.NS", "TCS.BO", "INFY.NS"],
                "data_source": "yfinance",
            }
        )
        with engine.begin() as conn:
            rows.to_sql("daily_prices", conn, index=False)

        # Without universe_membership: deduplicates RELIANCE.BO/NS preferring .NS
        assert resolve_scope_tickers(engine, "global", "*") == [
            "INFY.NS",
            "RELIANCE.NS",
            "TCS.BO",
        ]

        # With universe_membership: restricts global scope to active universe (preferring .NS)
        uni = pd.DataFrame(
            {
                "as_of_date": ["2026-12-25", "2026-12-25"],
                "ticker": ["RELIANCE.NS", "TCS.NS"],
                "symbol": ["RELIANCE", "TCS"],
                "company_name": ["Reliance", "TCS"],
                "industry": ["Energy", "IT"],
                "isin": ["INE002A01018", "INE467B01029"],
                "index_name": ["NIFTY 100", "NIFTY 100"],
                "market_cap_tier": ["large_cap", "large_cap"],
            }
        )
        with engine.begin() as conn:
            uni.to_sql("universe_membership", conn, if_exists="append", index=False)

        assert resolve_scope_tickers(engine, "global", "*") == [
            "RELIANCE.NS",
            "TCS.BO",
        ]
    finally:
        engine.dispose()
