# trading_system/src/pipelines/optimize.py

"""Train / Validation / Locked-OOS hyperparameter optimization pipeline.

Runs walk-forward cross-validation strictly on the training period, evaluates the
winning parameter set out-of-sample on the validation period, optionally evaluates
on a locked final holdout (only when ``--evaluate-oos`` is explicitly passed), and
persists active parameters to the hierarchical ``strategy_params`` SQLite table.

Usage examples:
    # Optimize SMA & MACD globally on the training window and validate on 2024-2025:
    uv run python -m src.pipelines.optimize --strategies sma_crossover macd --scope global --max-evals 25

    # Optimize across large/mid/small cap tiers from Nifty 500 membership:
    uv run python -m src.pipelines.optimize --strategies rsi supertrend --scope market_cap --max-evals 25

    # Run all 26 Tier-1 fast strategies (skips slow GarchX/Prophet):
    uv run python -m src.pipelines.optimize --all-fast --scope global --max-evals 30
"""

import argparse
import hashlib
import importlib
import logging
import subprocess
import sys
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, Type

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, inspect, text

import src.optimizer.search_space as search_spaces
from src.collectors.universe_collector import UniverseCollector
from src.config.logging_config import configure_logging
from src.config.settings import (
    INDIA_RISK_FREE_RATE_ANNUAL,
    OOS_END,
    OOS_START,
    TRAIN_END,
    TRAIN_START,
    VAL_END,
    VAL_START,
)
from src.data import (
    PipelineRunTracker,
    PriceRepository,
    QueryExecutor,
    StrategyParamsRepository,
)
from src.data.returns import compute_buy_and_hold_returns
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.strategy_optimizer import StrategyOptimizer

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StrategySpec:
    name: str
    module_path: str
    class_name: str
    search_space_attr: str
    tier: str = "fast"

    def load(self) -> Tuple[Type, Dict[str, Any]]:
        mod = importlib.import_module(self.module_path)
        cls = getattr(mod, self.class_name)
        space = getattr(search_spaces, self.search_space_attr)
        return cls, space


# Tier-1 fast vectorized strategies (<50 ms/ticker).
# Slow statistical/ML strategies (GarchX, Prophet, PairsTrading, GARCH) are kept
# separate so full-universe Hyperopt completes in minutes rather than hours.
FAST_STRATEGY_REGISTRY: Dict[str, StrategySpec] = {
    # Momentum
    "awesome_oscillator": StrategySpec(
        "awesome_oscillator",
        "src.strategies.momentum.awesome_oscillator_strat",
        "AwesomeOscillatorStrategy",
        "awesome_oscillator_strat_search_space",
    ),
    "coppock_curve": StrategySpec(
        "coppock_curve",
        "src.strategies.momentum.coppock_curve_strat",
        "CoppockCurveStrategy",
        "coppock_curve_strat_search_space",
    ),
    "kst": StrategySpec(
        "kst",
        "src.strategies.momentum.know_sure_thing_strat",
        "KSTStrategy",
        "know_sure_thing_strat_search_space",
    ),
    "macd": StrategySpec(
        "macd",
        "src.strategies.momentum.macd_strat",
        "MACDStrategy",
        "macd_strat_search_space",
    ),
    "rvi": StrategySpec(
        "rvi",
        "src.strategies.momentum.relative_vigor_index_strat",
        "RVIStrategy",
        "relative_vigor_index_strat_search_space",
    ),
    "sma_crossover": StrategySpec(
        "sma_crossover",
        "src.strategies.momentum.sma_crossover_strat",
        "SMAStrategy",
        "sma_crossover_strat_search_space",
    ),
    "tsi": StrategySpec(
        "tsi",
        "src.strategies.momentum.true_strength_index_strat",
        "TSIStrategy",
        "true_strength_index_strat_search_space",
    ),
    # Mean Reversion
    "cci": StrategySpec(
        "cci",
        "src.strategies.mean_reversion.cci_oscillator_strat",
        "CCIStrategy",
        "cci_oscillator_strat_search_space",
    ),
    "disparity_index": StrategySpec(
        "disparity_index",
        "src.strategies.mean_reversion.disparity_index_strat",
        "DisparityIndexStrategy",
        "disparity_index_strat_search_space",
    ),
    "rsi": StrategySpec(
        "rsi",
        "src.strategies.mean_reversion.relative_strength_index_strat",
        "RSIStrategy",
        "relative_strength_index_strat_search_space",
    ),
    "stochastic": StrategySpec(
        "stochastic",
        "src.strategies.mean_reversion.stochastic_oscillator_strat",
        "StochasticStrategy",
        "stochastic_oscillator_strat_search_space",
    ),
    "williams_r": StrategySpec(
        "williams_r",
        "src.strategies.mean_reversion.williams_percent_r_strat",
        "WilliamsRStrategy",
        "williams_percent_r_strat_search_space",
    ),
    # Trend Following
    "adx": StrategySpec(
        "adx",
        "src.strategies.trend_following.adx_strat",
        "ADXStrategy",
        "adx_strat_search_space",
    ),
    "aroon": StrategySpec(
        "aroon",
        "src.strategies.trend_following.aroon_strat",
        "AroonStrategy",
        "aroon_strat_search_space",
    ),
    "choppiness_index": StrategySpec(
        "choppiness_index",
        "src.strategies.trend_following.choppiness_index",
        "ChoppinessIndexStrategy",
        "choppiness_index_strat_search_space",
    ),
    "donchian_channel": StrategySpec(
        "donchian_channel",
        "src.strategies.trend_following.donchian_channel_strat",
        "DonchianChannelStrategy",
        "donchian_channel_strat_search_space",
    ),
    "ichimoku_cloud": StrategySpec(
        "ichimoku_cloud",
        "src.strategies.trend_following.ichimoku_cloud_strat",
        "IchimokuCloudStrategy",
        "ichimoku_cloud_strat_search_space",
    ),
    "tsmom": StrategySpec(
        "tsmom",
        "src.strategies.trend_following.tsmom_strat",
        "TSMomentumStrategy",
        "tsmom_strat_search_space",
    ),
    "parabolic_sar": StrategySpec(
        "parabolic_sar",
        "src.strategies.trend_following.parabolic_sar_strat",
        "ParabolicSARStrategy",
        "parabolic_sar_strat_search_space",
    ),
    # Breakout
    "cup_and_handle": StrategySpec(
        "cup_and_handle",
        "src.strategies.breakout.cup_and_handle_strat",
        "CupAndHandleStrategy",
        "cup_and_handle_strat_search_space",
    ),
    "triangle_breakout": StrategySpec(
        "triangle_breakout",
        "src.strategies.breakout.triangle_breakout_strat",
        "TriangleBreakout",
        "triangle_breakout_strat_search_space",
    ),
    "volume_breakout": StrategySpec(
        "volume_breakout",
        "src.strategies.breakout.volume_breakout_strat",
        "VolumeBreakoutStrategy",
        "volume_breakout_strat_search_space",
    ),
    # Volatility (fast non-GARCH)
    "atr_trailing_stops": StrategySpec(
        "atr_trailing_stops",
        "src.strategies.volatility.atr_trailing_stops_strat",
        "ATRTrailingStops",
        "atr_trailing_stops_strat_search_space",
    ),
    "bollinger_bands": StrategySpec(
        "bollinger_bands",
        "src.strategies.volatility.bollinger_bands_strat",
        "BollingerBandsStrategy",
        "bollinger_bands_strat_search_space",
    ),
    "keltner_channel": StrategySpec(
        "keltner_channel",
        "src.strategies.volatility.keltner_channel_strat",
        "KeltnerChannelStrategy",
        "keltner_channel_strat_search_space",
    ),
    "supertrend": StrategySpec(
        "supertrend",
        "src.strategies.volatility.supertrend_strat",
        "SupertrendStrategy",
        "supertrend_strat_search_space",
    ),
    "volatility_breakout": StrategySpec(
        "volatility_breakout",
        "src.strategies.volatility.volatility_breakout_strat",
        "VolatilityBreakout",
        "volatility_breakout_strat_search_space",
    ),
    "volatility_squeeze": StrategySpec(
        "volatility_squeeze",
        "src.strategies.volatility.volatility_squeeze_strat",
        "VolatilitySqueezeStrategy",
        "volatility_squeeze_strat_search_space",
    ),
}


def _lookup_db_tickers_for_universe(conn, universe_tickers: List[str]) -> List[str]:
    """Look up DB tickers via indexed chunked IN query for universe candidates (#84)."""
    candidates = set()
    for ticker in universe_tickers:
        ticker_str = str(ticker)
        candidates.add(ticker_str)
        base = ticker_str.rsplit(".", 1)[0]
        candidates.add(f"{base}.NS")
        candidates.add(f"{base}.BO")

    ordered = sorted(candidates)
    found = set()
    for start in range(0, len(ordered), 900):
        chunk = ordered[start : start + 900]
        query = text(
            "SELECT DISTINCT ticker FROM daily_prices WHERE ticker IN :tickers"
        ).bindparams(bindparam("tickers", expanding=True))
        rows = conn.execute(query, {"tickers": chunk}).fetchall()
        found.update(str(r[0]) for r in rows)
    return sorted(found)


def resolve_scope_tickers(
    db_engine,
    scope_type: str,
    scope_value: str,
    max_tickers: Optional[int] = None,
) -> List[str]:
    """Resolve DB-available tickers for ``(scope_type, scope_value)``.

    Matches exact tickers in ``daily_prices`` first, and falls back to matching
    on base symbol (e.g., ``RELIANCE.NS`` -> ``RELIANCE.BO``) so Nifty 500 cap
    tiers work seamlessly even on mixed BSE/NSE historical tables.
    """
    if scope_type == "ticker":
        with db_engine.connect() as conn:
            if not inspect(conn).has_table("daily_prices"):
                return []
            row = conn.execute(
                text("SELECT 1 FROM daily_prices WHERE ticker = :ticker LIMIT 1"),
                {"ticker": scope_value},
            ).fetchone()
        selected = [scope_value] if row is not None else []
        if max_tickers is not None and max_tickers > 0:
            selected = selected[:max_tickers]
        return selected

    if scope_type == "global":
        uc = UniverseCollector(db_engine)
        universe_tickers = uc.get_latest_tickers()
    elif scope_type in {"market_cap", "sector"}:
        uc = UniverseCollector(db_engine)
        universe_tickers = (
            uc.get_latest_tickers(market_cap_tier=scope_value)
            if scope_type == "market_cap"
            else uc.get_latest_tickers(industry=scope_value)
        )
    else:
        raise ValueError(f"Unsupported scope_type for ticker resolution: {scope_type}")

    with db_engine.connect() as conn:
        if not inspect(conn).has_table("daily_prices"):
            return []
        if universe_tickers:
            db_tickers = _lookup_db_tickers_for_universe(conn, universe_tickers)
        elif scope_type == "global":
            db_tickers = [
                r[0]
                for r in conn.execute(
                    text("SELECT DISTINCT ticker FROM daily_prices ORDER BY ticker")
                ).fetchall()
            ]
        else:
            return []

    if not db_tickers:
        return []

    db_set = set(db_tickers)
    base_to_db: Dict[str, str] = {}
    for tk in db_tickers:
        base = tk.rsplit(".", 1)[0]
        # Prefer .NS if both exist
        if base not in base_to_db or tk.endswith(".NS"):
            base_to_db[base] = tk

    if scope_type == "global":
        if universe_tickers:
            matched = []
            seen = set()
            for ut in universe_tickers:
                resolved = ut if ut in db_set else base_to_db.get(ut.rsplit(".", 1)[0])
                if resolved and resolved not in seen:
                    matched.append(resolved)
                    seen.add(resolved)
            selected = sorted(matched)
        else:
            selected = sorted(base_to_db.values())
    else:
        matched = []
        seen = set()
        for ut in universe_tickers:
            resolved = ut if ut in db_set else base_to_db.get(ut.rsplit(".", 1)[0])
            if resolved and resolved not in seen:
                matched.append(resolved)
                seen.add(resolved)
        selected = matched

    if max_tickers is not None and max_tickers > 0:
        selected = selected[:max_tickers]
    return selected


def get_data_snapshot(db_engine) -> Dict[str, Any]:
    """Return a real provenance snapshot of ``daily_prices`` used for optimization (#58)."""
    snapshot: Dict[str, Any] = {
        "data_as_of": None,
        "row_count": 0,
        "ticker_count": 0,
        "fingerprint": None,
    }
    if db_engine is None:
        return snapshot
    with db_engine.connect() as conn:
        if not inspect(conn).has_table("daily_prices"):
            return snapshot
        row = conn.execute(
            text(
                "SELECT MAX(date), COUNT(*), COUNT(DISTINCT ticker) FROM daily_prices"
            )
        ).fetchone()
        if row is None or row[1] is None or int(row[1]) == 0:
            return snapshot

        max_date_raw, row_count, ticker_count = row
        data_as_of = None
        if max_date_raw is not None:
            try:
                data_as_of = pd.to_datetime(max_date_raw).strftime("%Y-%m-%d")
            except Exception:
                data_as_of = str(max_date_raw)[:10]

        digest = hashlib.sha256()
        grouped = conn.execute(
            text(
                "SELECT ticker, MAX(date), COUNT(*) FROM daily_prices "
                "GROUP BY ticker ORDER BY ticker"
            )
        ).fetchall()
        for tk, tk_max_date, tk_row_count in grouped:
            digest.update(f"{tk}|{tk_max_date}|{tk_row_count}\n".encode("utf-8"))

        snapshot.update(
            {
                "data_as_of": data_as_of,
                "row_count": int(row_count),
                "ticker_count": int(ticker_count),
                "fingerprint": digest.hexdigest()[:16],
            }
        )
    return snapshot


def _compute_equal_weight_benchmark_returns(
    price_repo: PriceRepository,
    tickers: List[str],
    start_date: str,
    end_date: str,
) -> Optional[pd.Series]:
    """Return daily equal-weight buy-and-hold returns over the requested window."""
    if not tickers:
        return None
    try:
        prices = price_repo.get_historical_prices(
            tickers, from_date=start_date, to_date=end_date
        )
    except Exception as e:
        logger.warning(f"Failed to compute benchmark over {start_date}..{end_date}: {e}")
        return None
    if prices.empty or "close" not in prices.columns:
        return None

    if isinstance(prices.index, pd.MultiIndex):
        close_wide = prices["close"].unstack(level=0).sort_index()
    else:
        close_wide = prices[["close"]].sort_index()

    daily_rets = compute_buy_and_hold_returns(close_wide)
    if daily_rets.empty:
        return None
    return daily_rets


def compute_equal_weight_benchmark(
    price_repo: PriceRepository,
    tickers: List[str],
    start_date: str,
    end_date: str,
) -> Optional[Dict[str, float]]:
    """Compute equal-weight buy-and-hold benchmark metrics over [start_date, end_date].

    Comparing strategy validation/OOS metrics against an equal-weight buy-and-hold
    of the exact same ticker universe isolates true strategy alpha from bull-market
    beta and survivor-universe drift.
    """
    daily_rets = _compute_equal_weight_benchmark_returns(
        price_repo, tickers, start_date, end_date
    )
    if daily_rets is None or daily_rets.empty:
        return None

    return PerformanceEvaluator._calculate_metrics_from_returns(daily_rets)


def _compute_information_ratio(
    strategy_returns: Optional[pd.Series],
    benchmark_returns: Optional[pd.Series],
) -> Optional[float]:
    """Compute annualized information ratio from aligned daily ``r_strat - r_bnh``."""
    if strategy_returns is None or benchmark_returns is None:
        return None
    aligned = pd.concat(
        [strategy_returns.rename("strat"), benchmark_returns.rename("bnh")], axis=1
    ).dropna()
    if len(aligned) < 2:
        return None
    active_returns = aligned["strat"] - aligned["bnh"]
    tracking_error = float(active_returns.std())
    if not np.isfinite(tracking_error) or tracking_error <= 1e-12:
        return 0.0
    return float(active_returns.mean() / tracking_error * np.sqrt(252.0))


def _compute_excess_metrics(
    strategy_metrics: Optional[Dict[str, float]],
    benchmark_metrics: Optional[Dict[str, float]],
    *,
    strategy_returns: Optional[pd.Series] = None,
    benchmark_returns: Optional[pd.Series] = None,
) -> Dict[str, Optional[float]]:
    """Compute strategy minus equal-weight buy-and-hold excess return/ratio deltas."""
    if not strategy_metrics or not benchmark_metrics:
        return {}
    return {
        "excess_cumulative_return": float(
            strategy_metrics.get("cumulative_return", 0.0)
            - benchmark_metrics.get("cumulative_return", 0.0)
        ),
        "excess_annualized_return": float(
            strategy_metrics.get("annualized_return", 0.0)
            - benchmark_metrics.get("annualized_return", 0.0)
        ),
        "excess_sharpe_ratio": float(
            strategy_metrics.get("sharpe_ratio", 0.0)
            - benchmark_metrics.get("sharpe_ratio", 0.0)
        ),
        "excess_composite_risk_adjusted": float(
            strategy_metrics.get("composite_risk_adjusted", 0.0)
            - benchmark_metrics.get("composite_risk_adjusted", 0.0)
        ),
        "information_ratio": _compute_information_ratio(
            strategy_returns, benchmark_returns
        ),
    }


def _get_current_code_sha() -> Optional[str]:
    """Return short git HEAD SHA for parameter provenance tracking (#58)."""
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2,
        ).strip()
        return out or None
    except Exception:
        return None


def optimize_strategy_for_scope(
    *,
    strategy_name: str,
    strategy_class: Type,
    search_space: Dict[str, Any],
    db_config: DatabaseConfig,
    tickers: List[str],
    scope_type: str,
    scope_value: str,
    train_start: str = TRAIN_START,
    train_end: str = TRAIN_END,
    val_start: str = VAL_START,
    val_end: str = VAL_END,
    oos_start: Optional[str] = None,
    oos_end: Optional[str] = None,
    optimization_metric: str = "composite_risk_adjusted",
    cv_folds: int = 4,
    max_evals: int = 30,
    min_trades: int = 10,
    min_val_active_days: int = 60,
    min_val_trades: int = 20,
    n_jobs: int = 1,
    seed: int = 42,
    save_to_db: bool = True,
    require_positive_excess: bool = True,
    run_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Run Train CV -> Validation -> optional locked OOS and persist optimal params."""
    if not tickers:
        raise ValueError(f"No tickers available for scope ({scope_type}, {scope_value})")

    with StrategyOptimizer(
        strategy_class=strategy_class,
        db_config=db_config,
        search_space=search_space,
        tickers=tickers,
        start_date=train_start,
        end_date=train_end,
        cv_folds=cv_folds,
        optimization_metric=optimization_metric,
        min_trades=min_trades,
        max_evals=max_evals,
        run_name=f"Opt_{strategy_name}_{scope_type}_{scope_value}",
        scope_tag=f"{scope_type}_{scope_value}",
        n_jobs=n_jobs,
        seed=seed,
    ) as optimizer:
        best_params, train_report, param_history = optimizer.run_optimization()
        if not best_params:
            logger.warning(f"Optimization yielded no parameters for {strategy_name}")
            return {"strategy_name": strategy_name, "status": "failed"}

        n_trials_actual = int(len(param_history)) if not param_history.empty else int(max_evals)
        trial_sr_std: Optional[float] = None
        if not param_history.empty and "portfolio_sharpe_ratio" in param_history.columns:
            sr_vals = pd.to_numeric(param_history["portfolio_sharpe_ratio"], errors="coerce").dropna()
            if len(sr_vals) >= 2:
                # deflated_sharpe_ratio expects daily-unit Sharpe dispersion (#69)
                std_val = float(sr_vals.std(ddof=1) / np.sqrt(252.0))
                if np.isfinite(std_val) and std_val > 1e-9:
                    trial_sr_std = std_val

        train_score = (
            float(train_report[optimization_metric].iloc[0])
            if not train_report.empty and optimization_metric in train_report.columns
            else None
        )

        # Out-of-sample validation (Hyperopt never saw this date range)
        val_metrics, val_strategy_returns = optimizer.evaluate_period_with_returns(
            best_params, val_start, val_end
        )
        val_score = (
            float(val_metrics.get(optimization_metric, 0.0)) if val_metrics else None
        )

        # Equal-weight Buy-and-Hold benchmark over exact same tickers & dates
        price_repo, _, _ = optimizer._get_repos()
        val_benchmark_returns = None
        val_benchmark = None
        if price_repo is not None:
            val_benchmark_returns = _compute_equal_weight_benchmark_returns(
                price_repo, tickers, val_start, val_end
            )
            if val_benchmark_returns is not None and not val_benchmark_returns.empty:
                val_benchmark = PerformanceEvaluator._calculate_metrics_from_returns(
                    val_benchmark_returns
                )
        val_excess = _compute_excess_metrics(
            val_metrics,
            val_benchmark,
            strategy_returns=val_strategy_returns,
            benchmark_returns=val_benchmark_returns,
        )

        # Optional locked holdout evaluation
        oos_metrics = None
        oos_score = None
        oos_benchmark = None
        oos_benchmark_returns = None
        oos_excess: Dict[str, float] = {}
        if oos_start and oos_end:
            oos_metrics, oos_strategy_returns = optimizer.evaluate_period_with_returns(
                best_params, oos_start, oos_end
            )
            oos_score = (
                float(oos_metrics.get(optimization_metric, 0.0)) if oos_metrics else None
            )
            if price_repo is not None:
                oos_benchmark_returns = _compute_equal_weight_benchmark_returns(
                    price_repo, tickers, oos_start, oos_end
                )
                if oos_benchmark_returns is not None and not oos_benchmark_returns.empty:
                    oos_benchmark = PerformanceEvaluator._calculate_metrics_from_returns(
                        oos_benchmark_returns
                    )
                oos_excess = _compute_excess_metrics(
                    oos_metrics,
                    oos_benchmark,
                    strategy_returns=oos_strategy_returns,
                    benchmark_returns=oos_benchmark_returns,
                )

    val_excess_comp = val_excess.get("excess_composite_risk_adjusted")
    # Activation gate (#57 + Calmar cash-Rf guard): never activate failed/NULL
    # validations, and when require_positive_excess=True require beating B&H on
    # excess composite, positive Sharpe & annualized return > Rf, plus minimum
    # validation active days and trade counts to block cash-hiding artifacts.
    has_valid_val = bool(val_metrics) and val_score is not None and np.isfinite(val_score)
    if not has_valid_val:
        is_active_row = False
    elif require_positive_excess:
        val_sharpe = float((val_metrics or {}).get("sharpe_ratio", 0.0))
        val_ann = float((val_metrics or {}).get("annualized_return", 0.0))
        val_active_days = float((val_metrics or {}).get("active_days", 0.0))
        val_num_trades = float((val_metrics or {}).get("num_trades", 0.0))
        is_active_row = bool(
            val_excess_comp is not None
            and np.isfinite(val_excess_comp)
            and val_score > 0.0
            and val_excess_comp > 0.0
            and np.isfinite(val_sharpe)
            and val_sharpe > 0.0
            and np.isfinite(val_ann)
            and val_ann > INDIA_RISK_FREE_RATE_ANNUAL
            and val_active_days >= max(0, int(min_val_active_days))
            and val_num_trades >= max(0, int(min_val_trades))
        )
    else:
        is_active_row = bool(val_score > 0.0) if val_score is not None else False

    code_sha = _get_current_code_sha()
    data_snapshot = {
        "data_as_of": None,
        "row_count": 0,
        "ticker_count": 0,
        "fingerprint": None,
    }
    try:
        snapshot_engine = create_db_engine(db_config)
        try:
            data_snapshot = get_data_snapshot(snapshot_engine)
        finally:
            snapshot_engine.dispose()
    except Exception as e:
        logger.warning(f"Failed to compute daily_prices snapshot for provenance: {e}")

    summary = {
        "strategy_name": strategy_name,
        "scope_type": scope_type,
        "scope_value": scope_value,
        "num_tickers": len(tickers),
        "best_params": best_params,
        "train_score": train_score,
        "val_score": val_score,
        "val_excess_ann_return": val_excess.get("excess_annualized_return"),
        "val_excess_composite": val_excess_comp,
        "oos_score": oos_score,
        "oos_excess_ann_return": oos_excess.get("excess_annualized_return"),
        "is_active": is_active_row,
        "code_sha": code_sha,
        "run_id": run_id,
        "data_as_of": data_snapshot.get("data_as_of"),
        "n_trials": n_trials_actual,
        "trial_sr_std": trial_sr_std,
        "metrics": {
            "train": train_report.iloc[0].to_dict() if not train_report.empty else {},
            "validation": val_metrics or {},
            "validation_benchmark": val_benchmark or {},
            "validation_excess": val_excess,
            "oos": oos_metrics or {},
            "oos_benchmark": oos_benchmark or {},
            "oos_excess": oos_excess,
            "data_snapshot": data_snapshot,
        },
        "status": "ok",
    }

    if save_to_db:
        engine = create_db_engine(db_config)
        try:
            repo = StrategyParamsRepository(engine)
            repo.save_params(
                strategy_name=strategy_name,
                scope_type=scope_type,
                scope_value=scope_value,
                params=best_params,
                train_start=train_start,
                train_end=train_end,
                val_start=val_start,
                val_end=val_end,
                train_score=train_score,
                val_score=val_score,
                val_excess_composite=val_excess_comp,
                oos_score=oos_score,
                metrics=summary["metrics"],
                code_sha=code_sha,
                run_id=run_id,
                data_as_of=data_snapshot.get("data_as_of"),
                seed=seed,
                max_evals=max_evals,
                n_trials=n_trials_actual,
                trial_sr_std=trial_sr_std,
                is_active=is_active_row,
            )
        finally:
            engine.dispose()

    logger.info(
        f"[{strategy_name} | {scope_type}:{scope_value}] "
        f"train={train_score} val={val_score} oos={oos_score}"
    )
    return summary


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Optimize trading strategies with strict Train/Validation/OOS splits."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--strategies",
        nargs="+",
        choices=sorted(FAST_STRATEGY_REGISTRY.keys()),
        help="One or more registered fast strategies to optimize.",
    )
    group.add_argument(
        "--all-fast",
        action="store_true",
        help="Optimize all registered Tier-1 fast strategies.",
    )
    parser.add_argument(
        "--scope",
        choices=["global", "market_cap"],
        default="global",
        help="Granularity: global (all tickers) or market_cap (large/mid/small tiers).",
    )
    parser.add_argument("--train-start", default="2016-01-01")
    parser.add_argument("--train-end", default="2023-12-31")
    parser.add_argument("--val-start", default="2024-01-01")
    parser.add_argument("--val-end", default="2025-06-30")
    parser.add_argument("--oos-start", default="2025-07-01")
    parser.add_argument("--oos-end", default=OOS_END)
    parser.add_argument(
        "--evaluate-oos",
        action="store_true",
        help="Unlock and evaluate the final OOS holdout window (use only after validation selection).",
    )
    parser.add_argument("--metric", default="composite_risk_adjusted")
    parser.add_argument("--cv-folds", type=int, default=4)
    parser.add_argument("--max-evals", type=int, default=30)
    parser.add_argument("--min-trades", type=int, default=10)
    parser.add_argument("--n-jobs", type=int, default=1)
    parser.add_argument("--max-tickers", type=int, default=None)
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> pd.DataFrame:
    configure_logging()
    args = _parse_args(argv)
    db_config = DatabaseConfig.default()

    strategy_names = (
        sorted(FAST_STRATEGY_REGISTRY.keys()) if args.all_fast else args.strategies
    )
    scopes = (
        [("global", "*")]
        if args.scope == "global"
        else [
            ("market_cap", "large_cap"),
            ("market_cap", "mid_cap"),
            ("market_cap", "small_cap"),
        ]
    )

    run_engine = create_db_engine(db_config)
    try:
        data_snapshot = get_data_snapshot(run_engine)
        with PipelineRunTracker(
            run_engine,
            "optimize",
            code_sha=_get_current_code_sha(),
            data_as_of=data_snapshot.get("data_as_of"),
        ) as run:
            scope_tickers = {
                (st, sv): resolve_scope_tickers(
                    run_engine, st, sv, max_tickers=args.max_tickers
                )
                for st, sv in scopes
            }

            rows = []
            for strat_name in strategy_names:
                spec = FAST_STRATEGY_REGISTRY[strat_name]
                cls, space = spec.load()
                for scope_type, scope_value in scopes:
                    tickers = scope_tickers[(scope_type, scope_value)]
                    if not tickers:
                        logger.warning(
                            f"Skipping {strat_name} for {scope_type}:{scope_value} (0 tickers)"
                        )
                        continue
                    res = optimize_strategy_for_scope(
                        strategy_name=strat_name,
                        strategy_class=cls,
                        search_space=space,
                        db_config=db_config,
                        tickers=tickers,
                        scope_type=scope_type,
                        scope_value=scope_value,
                        train_start=args.train_start,
                        train_end=args.train_end,
                        val_start=args.val_start,
                        val_end=args.val_end,
                        oos_start=args.oos_start if args.evaluate_oos else None,
                        oos_end=args.oos_end if args.evaluate_oos else None,
                        optimization_metric=args.metric,
                        cv_folds=args.cv_folds,
                        max_evals=args.max_evals,
                        min_trades=args.min_trades,
                        n_jobs=args.n_jobs,
                        run_id=run.run_id,
                    )
                    rows.append(
                        {
                            "strategy": strat_name,
                            "scope": f"{scope_type}:{scope_value}",
                            "tickers": len(tickers),
                            "train_score": res.get("train_score"),
                            "val_score": res.get("val_score"),
                            "val_excess_ann": res.get("val_excess_ann_return"),
                            "oos_score": res.get("oos_score"),
                            "status": res.get("status"),
                        }
                    )

            summary_df = pd.DataFrame(rows)
            if not summary_df.empty:
                logger.info("\n" + summary_df.to_string(index=False))
            run.summary.update(
                {
                    "strategies": list(strategy_names),
                    "scopes": [f"{st}:{sv}" for st, sv in scopes],
                    "completed_rows": len(rows),
                    "results": rows,
                }
            )
            return summary_df
    finally:
        run_engine.dispose()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("Optimization pipeline failed")
        sys.exit(1)
