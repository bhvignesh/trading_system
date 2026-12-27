# trading_system/src/pipelines/validate_significance.py

"""Statistical significance audit across validated strategy_params entries.

Replays each active ``(strategy_name, scope_type, scope_value)`` parameter set on
the untouched Validation window (``2024-01-01 .. 2025-06-30`` by default — never
touching the locked OOS holdout unless explicitly requested), compares against the
exact same scope's equal-weight Buy-and-Hold benchmark, and runs:
  1. Newey-West (HAC) Jensen's alpha test (``r_strat = alpha + beta * r_bnh + eps``)
  2. Deflated Sharpe Ratio (DSR, Bailey & Lopez de Prado 2014) for ``n_trials``
  3. Exact all-shifts circular time-shift permutation test (entry/exit timing)
  4. Circular block bootstrap test on daily excess returns
  5. Benjamini-Hochberg FDR & Holm-Bonferroni corrections across all tested rows

Usage:
    uv run python -m src.pipelines.validate_significance --scope-type market_cap --n-trials 30
"""

import argparse
import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from src.config.logging_config import configure_logging
from src.config.settings import DEFAULT_ARTIFACTS_DIR, VAL_END, VAL_START
from src.data import (
    FundamentalsRepository,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    StrategyParamsRepository,
    TTLCache,
)
from src.data.returns import compute_buy_and_hold_returns
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.hypothesis_testing import (
    benjamini_hochberg_fdr,
    block_bootstrap_excess_test,
    build_portfolio_weights_and_returns,
    circular_shift_timing_test,
    classify_significance,
    deflated_sharpe_ratio,
    holm_bonferroni,
    newey_west_alpha_test,
)
from src.optimizer.strategy_factory import instantiate_strategy
from src.pipelines.optimize import FAST_STRATEGY_REGISTRY, resolve_scope_tickers

logger = logging.getLogger(__name__)


def _extract_signals_dict(raw_df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Convert MultiIndex (ticker, date) strategy output to Dict[ticker, DataFrame]."""
    if raw_df is None or raw_df.empty:
        return {}
    if isinstance(raw_df.index, pd.MultiIndex):
        out: Dict[str, pd.DataFrame] = {}
        for tk, grp in raw_df.groupby(level=0):
            sub = grp.droplevel(0).sort_index()
            if not sub.empty:
                out[str(tk)] = sub
        return out
    return {"SINGLE": raw_df.sort_index()}


def _compute_benchmark_daily_returns(
    price_repo: PriceRepository,
    tickers: List[str],
    start_date: str,
    end_date: str,
) -> pd.Series:
    prices = price_repo.get_historical_prices(tickers, from_date=start_date, to_date=end_date)
    if prices.empty or "close" not in prices.columns:
        return pd.Series(dtype=float)
    if isinstance(prices.index, pd.MultiIndex):
        close_wide = prices["close"].unstack(level=0).sort_index()
    else:
        close_wide = prices[["close"]].sort_index()
    return compute_buy_and_hold_returns(close_wide)


def run_significance_audit(
    *,
    db_config: DatabaseConfig,
    scope_type_filter: Optional[str] = "market_cap",
    strategies_filter: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    n_trials: int = 30,
    block_size: int = 5,
    n_bootstrap: int = 2000,
) -> pd.DataFrame:
    """Replay active strategy_params on validation window and test statistical significance."""
    engine = create_db_engine(db_config)
    try:
        params_repo = StrategyParamsRepository(engine)
        active = params_repo.list_active_params()
        if active.empty:
            logger.warning("No active rows found in strategy_params.")
            return pd.DataFrame()

        if scope_type_filter:
            active = active[active["scope_type"] == scope_type_filter]
        if strategies_filter:
            active = active[active["strategy_name"].isin(strategies_filter)]
        active = active[active["strategy_name"].isin(FAST_STRATEGY_REGISTRY)]
        if active.empty:
            logger.warning("No matching active strategy_params rows to audit.")
            return pd.DataFrame()

        cache = TTLCache(ttl_seconds=3600)
        executor = QueryExecutor(engine)
        price_repo = PriceRepository(executor, cache=cache)
        fundamentals_repo = FundamentalsRepository(executor, cache=cache)
        signal_repo = SignalRepository(executor)

        # Cache scope tickers & benchmark return series so each tier is loaded once
        scope_tickers_cache: Dict[tuple, List[str]] = {}
        benchmark_cache: Dict[tuple, pd.Series] = {}

        rows: List[Dict[str, Any]] = []
        for _, rec in active.iterrows():
            s_name = str(rec["strategy_name"])
            sc_type = str(rec["scope_type"])
            sc_val = str(rec["scope_value"])
            ev_start = start_date or str(rec["val_start"] or VAL_START)
            ev_end = end_date or str(rec["val_end"] or VAL_END)
            params = json.loads(rec["params_json"])

            scope_key = (sc_type, sc_val)
            if scope_key not in scope_tickers_cache:
                scope_tickers_cache[scope_key] = resolve_scope_tickers(engine, sc_type, sc_val)
            tickers = scope_tickers_cache[scope_key]
            if not tickers:
                continue

            bnh_key = (sc_type, sc_val, ev_start, ev_end)
            if bnh_key not in benchmark_cache:
                benchmark_cache[bnh_key] = _compute_benchmark_daily_returns(
                    price_repo, tickers, ev_start, ev_end
                )
            bnh_rets = benchmark_cache[bnh_key]
            if bnh_rets.empty:
                continue

            cls, _ = FAST_STRATEGY_REGISTRY[s_name].load()
            try:
                strat = instantiate_strategy(
                    cls,
                    params,
                    db_config=db_config,
                    price_repo=price_repo,
                    fundamentals_repo=fundamentals_repo,
                    signal_repo=signal_repo,
                )
                raw = strat.generate_signals(
                    ticker=tickers, start_date=ev_start, end_date=ev_end
                )
                signals_dict = _extract_signals_dict(raw)
                weights_df, returns_df, port_rets = build_portfolio_weights_and_returns(
                    signals_dict
                )
            except Exception as e:
                logger.error(f"Replay failed for {s_name} [{sc_type}:{sc_val}]: {e}")
                continue

            if port_rets.empty:
                continue

            hac = newey_west_alpha_test(port_rets, bnh_rets)
            # Use stored Hyperopt trial count & daily-unit Sharpe dispersion when present (#69)
            rec_trials = rec.get("n_trials") or rec.get("max_evals")
            row_n_trials = (
                int(rec_trials)
                if pd.notna(rec_trials) and int(rec_trials) > 0
                else int(n_trials)
            )
            family_trials = max(row_n_trials, int(len(active)) * row_n_trials)
            rec_sr_std = rec.get("trial_sr_std")
            eff_sr_std = (
                float(rec_sr_std)
                if pd.notna(rec_sr_std) and float(rec_sr_std) > 1e-9
                else None
            )
            dsr_res = deflated_sharpe_ratio(
                port_rets, n_trials=family_trials, trial_sr_std=eff_sr_std
            )
            timing = circular_shift_timing_test(weights_df, returns_df, metric="sharpe")
            boot = block_bootstrap_excess_test(
                port_rets,
                bnh_rets,
                block_size=block_size,
                n_bootstrap=n_bootstrap,
            )

            rows.append(
                {
                    "strategy": s_name,
                    "scope": f"{sc_type}:{sc_val}",
                    "val_score": float(rec["val_score"]) if pd.notna(rec["val_score"]) else None,
                    "sharpe_ann": dsr_res["sharpe_ann"],
                    "alpha_ann": hac["alpha_ann"],
                    "beta": hac["beta"],
                    "t_alpha_hac": hac["t_alpha_hac"],
                    "p_alpha_hac": hac["p_alpha_hac"],
                    "dsr": dsr_res["dsr"],
                    "p_dsr": dsr_res["p_dsr"],
                    "p_timing": timing["p_timing"],
                    "excess_ann": boot["excess_mean_ann"],
                    "p_boot_excess": boot["p_boot_excess"],
                    "n_days": int(hac["n_obs"]),
                }
            )

        if not rows:
            return pd.DataFrame()

        df = pd.DataFrame(rows)
        # Multiple-testing adjustments across the ENTIRE tested family
        df["q_alpha_fdr"] = benjamini_hochberg_fdr(df["p_alpha_hac"].to_numpy())
        df["p_alpha_holm"] = holm_bonferroni(df["p_alpha_hac"].to_numpy())
        df["q_timing_fdr"] = benjamini_hochberg_fdr(df["p_timing"].to_numpy())
        df["p_timing_holm"] = holm_bonferroni(df["p_timing"].to_numpy())

        df["verdict"] = [
            classify_significance(
                alpha_ann=r["alpha_ann"],
                p_alpha_hac=r["p_alpha_hac"],
                q_alpha_fdr=r["q_alpha_fdr"],
                p_timing=r["p_timing"],
                q_timing_fdr=r["q_timing_fdr"],
                dsr=r["dsr"],
            )
            for _, r in df.iterrows()
        ]

        verdict_rank = {"STRONG_ALPHA": 0, "SIGNIFICANT": 1, "MARGINAL": 2, "NOT_SIGNIFICANT": 3}
        df["_rank"] = df["verdict"].map(verdict_rank)
        df = df.sort_values(
            ["_rank", "q_alpha_fdr", "p_timing", "alpha_ann"],
            ascending=[True, True, True, False],
        ).drop(columns=["_rank"]).reset_index(drop=True)
        return df
    finally:
        engine.dispose()


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run statistical significance hypothesis tests on validated strategies."
    )
    parser.add_argument(
        "--scope-type",
        choices=["market_cap", "global", "sector", "all"],
        default="market_cap",
        help="Filter strategy_params by scope_type (default: market_cap).",
    )
    parser.add_argument(
        "--strategies",
        nargs="+",
        default=None,
        help="Optional subset of strategy names to audit.",
    )
    parser.add_argument("--start-date", default=None, help="Override validation start date.")
    parser.add_argument("--end-date", default=None, help="Override validation end date.")
    parser.add_argument(
        "--n-trials",
        type=int,
        default=30,
        help="Number of Hyperopt trials used per run (for Deflated Sharpe Ratio).",
    )
    parser.add_argument("--block-size", type=int, default=5, help="Block bootstrap length (days).")
    parser.add_argument("--n-bootstrap", type=int, default=2000)
    parser.add_argument(
        "--output-csv",
        type=Path,
        default=DEFAULT_ARTIFACTS_DIR / "hypothesis_testing_report.csv",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> pd.DataFrame:
    configure_logging()
    args = _parse_args(argv)
    df = run_significance_audit(
        db_config=DatabaseConfig.default(),
        scope_type_filter=None if args.scope_type == "all" else args.scope_type,
        strategies_filter=args.strategies,
        start_date=args.start_date,
        end_date=args.end_date,
        n_trials=args.n_trials,
        block_size=args.block_size,
        n_bootstrap=args.n_bootstrap,
    )
    if df.empty:
        logger.warning("No significance results produced.")
        return df

    if args.output_csv:
        args.output_csv.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(args.output_csv, index=False)
        logger.info(f"Saved hypothesis testing report to {args.output_csv}")

    display_cols = [
        "strategy",
        "scope",
        "val_score",
        "alpha_ann",
        "beta",
        "t_alpha_hac",
        "p_alpha_hac",
        "q_alpha_fdr",
        "p_timing",
        "q_timing_fdr",
        "dsr",
        "verdict",
    ]
    logger.info("\n" + df[display_cols].to_string(index=False))
    return df


if __name__ == "__main__":
    main()
