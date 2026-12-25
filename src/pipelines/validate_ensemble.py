# trading_system/src/pipelines/validate_ensemble.py

"""Long-horizon statistical validation of cross-sectional factors, market regime
throttling, technical N_eff, and the combined production multi-factor ensemble.

Keeps ``2025-07-01 .. 2026-12-24`` strictly locked unless ``--evaluate-oos`` is
explicitly passed.

Usage:
    # Validate factors (2016..2025-06), technical N_eff, and combined ensemble:
    uv run python -m src.pipelines.validate_ensemble

    # Once design is frozen, unlock the final OOS holdout:
    uv run python -m src.pipelines.validate_ensemble --evaluate-oos
"""

import argparse
import json
import logging
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.config.logging_config import configure_logging
from src.data import PriceRepository, QueryExecutor, StrategyParamsRepository, TTLCache
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors.cross_sectional import (
    CROSS_SECTIONAL_FACTORS,
    CrossSectionalFactorEngine,
    _rank_normalize_wide,
)
from src.factors.market_regime import RegimeConfig, compute_market_regime
from src.optimizer.hypothesis_testing import (
    benjamini_hochberg_fdr,
    build_portfolio_weights_and_returns,
    circular_shift_timing_test,
    effective_number_of_bets,
    evaluate_ensemble_significance,
    holm_bonferroni,
)
from src.optimizer.strategy_factory import instantiate_strategy
from src.optimizer.strategy_optimizer import DEFAULT_ARTIFACTS_DIR
from src.pipelines.daily_signals import _load_ticker_metadata
from src.pipelines.optimize import FAST_STRATEGY_REGISTRY, resolve_scope_tickers
from src.pipelines.validate_significance import _extract_signals_dict

logger = logging.getLogger(__name__)


def simulate_factor_portfolio(
    factor_panel: pd.DataFrame,
    close_wide: pd.DataFrame,
    *,
    top_pct: float = 0.10,
    hold_pct: Optional[float] = None,
    rebalance_freq: int = 5,
    cost_bps_one_way: float = 15.0,
    exposure_series: Optional[pd.Series] = None,
) -> Tuple[pd.DataFrame, pd.Series]:
    """Simulate a realistic long-only top-quantile factor portfolio with transaction costs.

    Strictly zero lookahead:
      - Factor rank computed at close ``t`` sets target weights for close ``t+1`` onward.
      - Optional ``hold_pct`` (e.g., enter top 10%, hold until drops below top 30%)
        implements an institutional hysteresis / no-trade buffer to cut turnover.
      - Rebalances every ``rebalance_freq`` trading days to control turnover.
      - Deducts ``cost_bps_one_way`` on total absolute weight traded (buys + sells).
    """
    common_idx = factor_panel.index.intersection(close_wide.index)
    common_cols = factor_panel.columns.intersection(close_wide.columns)
    if len(common_idx) < 20 or len(common_cols) == 0:
        return pd.DataFrame(), pd.Series(dtype=float)

    scores = factor_panel.loc[common_idx, common_cols]
    closes = close_wide.loc[common_idx, common_cols]
    rets = closes.pct_change(fill_method=None)

    enter_thr = 1.0 - 2.0 * top_pct  # scores are rank-normalized in [-1, +1]
    if hold_pct is not None and hold_pct > top_pct:
        exit_thr = 1.0 - 2.0 * hold_pct
        score_vals = scores.to_numpy(dtype=float)
        n_rows, n_cols = score_vals.shape
        held = np.zeros((n_rows, n_cols), dtype=bool)
        for t in range(n_rows):
            if t == 0 or (rebalance_freq <= 1) or (t % rebalance_freq == 0):
                prev = held[t - 1] if t > 0 else np.zeros(n_cols, dtype=bool)
                valid = np.isfinite(score_vals[t])
                enter = valid & (score_vals[t] >= enter_thr)
                keep = prev & valid & (score_vals[t] >= exit_thr)
                held[t] = enter | keep
            else:
                held[t] = held[t - 1]
        selected = pd.DataFrame(held, index=scores.index, columns=scores.columns)
        counts = selected.sum(axis=1).replace(0, np.nan)
        target_w = selected.astype(float).div(counts, axis=0).fillna(0.0)
    else:
        selected = (scores >= enter_thr) & scores.notna()
        counts = selected.sum(axis=1).replace(0, np.nan)
        daily_target = selected.astype(float).div(counts, axis=0).fillna(0.0)

        if rebalance_freq > 1:
            rebal_mask = (np.arange(len(daily_target)) % rebalance_freq) == 0
            target_w = daily_target.copy()
            target_w.loc[~rebal_mask] = np.nan
            target_w = target_w.ffill().fillna(0.0)
        else:
            target_w = daily_target

    if exposure_series is not None:
        exp_aligned = exposure_series.reindex(common_idx).ffill().fillna(1.0)
        target_w = target_w.mul(exp_aligned, axis=0)

    # Lag weights by 1 trading day so close-t signal earns close-(t)->close-(t+1) return
    held_w = target_w.shift(1).fillna(0.0)

    # Realistic transaction cost: one-way bps * total absolute weight traded (buys + sells)
    turnover = held_w.diff().abs().sum(axis=1).fillna(0.0)
    tx_cost = turnover * (cost_bps_one_way / 10_000.0)

    gross_ret = (held_w * rets.fillna(0.0)).sum(axis=1)
    net_ret = (gross_ret - tx_cost).iloc[1:]
    return held_w.iloc[1:], net_ret


def evaluate_cross_sectional_factors(
    db_config: DatabaseConfig,
    *,
    start_date: str = "2016-01-01",
    end_date: str = "2025-06-30",
    warmup_start: str = "2014-10-01",
    top_pct: float = 0.10,
    rebalance_freq: int = 5,
    cost_bps_one_way: float = 15.0,
) -> Tuple[pd.DataFrame, Dict[str, pd.Series], pd.DataFrame, pd.DataFrame, pd.Series]:
    """Compute and statistically test all 7 cross-sectional factors + combined multi-factor."""
    engine = create_db_engine(db_config)
    try:
        tickers = resolve_scope_tickers(engine, "global", "*")
        tiers_map, sectors_map = _load_ticker_metadata(engine, tickers)
        price_repo = PriceRepository(QueryExecutor(engine), cache=TTLCache(ttl_seconds=3600))
        prices = price_repo.get_historical_prices(
            tickers, from_date=warmup_start, to_date=end_date
        )

        factor_engine = CrossSectionalFactorEngine(filing_lag_days=60)
        panels = factor_engine.compute_price_factors(
            prices, tiers=tiers_map, sectors=sectors_map
        )
        pivoted = factor_engine._pivot_ohlcv(prices)
        close_wide = pivoted["close"]

        # Add lag-safe fundamental Quality + Value factor
        qv_panel = factor_engine.compute_fundamental_quality_value(
            engine, close_wide, tiers=tiers_map
        )
        if not qv_panel.empty and qv_panel.notna().any().any():
            panels["fundamental_quality_value"] = qv_panel

        regime_df = compute_market_regime(close_wide, RegimeConfig())
    finally:
        engine.dispose()

    # Slice evaluation period strictly to [start_date, end_date]
    eval_start = pd.to_datetime(start_date)
    eval_end = pd.to_datetime(end_date)
    close_eval = close_wide.loc[eval_start:eval_end]
    rets_eval = close_eval.pct_change(fill_method=None)
    bnh_eval = rets_eval.mean(axis=1, skipna=True).dropna()
    regime_eval = regime_df.loc[eval_start:eval_end]

    factor_returns: Dict[str, pd.Series] = {}
    summary_rows: List[Dict] = []

    for f_name in CROSS_SECTIONAL_FACTORS:
        panel = panels.get(f_name)
        if panel is None or panel.empty:
            continue
        p_eval = panel.loc[eval_start:eval_end]
        # Skip leading rows where factor hasn't warmed up (e.g. fundamentals before 2020)
        first_valid = p_eval.dropna(how="all").index.min()
        if pd.isna(first_valid):
            continue
        p_sub = p_eval.loc[first_valid:]
        c_sub = close_eval.loc[first_valid:]
        b_sub = bnh_eval.loc[first_valid:]

        # Weekly rebalance for price factors, daily for 5d reversal, monthly for fundamentals
        rf = 1 if f_name == "reversal_5d_sector_neutral" else (21 if f_name == "fundamental_quality_value" else rebalance_freq)
        w_df, r_net = simulate_factor_portfolio(
            p_sub, c_sub, top_pct=top_pct, rebalance_freq=rf, cost_bps_one_way=cost_bps_one_way
        )
        if r_net.empty:
            continue

        factor_returns[f_name] = r_net
        stats_res = evaluate_ensemble_significance(r_net, b_sub, n_trials=1)
        timing = circular_shift_timing_test(w_df, c_sub.pct_change(fill_method=None).loc[w_df.index], metric="sharpe")

        summary_rows.append(
            {
                "factor": f_name,
                "start": str(first_valid.date()),
                "end": str(r_net.index[-1].date()),
                "n_days": int(stats_res["n_days"]),
                "ann_return": stats_res["ann_return"],
                "bnh_ann": stats_res["bnh_ann_return"],
                "sharpe": stats_res["sharpe"],
                "sortino": stats_res["sortino"],
                "calmar": stats_res["calmar"],
                "max_dd": stats_res["max_drawdown"],
                "bnh_max_dd": stats_res["bnh_max_drawdown"],
                "alpha_ann": stats_res["alpha_ann"],
                "beta": stats_res["beta"],
                "t_alpha_hac": stats_res["t_alpha_hac"],
                "p_alpha_hac": stats_res["p_alpha_hac"],
                "p_timing": timing["p_timing"],
                "p_boot_excess": stats_res["p_boot_excess"],
            }
        )

    # Equal-blend Multi-Factor Composite of our 3 highest-Sharpe orthogonal price factors
    # (residual_momentum + low_volatility_bab + overnight_drift), re-ranked into [-1, +1]
    # so top_pct selects an exact 10% cross-sectional slice every rebalance.
    core_factors = [
        f
        for f in (
            "residual_momentum",
            "low_volatility_bab",
            "overnight_drift",
        )
        if f in panels
    ]
    if core_factors:
        sum_df = pd.DataFrame(0.0, index=close_eval.index, columns=close_eval.columns)
        cnt_df = pd.DataFrame(0.0, index=close_eval.index, columns=close_eval.columns)
        for f_name in core_factors:
            sub = panels[f_name].loc[eval_start:eval_end]
            sum_df = sum_df + sub.fillna(0.0)
            cnt_df = cnt_df + sub.notna().astype(float)
        comp_panel = _rank_normalize_wide(
            sum_df.div(cnt_df.replace(0, np.nan)), groups=tiers_map
        )

        # 1. Unthrottled Multi-Factor Top 10%
        w_comp, r_comp = simulate_factor_portfolio(
            comp_panel,
            close_eval,
            top_pct=top_pct,
            rebalance_freq=rebalance_freq,
            cost_bps_one_way=cost_bps_one_way,
        )
        # 2. Regime-Throttled Multi-Factor Top 10%
        w_reg, r_reg = simulate_factor_portfolio(
            comp_panel,
            close_eval,
            top_pct=top_pct,
            rebalance_freq=rebalance_freq,
            cost_bps_one_way=cost_bps_one_way,
            exposure_series=regime_eval["exposure_multiplier"],
        )

        for label, w_df, r_net in (
            ("ENSEMBLE_MULTIFACTOR_RAW", w_comp, r_comp),
            ("ENSEMBLE_MULTIFACTOR_REGIME", w_reg, r_reg),
        ):
            if r_net.empty:
                continue
            factor_returns[label] = r_net
            stats_res = evaluate_ensemble_significance(r_net, bnh_eval, n_trials=1)
            timing = circular_shift_timing_test(
                w_df, rets_eval.loc[w_df.index], metric="sharpe"
            )
            summary_rows.append(
                {
                    "factor": label,
                    "start": str(r_net.index[0].date()),
                    "end": str(r_net.index[-1].date()),
                    "n_days": int(stats_res["n_days"]),
                    "ann_return": stats_res["ann_return"],
                    "bnh_ann": stats_res["bnh_ann_return"],
                    "sharpe": stats_res["sharpe"],
                    "sortino": stats_res["sortino"],
                    "calmar": stats_res["calmar"],
                    "max_dd": stats_res["max_drawdown"],
                    "bnh_max_dd": stats_res["bnh_max_drawdown"],
                    "alpha_ann": stats_res["alpha_ann"],
                    "beta": stats_res["beta"],
                    "t_alpha_hac": stats_res["t_alpha_hac"],
                    "p_alpha_hac": stats_res["p_alpha_hac"],
                    "p_timing": timing["p_timing"],
                    "p_boot_excess": stats_res["p_boot_excess"],
                }
            )

    summary_df = pd.DataFrame(summary_rows)
    if not summary_df.empty:
        # Apply BH-FDR and Holm across standalone factors only (not double-counting ensembles)
        is_ind = ~summary_df["factor"].str.startswith("ENSEMBLE_")
        summary_df["q_alpha_fdr"] = np.nan
        summary_df["p_alpha_holm"] = np.nan
        if is_ind.any():
            summary_df.loc[is_ind, "q_alpha_fdr"] = benjamini_hochberg_fdr(
                summary_df.loc[is_ind, "p_alpha_hac"].to_numpy()
            )
            summary_df.loc[is_ind, "p_alpha_holm"] = holm_bonferroni(
                summary_df.loc[is_ind, "p_alpha_hac"].to_numpy()
            )

    return summary_df, factor_returns, close_eval, regime_eval, bnh_eval


def audit_technical_ensemble_and_neff(
    db_config: DatabaseConfig,
    *,
    start_date: str = "2024-01-01",
    end_date: str = "2025-06-30",
    significance_csv: Path = DEFAULT_ARTIFACTS_DIR / "hypothesis_testing_report.csv",
) -> Tuple[Dict[str, float], Dict[str, Dict[str, float]], pd.DataFrame]:
    """Measure N_eff of the 27 technical strategies and test blended technical portfolios."""
    engine = create_db_engine(db_config)
    try:
        params_repo = StrategyParamsRepository(engine)
        active = params_repo.list_active_params()
        active = active[
            (active["scope_type"] == "market_cap")
            & (active["strategy_name"].isin(FAST_STRATEGY_REGISTRY))
            & (active["val_score"].fillna(0.0) > 0.0)
        ]
        price_repo = PriceRepository(QueryExecutor(engine), cache=TTLCache(ttl_seconds=3600))
        all_tickers = resolve_scope_tickers(engine, "global", "*")
        prices = price_repo.get_historical_prices(all_tickers, from_date=start_date, to_date=end_date)
        close_wide = CrossSectionalFactorEngine._pivot_ohlcv(prices)["close"]
        bnh_rets = close_wide.pct_change(fill_method=None).mean(axis=1, skipna=True).dropna()

        tier_tickers = {
            tier: resolve_scope_tickers(engine, "market_cap", tier)
            for tier in ("large_cap", "mid_cap", "small_cap")
        }

        strat_rets: Dict[str, pd.Series] = {}
        strat_val_scores: Dict[str, float] = {}
        for _, rec in active.iterrows():
            s_name = str(rec["strategy_name"])
            tier = str(rec["scope_value"])
            key = f"{s_name}:{tier}"
            cls, _ = FAST_STRATEGY_REGISTRY[s_name].load()
            try:
                strat = instantiate_strategy(
                    cls, json.loads(rec["params_json"]), db_config=db_config, price_repo=price_repo
                )
                raw = strat.generate_signals(
                    ticker=tier_tickers[tier], start_date=start_date, end_date=end_date
                )
                _, _, port_rets = build_portfolio_weights_and_returns(_extract_signals_dict(raw))
                if not port_rets.empty:
                    strat_rets[key] = port_rets
                    strat_val_scores[key] = float(rec["val_score"])
            except Exception as e:
                logger.warning(f"Skipping {key}: {e}")
    finally:
        engine.dispose()

    ret_matrix = pd.DataFrame(strat_rets).fillna(0.0)
    neff_all = effective_number_of_bets(ret_matrix)

    # Identify low-beta alpha candidates from previous audit if present
    low_beta_keys: List[str] = []
    if significance_csv.exists():
        sig_df = pd.read_csv(significance_csv)
        cand = sig_df[(sig_df["p_alpha_hac"] < 0.12) & (sig_df["beta"] < 0.55)]
        for _, r in cand.iterrows():
            tier = str(r["scope"]).split(":", 1)[-1]
            k = f"{r['strategy']}:{tier}"
            if k in ret_matrix.columns:
                low_beta_keys.append(k)

    ensembles: Dict[str, Dict[str, float]] = {}
    if not ret_matrix.empty:
        # 1. Val-score weighted blend of ALL val>0 technical strategies
        w_all = pd.Series({k: strat_val_scores[k] for k in ret_matrix.columns})
        w_all = w_all / w_all.sum()
        r_all = ret_matrix.mul(w_all, axis=1).sum(axis=1)
        ensembles["TECH_ALL_POSITIVE_VAL"] = evaluate_ensemble_significance(r_all, bnh_rets)

        # 2. Equal-weight blend of low-beta positive-alpha technical subset
        if low_beta_keys:
            r_lb = ret_matrix[low_beta_keys].mean(axis=1)
            ensembles["TECH_LOW_BETA_ALPHA_SUBSET"] = evaluate_ensemble_significance(r_lb, bnh_rets)

    return neff_all, ensembles, ret_matrix


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate cross-sectional factors, technical N_eff, and production ensemble."
    )
    parser.add_argument("--start-date", default="2016-01-01")
    parser.add_argument("--end-date", default="2025-06-30")
    parser.add_argument("--skip-tech-neff", action="store_true")
    parser.add_argument("--evaluate-oos", action="store_true", help="Evaluate locked 2025-07..2026-12 holdout.")
    parser.add_argument("--top-pct", type=float, default=0.10)
    parser.add_argument("--rebalance-freq", type=int, default=5)
    parser.add_argument("--cost-bps", type=float, default=15.0)
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    configure_logging()
    args = _parse_args(argv)
    db_config = DatabaseConfig.default()

    eval_start = "2025-07-01" if args.evaluate_oos else args.start_date
    eval_end = "2026-12-24" if args.evaluate_oos else args.end_date
    warmup_start = "2024-01-01" if args.evaluate_oos else "2014-10-01"

    logger.info(f"=== CROSS-SECTIONAL FACTOR & REGIME VALIDATION ({eval_start} .. {eval_end}) ===")
    summary_df, factor_rets, _, regime_df, _ = evaluate_cross_sectional_factors(
        db_config,
        start_date=eval_start,
        end_date=eval_end,
        warmup_start=warmup_start,
        top_pct=args.top_pct,
        rebalance_freq=args.rebalance_freq,
        cost_bps_one_way=args.cost_bps,
    )

    if not summary_df.empty:
        out_name = "oos_factor_validation.csv" if args.evaluate_oos else "factor_validation_2016_2025.csv"
        out_path = DEFAULT_ARTIFACTS_DIR / out_name
        out_path.parent.mkdir(parents=True, exist_ok=True)
        summary_df.to_csv(out_path, index=False)
        cols = [
            "factor", "start", "n_days", "ann_return", "bnh_ann", "sharpe",
            "sortino", "calmar", "max_dd", "alpha_ann", "beta",
            "t_alpha_hac", "p_alpha_hac", "q_alpha_fdr", "p_timing",
        ]
        logger.info("\n" + summary_df[cols].to_string(index=False))

        # Compute N_eff of the standalone cross-sectional factors
        ind_rets = pd.DataFrame({k: v for k, v in factor_rets.items() if not k.startswith("ENSEMBLE_")}).dropna()
        neff_factors = effective_number_of_bets(ind_rets)
        logger.info(
            f"Cross-Sectional Factors N_eff: {neff_factors['n_eff']:.2f} / {neff_factors['n_strategies']:.0f} "
            f"(avg pairwise corr = {neff_factors['avg_pairwise_corr']:.3f})"
        )
        logger.info("Regime distribution:\n" + regime_df["regime"].value_counts().to_string())

    if not args.skip_tech_neff and not args.evaluate_oos:
        logger.info("=== TECHNICAL 27-STRATEGY N_eff & ENSEMBLE AUDIT (2024-01-01 .. 2025-06-30) ===")
        neff_tech, tech_ens, _ = audit_technical_ensemble_and_neff(db_config)
        logger.info(
            f"Technical Positive-Val Strategies N_eff: {neff_tech['n_eff']:.2f} / {neff_tech['n_strategies']:.0f} "
            f"(avg pairwise corr = {neff_tech['avg_pairwise_corr']:.3f})"
        )
        if tech_ens:
            ens_df = pd.DataFrame.from_dict(tech_ens, orient="index")
            logger.info("\n" + ens_df[["ann_return", "bnh_ann_return", "sharpe", "sortino", "calmar", "max_drawdown", "alpha_ann", "beta", "t_alpha_hac", "p_alpha_hac", "dsr"]].to_string())


if __name__ == "__main__":
    main()
