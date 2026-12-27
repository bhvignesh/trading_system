# trading_system/src/pipelines/validate_ensemble.py

"""Long-horizon statistical validation of cross-sectional factors, market regime
throttling, technical N_eff, and the combined production multi-factor ensemble.

Key rigor safeguards:
  - Uses ``compute_safe_returns`` so interior NaN gaps do not erase resumption returns.
  - Models true intra-rebalance weight drift between rebalance dates (zero
    phantom costless daily rebalancing; realistic rebalance turnover).
  - Eliminates in-sample selection double-dipping: technical ensemble members are
    filtered strictly on prior Train scores (``train_score > 0``) rather than the
    evaluated Validation window's ``val_score`` / ``p_alpha_hac``, and true
    ``n_trials`` is passed to DSR.
  - Centralizes canonical split dates via ``src.config.settings``.
"""

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.config.logging_config import configure_logging
from src.config.settings import (
    DEFAULT_ARTIFACTS_DIR,
    INDIA_RISK_FREE_RATE_ANNUAL,
    OOS_END,
    OOS_START,
    TRAIN_START,
    VAL_END,
    VAL_START,
)
from src.data import (
    PipelineRunTracker,
    PriceRepository,
    QueryExecutor,
    StrategyParamsRepository,
    TTLCache,
)
from src.data.returns import compute_buy_and_hold_returns, compute_safe_returns
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors.cross_sectional import (
    CROSS_SECTIONAL_FACTORS,
    CrossSectionalFactorEngine,
    _rank_normalize_wide,
)
from src.factors.market_regime import (
    RegimeConfig,
    compute_market_regime,
    compute_vol_managed_multiplier,
)
from src.optimizer.hypothesis_testing import (
    benjamini_hochberg_fdr,
    build_portfolio_weights_and_returns,
    circular_shift_timing_test,
    effective_number_of_bets,
    evaluate_ensemble_significance,
    holm_bonferroni,
)
from src.optimizer.strategy_factory import instantiate_strategy
from src.pipelines.daily_signals import _load_ticker_metadata
from src.pipelines.optimize import (
    FAST_STRATEGY_REGISTRY,
    _get_current_code_sha,
    get_data_snapshot,
    resolve_scope_tickers,
)
from src.pipelines.validate_significance import _extract_signals_dict

logger = logging.getLogger(__name__)


def _daily_excess_sharpe(
    returns: pd.Series,
    rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
    annualization_factor: int = 252,
) -> float:
    """Compute daily excess-over-rf Sharpe for empirical DSR trial dispersion (#69)."""
    r = pd.to_numeric(returns, errors="coerce").dropna().to_numpy(dtype=float)
    if len(r) < 2:
        return 0.0
    rf_daily = (
        float((1.0 + rf_annual) ** (1.0 / annualization_factor) - 1.0)
        if rf_annual != 0.0
        else 0.0
    )
    excess = r - rf_daily
    std = float(np.std(excess, ddof=1))
    if not np.isfinite(std) or std <= 1e-12:
        return 0.0
    return float(np.mean(excess) / std)


def _empirical_trial_sr_std(
    return_streams: List[pd.Series],
    rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
    annualization_factor: int = 252,
) -> Optional[float]:
    """Return cross-trial std of daily excess Sharpes (``None`` if < 2 trials)."""
    daily_srs = [
        _daily_excess_sharpe(
            returns, rf_annual=rf_annual, annualization_factor=annualization_factor
        )
        for returns in return_streams
    ]
    if len(daily_srs) < 2:
        return None
    return float(np.std(daily_srs, ddof=1))


def simulate_factor_portfolio(
    factor_panel: pd.DataFrame,
    close_wide: pd.DataFrame,
    *,
    top_pct: float = 0.10,
    hold_pct: Optional[float] = None,
    rebalance_freq: int = 5,
    cost_bps_one_way: float = 15.0,
    exposure_series: Optional[pd.Series] = None,
    credit_cash_rf: bool = True,
    rf_annual: float = INDIA_RISK_FREE_RATE_ANNUAL,
    annualization_factor: int = 252,
) -> Tuple[pd.DataFrame, pd.Series]:
    """Simulate a realistic long-only top-quantile factor portfolio with weight drift.

    Strictly zero lookahead & realistic turnover:
      - Factor rank computed at close ``t`` sets target weights applied at close ``t``
        to earn ``t -> t+1`` returns (1-bar lag), including charging the initial
        ``t = 0`` portfolio initiation cost on the first invested bar (#71).
      - Between rebalance dates, portfolio weights drift naturally with realized
        asset returns (``w_post = w_pre * (1 + r) / (1 + r_p)``) with ZERO phantom
        rebalancing; on rebalance dates (or regime multiplier shifts), turnover is
        measured against drifted pre-trade weights and charged ``cost_bps_one_way``.
      - When ``credit_cash_rf=True`` (default, #46), uninvested cash earns daily
        T-bill yield ``(1 - gross_invested) * rf_daily``.
    """
    common_idx = factor_panel.index.intersection(close_wide.index)
    common_cols = factor_panel.columns.intersection(close_wide.columns)
    if len(common_idx) < 20 or len(common_cols) == 0:
        return pd.DataFrame(), pd.Series(dtype=float)

    scores = factor_panel.loc[common_idx, common_cols]
    closes = close_wide.loc[common_idx, common_cols]
    rets = compute_safe_returns(closes)

    score_vals = scores.to_numpy(dtype=float)
    ret_vals = rets.fillna(0.0).to_numpy(dtype=float)
    n_rows, n_cols = score_vals.shape

    enter_thr = 1.0 - 2.0 * top_pct
    use_hysteresis = hold_pct is not None and hold_pct > top_pct
    exit_thr = (1.0 - 2.0 * hold_pct) if use_hysteresis else enter_thr
    rf = max(1, int(rebalance_freq))

    if exposure_series is not None:
        exp_vals = (
            exposure_series.reindex(common_idx).ffill().fillna(1.0).to_numpy(dtype=float)
        )
    else:
        exp_vals = np.ones(n_rows, dtype=float)

    cost_rate = max(0.0, float(cost_bps_one_way)) / 10_000.0
    rf_daily = (
        float((1.0 + rf_annual) ** (1.0 / annualization_factor) - 1.0)
        if (credit_cash_rf and rf_annual != 0.0)
        else 0.0
    )

    # Simulate day-by-day with realistic weight drift between rebalances.
    # Weights decided at close t-1 are held over day t (earning ret_vals[t]).
    held_weights = np.zeros((n_rows, n_cols), dtype=float)
    net_rets = np.zeros(n_rows, dtype=float)
    current_w = np.zeros(n_cols, dtype=float)
    held_mask = np.zeros(n_cols, dtype=bool)
    prev_exp = exp_vals[0]
    pending_init_cost = 0.0

    for t in range(n_rows):
        if t > 0:
            # Step 1: Earn day-t return on current_w (decided at close t-1) + idle cash Rf
            held_weights[t] = current_w
            r_t = ret_vals[t]
            gross_invested = min(1.0, float(np.sum(np.abs(current_w))))
            cash_yield = max(0.0, 1.0 - gross_invested) * rf_daily
            gross_r = float(np.dot(current_w, r_t)) + cash_yield
            # Step 2: Drift weights by realized returns to get pre-rebalance close-t weights
            denom = max(1e-9, 1.0 + gross_r)
            drifted_w = current_w * (1.0 + r_t) / denom
        else:
            gross_r = 0.0
            drifted_w = np.zeros(n_cols, dtype=float)

        # Step 3: Decide close-t rebalance (scheduled rebalance or regime exposure shift)
        is_rebal = (t == 0) or (rf <= 1) or (t % rf == 0)
        exp_changed = (t > 0) and (abs(exp_vals[t] - prev_exp) > 1e-6)

        tx_cost = 0.0
        if is_rebal:
            s_t = score_vals[t]
            valid = np.isfinite(s_t)
            if use_hysteresis:
                enter = valid & (s_t >= enter_thr)
                keep = held_mask & valid & (s_t >= exit_thr)
                held_mask = enter | keep
            else:
                held_mask = valid & (s_t >= enter_thr)

            n_sel = int(held_mask.sum())
            if n_sel > 0:
                target_w = np.where(held_mask, exp_vals[t] / n_sel, 0.0)
            else:
                target_w = np.zeros(n_cols, dtype=float)

            turnover = float(np.sum(np.abs(target_w - drifted_w)))
            tx_cost = turnover * cost_rate
            current_w = target_w
            prev_exp = exp_vals[t]
        elif exp_changed:
            # Rescale existing holdings smoothly to new regime exposure without full churn
            curr_gross = float(np.sum(np.abs(drifted_w)))
            if curr_gross > 1e-9:
                target_w = drifted_w * (exp_vals[t] / curr_gross)
            else:
                target_w = drifted_w
            turnover = float(np.sum(np.abs(target_w - drifted_w)))
            tx_cost = turnover * cost_rate
            current_w = target_w
            prev_exp = exp_vals[t]
        else:
            current_w = drifted_w

        if t == 0:
            # Carry initial t=0 buy-in cost onto first return bar so it is never dropped (#71)
            pending_init_cost = tx_cost
        else:
            if pending_init_cost > 0.0:
                net_rets[t] = (1.0 - pending_init_cost) * (1.0 + gross_r) - 1.0 - tx_cost
                pending_init_cost = 0.0
            else:
                net_rets[t] = gross_r - tx_cost

    held_df = pd.DataFrame(held_weights[1:], index=common_idx[1:], columns=common_cols)
    net_series = pd.Series(net_rets[1:], index=common_idx[1:], dtype=float)
    return held_df, net_series


def evaluate_cross_sectional_factors(
    db_config: DatabaseConfig,
    *,
    start_date: str = TRAIN_START,
    end_date: str = VAL_END,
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

        qv_panel = factor_engine.compute_fundamental_quality_value(
            engine, close_wide, tiers=tiers_map
        )
        if not qv_panel.empty and qv_panel.notna().any().any():
            panels["fundamental_quality_value"] = qv_panel

        regime_df = compute_market_regime(close_wide, RegimeConfig())
    finally:
        engine.dispose()

    eval_start = pd.to_datetime(start_date)
    eval_end = pd.to_datetime(end_date)
    close_eval = close_wide.loc[eval_start:eval_end]
    rets_eval = compute_safe_returns(close_eval)
    bnh_eval = compute_buy_and_hold_returns(close_eval)
    regime_eval = regime_df.loc[eval_start:eval_end]

    factor_returns: Dict[str, pd.Series] = {}
    summary_rows: List[Dict] = []
    factor_inputs: Dict[str, Tuple[pd.DataFrame, pd.Series, pd.Timestamp, pd.DataFrame, pd.Series]] = {}

    for f_name in CROSS_SECTIONAL_FACTORS:
        panel = panels.get(f_name)
        if panel is None or panel.empty:
            continue
        p_eval = panel.loc[eval_start:eval_end]
        first_valid = p_eval.dropna(how="all").index.min()
        if pd.isna(first_valid):
            continue
        p_sub = p_eval.loc[first_valid:]
        c_sub = close_eval.loc[first_valid:]
        b_sub = bnh_eval.loc[first_valid:]

        rf = (
            1
            if f_name == "reversal_5d_sector_neutral"
            else (21 if f_name == "fundamental_quality_value" else rebalance_freq)
        )
        w_df, r_net = simulate_factor_portfolio(
            p_sub,
            c_sub,
            top_pct=top_pct,
            hold_pct=0.25 if f_name != "reversal_5d_sector_neutral" else None,
            rebalance_freq=rf,
            cost_bps_one_way=cost_bps_one_way,
        )
        if r_net.empty:
            continue

        factor_inputs[f_name] = (w_df, r_net, first_valid, c_sub, b_sub)

    tested_factors = list(factor_inputs.keys())
    n_factor_trials = len(tested_factors)
    factor_sr_std = _empirical_trial_sr_std(
        [factor_inputs[f_name][1] for f_name in tested_factors]
    )

    for f_name in tested_factors:
        w_df, r_net, first_valid, c_sub, b_sub = factor_inputs[f_name]
        factor_returns[f_name] = r_net
        stats_res = evaluate_ensemble_significance(
            r_net,
            b_sub,
            n_trials=n_factor_trials,
            trial_sr_std=factor_sr_std,
        )
        timing = circular_shift_timing_test(
            w_df, compute_safe_returns(c_sub).loc[w_df.index], metric="sharpe"
        )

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

    # Pre-registered 6-factor orthogonal composite (accounted for with tested factor trials)
    core_factors = [
        f
        for f in (
            "residual_momentum",
            "low_volatility_bab",
            "overnight_drift",
            "upside_downside_vol",
            "amihud_liquidity_trend",
            "peer_industry_momentum",
        )
        if f in panels
    ]
    if core_factors:
        sum_df = pd.DataFrame(0.0, index=close_eval.index, columns=close_eval.columns)
        cnt_df = pd.DataFrame(0.0, index=close_eval.index, columns=close_eval.columns)
        for f_name in core_factors:
            sub = panels[f_name].loc[eval_start:eval_end]
            sum_df = sum_df.add(sub.fillna(0.0), fill_value=0.0)
            cnt_df = cnt_df.add(sub.notna().astype(float), fill_value=0.0)
        comp_panel = _rank_normalize_wide(
            sum_df.div(cnt_df.replace(0, np.nan)), groups=tiers_map
        )

        w_comp, r_comp = simulate_factor_portfolio(
            comp_panel,
            close_eval,
            top_pct=top_pct,
            hold_pct=0.25,
            rebalance_freq=rebalance_freq,
            cost_bps_one_way=cost_bps_one_way,
        )
        w_reg, r_reg = simulate_factor_portfolio(
            comp_panel,
            close_eval,
            top_pct=top_pct,
            hold_pct=0.25,
            rebalance_freq=rebalance_freq,
            cost_bps_one_way=cost_bps_one_way,
            exposure_series=regime_eval["exposure_multiplier"],
        )
        vm_mult = compute_vol_managed_multiplier(r_comp, target_vol=0.14)
        combined_exp = np.minimum(
            regime_eval["exposure_multiplier"].reindex(comp_panel.index).fillna(1.0),
            vm_mult.reindex(comp_panel.index).fillna(1.0),
        )
        w_vm, r_vm = simulate_factor_portfolio(
            comp_panel,
            close_eval,
            top_pct=top_pct,
            hold_pct=0.25,
            rebalance_freq=rebalance_freq,
            cost_bps_one_way=cost_bps_one_way,
            exposure_series=combined_exp,
        )

        for label, w_df, r_net in (
            ("ENSEMBLE_MULTIFACTOR_RAW", w_comp, r_comp),
            ("ENSEMBLE_MULTIFACTOR_REGIME", w_reg, r_reg),
            ("ENSEMBLE_MULTIFACTOR_VOLMANAGED", w_vm, r_vm),
        ):
            if r_net.empty:
                continue
            factor_returns[label] = r_net
            stats_res = evaluate_ensemble_significance(
                r_net,
                bnh_eval,
                n_trials=n_factor_trials,
                trial_sr_std=factor_sr_std,
            )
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
    start_date: str = VAL_START,
    end_date: str = VAL_END,
) -> Tuple[Dict[str, float], Dict[str, Dict[str, float]], pd.DataFrame]:
    """Measure N_eff of Tier-1 technical strategies and test strictly out-of-sample blends.

    Selection uses ONLY prior Train-window ``train_score > 0`` (never the evaluated
    Validation window's ``val_score`` or ``p_alpha_hac``) to avoid in-sample
    selection double-dipping, and passes true ``n_trials`` to DSR.
    """
    engine = create_db_engine(db_config)
    try:
        params_repo = StrategyParamsRepository(engine)
        active = params_repo.list_active_params()
        # Filter strictly by prior Train-period score (zero validation-period peeking!)
        active = active[
            (active["scope_type"] == "market_cap")
            & (active["strategy_name"].isin(FAST_STRATEGY_REGISTRY))
            & (active["train_score"].fillna(0.0) > 0.0)
        ]
        price_repo = PriceRepository(QueryExecutor(engine), cache=TTLCache(ttl_seconds=3600))
        all_tickers = resolve_scope_tickers(engine, "global", "*")
        prices = price_repo.get_historical_prices(
            all_tickers, from_date=start_date, to_date=end_date
        )
        close_wide = CrossSectionalFactorEngine._pivot_ohlcv(prices)["close"]
        bnh_rets = compute_buy_and_hold_returns(close_wide)

        tier_tickers = {
            tier: resolve_scope_tickers(engine, "market_cap", tier)
            for tier in ("large_cap", "mid_cap", "small_cap")
        }

        strat_rets: Dict[str, pd.Series] = {}
        strat_train_scores: Dict[str, float] = {}
        for _, rec in active.iterrows():
            s_name = str(rec["strategy_name"])
            tier = str(rec["scope_value"])
            key = f"{s_name}:{tier}"
            cls, _ = FAST_STRATEGY_REGISTRY[s_name].load()
            try:
                strat = instantiate_strategy(
                    cls,
                    json.loads(rec["params_json"]),
                    db_config=db_config,
                    price_repo=price_repo,
                )
                raw = strat.generate_signals(
                    ticker=tier_tickers[tier], start_date=start_date, end_date=end_date
                )
                _, _, port_rets = build_portfolio_weights_and_returns(_extract_signals_dict(raw))
                if not port_rets.empty:
                    strat_rets[key] = port_rets
                    strat_train_scores[key] = float(rec["train_score"])
            except Exception as e:
                logger.warning(f"Skipping {key}: {e}")
    finally:
        engine.dispose()

    ret_matrix = pd.DataFrame(strat_rets).fillna(0.0)
    neff_all = effective_number_of_bets(ret_matrix)

    ensembles: Dict[str, Dict[str, float]] = {}
    if not ret_matrix.empty:
        n_candidates = max(1, len(ret_matrix.columns))
        tech_sr_std = _empirical_trial_sr_std(
            [ret_matrix[col] for col in ret_matrix.columns]
        )
        # 1. Train-score weighted blend (strictly out-of-sample on [start_date, end_date])
        w_train = pd.Series({k: strat_train_scores[k] for k in ret_matrix.columns})
        w_train = w_train / w_train.sum()
        r_train_w = ret_matrix.mul(w_train, axis=1).sum(axis=1)
        ensembles["TECH_TRAIN_WEIGHTED_OOS"] = evaluate_ensemble_significance(
            r_train_w, bnh_rets, n_trials=n_candidates, trial_sr_std=tech_sr_std
        )

        # 2. Equal-weight blend across all Train-positive strategies
        r_eq = ret_matrix.mean(axis=1)
        ensembles["TECH_EQUAL_WEIGHT_OOS"] = evaluate_ensemble_significance(
            r_eq, bnh_rets, n_trials=n_candidates, trial_sr_std=tech_sr_std
        )

    return neff_all, ensembles, ret_matrix


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate cross-sectional factors, technical N_eff, and production ensemble."
    )
    parser.add_argument("--start-date", default=TRAIN_START)
    parser.add_argument("--end-date", default=VAL_END)
    parser.add_argument("--skip-tech-neff", action="store_true")
    parser.add_argument(
        "--evaluate-oos",
        action="store_true",
        help="Evaluate locked OOS holdout window.",
    )
    parser.add_argument("--top-pct", type=float, default=0.10)
    parser.add_argument("--rebalance-freq", type=int, default=5)
    parser.add_argument("--cost-bps", type=float, default=15.0)
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    configure_logging()
    args = _parse_args(argv)
    db_config = DatabaseConfig.default()

    eval_start = OOS_START if args.evaluate_oos else args.start_date
    eval_end = OOS_END if args.evaluate_oos else args.end_date
    warmup_start = VAL_START if args.evaluate_oos else "2014-10-01"

    run_engine = create_db_engine(db_config)
    try:
        data_snapshot = get_data_snapshot(run_engine)
        with PipelineRunTracker(
            run_engine,
            "validate_ensemble",
            code_sha=_get_current_code_sha(),
            data_as_of=data_snapshot.get("data_as_of"),
        ) as run:
            logger.info(
                f"=== CROSS-SECTIONAL FACTOR & REGIME VALIDATION ({eval_start} .. {eval_end}) ==="
            )
            summary_df, factor_rets, _, regime_df, _ = evaluate_cross_sectional_factors(
                db_config,
                start_date=eval_start,
                end_date=eval_end,
                warmup_start=warmup_start,
                top_pct=args.top_pct,
                rebalance_freq=args.rebalance_freq,
                cost_bps_one_way=args.cost_bps,
            )

            artifact_paths: List[str] = []
            if not summary_df.empty:
                out_name = (
                    "oos_factor_validation.csv"
                    if args.evaluate_oos
                    else "factor_validation_2016_2025.csv"
                )
                out_path = DEFAULT_ARTIFACTS_DIR / out_name
                out_path.parent.mkdir(parents=True, exist_ok=True)
                summary_df.to_csv(out_path, index=False)
                # Keep stable latest output and a run-scoped copy (#90).
                run_out_path = (
                    DEFAULT_ARTIFACTS_DIR / "runs" / run.run_id / out_name
                )
                run_out_path.parent.mkdir(parents=True, exist_ok=True)
                summary_df.to_csv(run_out_path, index=False)
                artifact_paths.extend([str(out_path), str(run_out_path)])
                cols = [
                    "factor",
                    "start",
                    "n_days",
                    "ann_return",
                    "bnh_ann",
                    "sharpe",
                    "sortino",
                    "calmar",
                    "max_dd",
                    "alpha_ann",
                    "beta",
                    "t_alpha_hac",
                    "p_alpha_hac",
                    "q_alpha_fdr",
                    "p_timing",
                ]
                logger.info("\n" + summary_df[cols].to_string(index=False))

                ind_rets = pd.DataFrame(
                    {
                        k: v
                        for k, v in factor_rets.items()
                        if not k.startswith("ENSEMBLE_")
                    }
                ).dropna()
                neff_factors = effective_number_of_bets(ind_rets)
                logger.info(
                    f"Cross-Sectional Factors N_eff: {neff_factors['n_eff']:.2f} / "
                    f"{neff_factors['n_strategies']:.0f} "
                    f"(avg pairwise corr = {neff_factors['avg_pairwise_corr']:.3f})"
                )
                logger.info(
                    "Regime distribution:\n"
                    + regime_df["regime"].value_counts().to_string()
                )

            if not args.skip_tech_neff and not args.evaluate_oos:
                logger.info(
                    f"=== TECHNICAL 27-STRATEGY N_eff & ENSEMBLE AUDIT ({VAL_START} .. {VAL_END}) ==="
                )
                neff_tech, tech_ens, _ = audit_technical_ensemble_and_neff(db_config)
                logger.info(
                    f"Technical Train-Positive Strategies N_eff: {neff_tech['n_eff']:.2f} / "
                    f"{neff_tech['n_strategies']:.0f} "
                    f"(avg pairwise corr = {neff_tech['avg_pairwise_corr']:.3f})"
                )
                if tech_ens:
                    ens_df = pd.DataFrame.from_dict(tech_ens, orient="index")
                    logger.info(
                        "\n"
                        + ens_df[
                            [
                                "ann_return",
                                "bnh_ann_return",
                                "sharpe",
                                "sortino",
                                "calmar",
                                "max_drawdown",
                                "alpha_ann",
                                "beta",
                                "t_alpha_hac",
                                "p_alpha_hac",
                                "dsr",
                            ]
                        ].to_string()
                    )

            run.summary.update(
                {
                    "start_date": eval_start,
                    "end_date": eval_end,
                    "evaluate_oos": bool(args.evaluate_oos),
                    "factor_rows": int(len(summary_df)),
                    "skip_tech_neff": bool(args.skip_tech_neff),
                    "artifacts": artifact_paths,
                }
            )
    finally:
        run_engine.dispose()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("Ensemble validation pipeline failed")
        sys.exit(1)
