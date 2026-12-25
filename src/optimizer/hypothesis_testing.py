# trading_system/src/optimizer/hypothesis_testing.py

"""Statistical hypothesis testing for trading strategy validation.

Tests whether out-of-sample (validation-period) strategy returns represent genuine
alpha and predictive timing rather than bull-market beta, serial autocorrelation,
fat-tail luck, or multiple-testing / Hyperopt data-snooping.

Implemented tests:
    1. Newey-West (HAC) Jensen's alpha regression (``r_strat = alpha + beta * r_bnh + eps``).
    2. Deflated Sharpe Ratio (Bailey & Lopez de Prado, 2014) adjusting for skewness,
       kurtosis, and number of Hyperopt trials searched.
    3. Exact all-shifts circular time-shift permutation test on the ``(T x N)``
       portfolio weight matrix vs. stock returns (isolates entry/exit timing skill
       while preserving trade frequency, holding durations, and exposure).
    4. Circular block bootstrap test on daily excess returns (non-parametric,
       preserving weekly serial dependence and fat tails).
    5. Benjamini-Hochberg FDR (q-values) and Holm-Bonferroni FWER adjustments
       across a family of tested (strategy, scope) hypotheses.
"""

from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
from scipy import stats

EULER_GAMMA = 0.5772156649015329


def newey_west_alpha_test(
    strategy_returns: pd.Series,
    benchmark_returns: pd.Series,
    *,
    max_lags: Optional[int] = None,
    annualization_factor: int = 252,
) -> Dict[str, float]:
    """Test H0: Jensen's alpha <= 0 with Newey-West HAC standard errors.

    Regresses ``r_strat = alpha + beta * r_bnh + eps`` on aligned dates and
    computes autocorrelation- and heteroskedasticity-consistent standard errors
    using the Bartlett kernel.
    """
    aligned = pd.concat(
        [strategy_returns.rename("strat"), benchmark_returns.rename("bnh")], axis=1
    ).dropna()
    n = len(aligned)
    if n < 10:
        return {
            "n_obs": float(n),
            "alpha_daily": 0.0,
            "alpha_ann": 0.0,
            "beta": 0.0,
            "alpha_se": np.nan,
            "t_alpha_hac": 0.0,
            "p_alpha_hac": 1.0,
            "r_squared": 0.0,
        }

    y = aligned["strat"].to_numpy(dtype=float)
    x_bnh = aligned["bnh"].to_numpy(dtype=float)
    X = np.column_stack([np.ones(n), x_bnh])

    # OLS estimates via lstsq for numerical stability even if benchmark is constant
    coef, _, _, _ = np.linalg.lstsq(X, y, rcond=None)
    alpha_hat, beta_hat = float(coef[0]), float(coef[1])
    resid = y - X @ coef

    # R^2
    ss_res = float(np.sum(resid ** 2))
    ss_tot = float(np.sum((y - y.mean()) ** 2))
    r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 1e-18 else 0.0

    # Andrews / Newey-West (1994) plug-in lag length
    lags = (
        max(0, int(max_lags))
        if max_lags is not None
        else max(1, int(np.floor(4.0 * ((n / 100.0) ** (2.0 / 9.0)))))
    )
    lags = min(lags, n - 3)

    # Score matrix Z_t = X_t * resid_t
    Z = X * resid[:, None]
    S = Z.T @ Z
    for lag in range(1, lags + 1):
        weight = 1.0 - (lag / (lags + 1.0))
        gamma_l = Z[lag:].T @ Z[:-lag]
        S = S + weight * (gamma_l + gamma_l.T)

    XtX_inv = np.linalg.pinv(X.T @ X)
    # Small-sample degrees-of-freedom adjustment n / (n - k)
    cov_hac = (n / max(n - 2, 1)) * (XtX_inv @ S @ XtX_inv)
    alpha_var = float(cov_hac[0, 0])
    if not np.isfinite(alpha_var) or alpha_var <= 1e-24:
        if abs(alpha_hat) <= 1e-12:
            t_stat = 0.0
            p_val = 0.5
        else:
            t_stat = np.inf if alpha_hat > 0 else -np.inf
            p_val = 0.0 if alpha_hat > 0 else 1.0
        alpha_se = 0.0
    else:
        alpha_se = float(np.sqrt(alpha_var))
        t_stat = alpha_hat / alpha_se
        # One-sided H1: alpha > 0
        p_val = float(1.0 - stats.t.cdf(t_stat, df=max(n - 2, 1)))

    return {
        "n_obs": float(n),
        "alpha_daily": alpha_hat,
        "alpha_ann": alpha_hat * annualization_factor,
        "beta": beta_hat,
        "alpha_se": alpha_se,
        "t_alpha_hac": float(t_stat),
        "p_alpha_hac": float(np.clip(p_val, 0.0, 1.0)),
        "r_squared": float(r_squared),
    }


def deflated_sharpe_ratio(
    returns: pd.Series,
    *,
    n_trials: int = 1,
    trial_sr_std: Optional[float] = None,
    annualization_factor: int = 252,
) -> Dict[str, float]:
    """Compute the Deflated Sharpe Ratio (Bailey & Lopez de Prado, 2014).

    Adjusts the observed Sharpe Ratio for:
      - Non-normal return skewness and excess kurtosis (Lo 2002 / Mertens 2002).
      - Selection bias from testing ``n_trials`` hyperparameter configurations.

    Returns:
        Dict with ``sharpe_ann``, ``sr_daily``, ``sr_benchmark_daily``,
        ``dsr`` (probability true SR > expected max noise SR), and ``p_dsr = 1 - dsr``.
    """
    r = returns.dropna().to_numpy(dtype=float)
    n = len(r)
    if n < 5:
        return {
            "sharpe_ann": 0.0,
            "sr_daily": 0.0,
            "sr_benchmark_daily": 0.0,
            "skewness": 0.0,
            "kurtosis": 3.0,
            "dsr": 0.0,
            "p_dsr": 1.0,
        }

    std = float(np.std(r, ddof=1))
    if std <= 1e-12:
        return {
            "sharpe_ann": 0.0,
            "sr_daily": 0.0,
            "sr_benchmark_daily": 0.0,
            "skewness": 0.0,
            "kurtosis": 3.0,
            "dsr": 0.0,
            "p_dsr": 1.0,
        }

    sr_daily = float(np.mean(r) / std)
    sharpe_ann = sr_daily * float(np.sqrt(annualization_factor))
    skew = float(stats.skew(r, bias=False))
    kurt = float(stats.kurtosis(r, fisher=False, bias=False))  # Pearson kurtosis (Normal = 3.0)

    # Expected maximum daily SR across n_trials independent noise strategies
    k = max(1, int(n_trials))
    if k <= 1:
        sr_zero = 0.0
    else:
        # Theoretical null std of daily SR is 1 / sqrt(n - 1) unless empirical std provided
        sr_scale = (
            float(trial_sr_std)
            if (trial_sr_std is not None and trial_sr_std > 0)
            else 1.0 / np.sqrt(max(n - 1, 1))
        )
        z1 = float(stats.norm.ppf(1.0 - 1.0 / k))
        z2 = float(stats.norm.ppf(1.0 - 1.0 / (k * np.e)))
        sr_zero = sr_scale * ((1.0 - EULER_GAMMA) * z1 + EULER_GAMMA * z2)

    # Non-normal variance of SR estimator
    denom_inner = 1.0 - skew * sr_daily + ((kurt - 1.0) / 4.0) * (sr_daily ** 2)
    denom_inner = max(denom_inner, 1e-9)
    sr_se = float(np.sqrt(denom_inner / max(n - 1, 1)))

    z_stat = (sr_daily - sr_zero) / sr_se
    dsr = float(stats.norm.cdf(z_stat))

    return {
        "sharpe_ann": float(sharpe_ann),
        "sr_daily": float(sr_daily),
        "sr_benchmark_daily": float(sr_zero),
        "skewness": float(skew),
        "kurtosis": float(kurt),
        "dsr": float(np.clip(dsr, 0.0, 1.0)),
        "p_dsr": float(np.clip(1.0 - dsr, 0.0, 1.0)),
    }


def circular_shift_timing_test(
    weights_df: pd.DataFrame,
    returns_df: pd.DataFrame,
    *,
    metric: str = "sharpe",
) -> Dict[str, float]:
    """Exact all-shifts circular permutation test for entry/exit timing skill.

    Rolls the ``(T x N)`` portfolio weight matrix circularly by every offset
    ``k = 1, ..., T - 1`` against the fixed ``(T x N)`` stock return matrix.
    Preserves exact trade frequency, holding durations, cross-sectional overlap,
    and market exposure distribution while destroying calendar alignment.

    A pure buy-and-hold (constant weights) produces identical shifted returns
    and receives ``p_timing = 1.0`` — proving it has zero timing alpha.
    """
    common_idx = weights_df.index.intersection(returns_df.index)
    common_cols = weights_df.columns.intersection(returns_df.columns)
    if len(common_idx) < 10 or len(common_cols) == 0:
        return {
            "n_shifts": 0.0,
            "obs_stat": 0.0,
            "null_mean": 0.0,
            "null_std": 0.0,
            "p_timing": 1.0,
        }

    W = weights_df.loc[common_idx, common_cols].fillna(0.0).to_numpy(dtype=float)
    R = returns_df.loc[common_idx, common_cols].fillna(0.0).to_numpy(dtype=float)
    T = W.shape[0]

    def _stat(port_rets: np.ndarray) -> float:
        if metric == "mean":
            return float(np.mean(port_rets))
        std = float(np.std(port_rets, ddof=1))
        if std <= 1e-12:
            return 0.0
        return float(np.mean(port_rets) / std)

    obs_rets = np.sum(W * R, axis=1)
    obs_stat = _stat(obs_rets)

    # All T - 1 non-zero circular shifts (deterministic, zero Monte Carlo seed noise)
    null_stats = np.empty(T - 1, dtype=float)
    for k in range(1, T):
        shifted_rets = np.sum(np.roll(W, k, axis=0) * R, axis=1)
        null_stats[k - 1] = _stat(shifted_rets)

    # Phipson & Smyth (2010) exact continuity-corrected one-sided p-value
    n_ge = int(np.sum(null_stats >= obs_stat - 1e-12))
    p_timing = float((1 + n_ge) / T)

    return {
        "n_shifts": float(T - 1),
        "obs_stat": float(obs_stat),
        "null_mean": float(np.mean(null_stats)),
        "null_std": float(np.std(null_stats, ddof=1)) if len(null_stats) > 1 else 0.0,
        "p_timing": float(np.clip(p_timing, 0.0, 1.0)),
    }


def block_bootstrap_excess_test(
    strategy_returns: pd.Series,
    benchmark_returns: pd.Series,
    *,
    block_size: int = 5,
    n_bootstrap: int = 2000,
    seed: int = 42,
    annualization_factor: int = 252,
) -> Dict[str, float]:
    """Circular block bootstrap test for H0: E[r_strat - r_bnh] <= 0.

    Preserves short-term serial correlation (default 5 trading days = 1 week)
    and non-Gaussian fat tails without parametric assumptions.
    """
    aligned = pd.concat(
        [strategy_returns.rename("strat"), benchmark_returns.rename("bnh")], axis=1
    ).dropna()
    n = len(aligned)
    if n < 10:
        return {
            "excess_mean_ann": 0.0,
            "ci_low_ann": 0.0,
            "ci_high_ann": 0.0,
            "p_boot_excess": 1.0,
        }

    excess = (aligned["strat"] - aligned["bnh"]).to_numpy(dtype=float)
    obs_mean = float(np.mean(excess))
    centered = excess - obs_mean  # Impose H0: mean == 0

    b = max(1, min(int(block_size), n))
    n_blocks = int(np.ceil(n / b))
    rng = np.random.default_rng(seed)

    # Precompute circular index matrix for vectorized bootstrap sampling
    starts = rng.integers(0, n, size=(n_bootstrap, n_blocks))
    offsets = np.arange(b)[None, None, :]
    idx = ((starts[:, :, None] + offsets) % n).reshape(n_bootstrap, n_blocks * b)[:, :n]

    boot_samples = excess[idx]
    boot_means = boot_samples.mean(axis=1)
    null_means = centered[idx].mean(axis=1)

    p_boot = float((1 + np.sum(null_means >= obs_mean - 1e-12)) / (n_bootstrap + 1))
    ci_low, ci_high = np.percentile(boot_means, [2.5, 97.5])

    return {
        "excess_mean_ann": float(obs_mean * annualization_factor),
        "ci_low_ann": float(ci_low * annualization_factor),
        "ci_high_ann": float(ci_high * annualization_factor),
        "p_boot_excess": float(np.clip(p_boot, 0.0, 1.0)),
    }


def benjamini_hochberg_fdr(p_values: Sequence[float]) -> np.ndarray:
    """Compute Benjamini-Hochberg FDR adjusted q-values preserving input order."""
    p = np.asarray(p_values, dtype=float)
    m = len(p)
    if m == 0:
        return np.array([], dtype=float)

    p_clean = np.where(np.isfinite(p), np.clip(p, 0.0, 1.0), 1.0)
    order = np.argsort(p_clean)
    ranked = p_clean[order]
    ranks = np.arange(1, m + 1, dtype=float)

    q_ranked = ranked * m / ranks
    # Enforce monotonicity from largest to smallest p-value
    q_ranked = np.minimum.accumulate(q_ranked[::-1])[::-1]
    q_ranked = np.clip(q_ranked, 0.0, 1.0)

    q_out = np.empty(m, dtype=float)
    q_out[order] = q_ranked
    return q_out


def holm_bonferroni(p_values: Sequence[float]) -> np.ndarray:
    """Compute Holm-Bonferroni FWER adjusted p-values preserving input order."""
    p = np.asarray(p_values, dtype=float)
    m = len(p)
    if m == 0:
        return np.array([], dtype=float)

    p_clean = np.where(np.isfinite(p), np.clip(p, 0.0, 1.0), 1.0)
    order = np.argsort(p_clean)
    ranked = p_clean[order]
    multipliers = np.arange(m, 0, -1, dtype=float)

    adj_ranked = ranked * multipliers
    # Enforce monotonicity from smallest to largest p-value
    adj_ranked = np.maximum.accumulate(adj_ranked)
    adj_ranked = np.clip(adj_ranked, 0.0, 1.0)

    adj_out = np.empty(m, dtype=float)
    adj_out[order] = adj_ranked
    return adj_out


def build_portfolio_weights_and_returns(
    signals_dict: Dict[str, pd.DataFrame],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Build aligned ``(weights_df, returns_df, portfolio_returns)`` matching PerformanceEvaluator."""
    processed = {}
    valid_tickers = []
    for ticker, df in signals_dict.items():
        if df.empty or "close" not in df.columns or (
            "position" not in df.columns and "signal" not in df.columns
        ):
            continue
        exposure_col = "position" if "position" in df.columns else "signal"
        processed[ticker] = pd.DataFrame(
            {"close": df["close"], "exposure": df[exposure_col]},
            index=df.index,
        )
        valid_tickers.append(ticker)

    if not processed:
        empty_df = pd.DataFrame()
        return empty_df, empty_df, pd.Series(dtype=float)

    combined = pd.concat(processed, axis=1, keys=valid_tickers)
    combined.index = pd.to_datetime(combined.index)
    combined = combined.sort_index()

    close_df = combined.xs("close", level=1, axis=1)
    exposure_df = combined.xs("exposure", level=1, axis=1)

    returns_df = close_df.pct_change(fill_method=None)
    exposure_prev = exposure_df.shift(1).fillna(0.0)
    active_count = (exposure_prev != 0).sum(axis=1)
    weights_df = exposure_prev.div(active_count.replace(0, np.nan), axis=0).fillna(0.0)

    weighted_returns = weights_df * returns_df
    portfolio_returns = weighted_returns.sum(axis=1, min_count=1).dropna()

    common_idx = portfolio_returns.index
    return weights_df.loc[common_idx], returns_df.loc[common_idx], portfolio_returns


def classify_significance(
    *,
    alpha_ann: float,
    p_alpha_hac: float,
    q_alpha_fdr: float,
    p_timing: float,
    q_timing_fdr: float,
    dsr: float,
    alpha_level: float = 0.05,
) -> str:
    """Assign an actionable verdict tier from multiple-testing-adjusted stats."""
    if (
        alpha_ann > 0
        and q_alpha_fdr < alpha_level
        and q_timing_fdr < alpha_level
        and dsr >= (1.0 - alpha_level)
    ):
        return "STRONG_ALPHA"
    if (
        alpha_ann > 0
        and (q_alpha_fdr < 0.10 or q_timing_fdr < 0.10)
        and p_alpha_hac < alpha_level
        and p_timing < alpha_level
    ):
        return "SIGNIFICANT"
    if alpha_ann > 0 and (p_alpha_hac < alpha_level or p_timing < alpha_level):
        return "MARGINAL"
    return "NOT_SIGNIFICANT"


def effective_number_of_bets(returns_df: pd.DataFrame) -> Dict[str, float]:
    """Compute Effective Number of Independent Bets (N_eff) from return correlations.

    Uses the eigenvalue participation ratio of the correlation matrix:
        ``N_eff = (sum(lambda_i))^2 / sum(lambda_i^2)``

    For ``K`` completely identical strategies, ``N_eff == 1.0``.
    For ``K`` completely uncorrelated strategies, ``N_eff == K``.
    """
    if returns_df is None or returns_df.empty:
        return {"n_strategies": 0.0, "n_eff": 0.0, "avg_pairwise_corr": 0.0}

    # Keep columns with non-zero variance
    valid = returns_df.loc[:, returns_df.std(ddof=1).fillna(0.0) > 1e-12]
    k = valid.shape[1]
    if k == 0:
        return {"n_strategies": 0.0, "n_eff": 0.0, "avg_pairwise_corr": 0.0}
    if k == 1:
        return {"n_strategies": 1.0, "n_eff": 1.0, "avg_pairwise_corr": 1.0}

    corr = valid.corr().fillna(0.0).to_numpy(dtype=float)
    np.fill_diagonal(corr, 1.0)
    eigvals = np.linalg.eigvalsh(corr)
    eigvals = np.clip(eigvals, 0.0, None)
    denom = float(np.sum(eigvals ** 2))
    n_eff = float((np.sum(eigvals) ** 2) / denom) if denom > 1e-12 else 0.0

    upper_tri = corr[np.triu_indices(k, k=1)]
    avg_corr = float(np.mean(upper_tri)) if len(upper_tri) > 0 else 0.0

    return {
        "n_strategies": float(k),
        "n_eff": float(n_eff),
        "avg_pairwise_corr": float(avg_corr),
    }


def evaluate_ensemble_significance(
    ensemble_returns: pd.Series,
    benchmark_returns: pd.Series,
    *,
    n_trials: int = 1,
    block_size: int = 5,
    n_bootstrap: int = 2000,
    annualization_factor: int = 252,
) -> Dict[str, float]:
    """Evaluate a single blended portfolio return stream against its benchmark."""
    aligned = pd.concat(
        [ensemble_returns.rename("ens"), benchmark_returns.rename("bnh")], axis=1
    ).dropna()
    if len(aligned) < 10:
        return {}

    r_ens = aligned["ens"]
    r_bnh = aligned["bnh"]
    n = len(r_ens)

    cum_ens = float((1.0 + r_ens).prod() - 1.0)
    ann_ens = float((1.0 + cum_ens) ** (annualization_factor / n) - 1.0) if (1.0 + cum_ens) > 0 else -1.0
    vol_ens = float(r_ens.std(ddof=1) * np.sqrt(annualization_factor))
    down_rms = float(np.sqrt(np.mean(np.minimum(r_ens.to_numpy(dtype=float), 0.0) ** 2)) * np.sqrt(annualization_factor))
    sortino = float(ann_ens / down_rms) if down_rms > 1e-12 else 0.0
    wealth = (1.0 + r_ens).cumprod()
    max_dd = float((wealth / wealth.cummax() - 1.0).min())
    calmar = float(ann_ens / abs(max_dd)) if abs(max_dd) > 1e-12 else 0.0

    cum_bnh = float((1.0 + r_bnh).prod() - 1.0)
    ann_bnh = float((1.0 + cum_bnh) ** (annualization_factor / n) - 1.0) if (1.0 + cum_bnh) > 0 else -1.0
    wealth_bnh = (1.0 + r_bnh).cumprod()
    bnh_max_dd = float((wealth_bnh / wealth_bnh.cummax() - 1.0).min())

    hac = newey_west_alpha_test(r_ens, r_bnh, annualization_factor=annualization_factor)
    dsr_res = deflated_sharpe_ratio(r_ens, n_trials=n_trials, annualization_factor=annualization_factor)
    boot = block_bootstrap_excess_test(
        r_ens, r_bnh, block_size=block_size, n_bootstrap=n_bootstrap, annualization_factor=annualization_factor
    )

    return {
        "n_days": float(n),
        "ann_return": ann_ens,
        "bnh_ann_return": ann_bnh,
        "ann_vol": vol_ens,
        "sharpe": dsr_res["sharpe_ann"],
        "sortino": sortino,
        "calmar": calmar,
        "max_drawdown": max_dd,
        "bnh_max_drawdown": bnh_max_dd,
        "alpha_ann": hac["alpha_ann"],
        "beta": hac["beta"],
        "t_alpha_hac": hac["t_alpha_hac"],
        "p_alpha_hac": hac["p_alpha_hac"],
        "dsr": dsr_res["dsr"],
        "excess_mean_ann": boot["excess_mean_ann"],
        "p_boot_excess": boot["p_boot_excess"],
    }
