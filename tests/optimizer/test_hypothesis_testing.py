# trading_system/tests/optimizer/test_hypothesis_testing.py

"""Unit tests for statistical hypothesis testing utilities."""

import numpy as np
import pandas as pd

from src.optimizer.hypothesis_testing import (
    benjamini_hochberg_fdr,
    block_bootstrap_excess_test,
    circular_shift_timing_test,
    classify_significance,
    deflated_sharpe_ratio,
    holm_bonferroni,
    newey_west_alpha_test,
)


def test_pure_beta_bull_market_has_zero_alpha_and_fails_timing():
    """A passive scaled bull-market exposure (zero timing skill) must fail alpha & timing tests."""
    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2024-01-01", periods=360)
    # Strong bull market (+25% annualized)
    bnh = pd.Series(rng.normal(0.001, 0.012, size=len(dates)), index=dates)
    # Strategy is just 50% passive exposure to the market (beta=0.5, alpha=0)
    strat = 0.5 * bnh

    # With rf_annual=0.0, 50% passive beta has exact zero alpha
    hac_zero_rf = newey_west_alpha_test(strat, bnh, rf_annual=0.0)
    assert abs(hac_zero_rf["alpha_ann"]) < 1e-6
    assert abs(hac_zero_rf["beta"] - 0.5) < 1e-6
    assert hac_zero_rf["p_alpha_hac"] >= 0.45

    # With India's 6.5% default rf_annual, holding 50% idle cash incurs -(1 - beta)*rf drag
    hac_india = newey_west_alpha_test(strat, bnh)
    assert hac_india["alpha_ann"] < -0.025
    assert hac_india["p_alpha_hac"] > 0.90

    # Constant weight matrix => exact circular shift must yield p_timing == 1.0
    weights_df = pd.DataFrame({"A": 0.5, "B": 0.5}, index=dates)
    returns_df = pd.DataFrame({"A": bnh, "B": bnh}, index=dates)
    timing = circular_shift_timing_test(weights_df, returns_df, metric="sharpe")
    assert timing["p_timing"] == 1.0


def test_genuine_predictive_timing_passes_all_tests():
    """A strategy with real next-day predictive timing passes HAC alpha, DSR, bootstrap, and shift tests."""
    rng = np.random.default_rng(42)
    dates = pd.bdate_range("2024-01-01", periods=360)
    stock_a = rng.normal(0.0003, 0.015, size=len(dates))
    stock_b = rng.normal(0.0003, 0.015, size=len(dates))
    returns_df = pd.DataFrame({"A": stock_a, "B": stock_b}, index=dates)
    bnh = returns_df.mean(axis=1)

    # Noisy predictive signal correlated with true return direction (real skill, not 100% clairvoyance)
    sig_a = np.where(stock_a + rng.normal(0.0, 0.015, size=len(dates)) > 0, 1.0, 0.0)
    sig_b = np.where(stock_b + rng.normal(0.0, 0.015, size=len(dates)) > 0, 1.0, 0.0)
    raw_w = pd.DataFrame({"A": sig_a, "B": sig_b}, index=dates)
    active = (raw_w != 0).sum(axis=1).replace(0, np.nan)
    weights_df = raw_w.div(active, axis=0).fillna(0.0)
    strat = (weights_df * returns_df).sum(axis=1)

    hac = newey_west_alpha_test(strat, bnh)
    assert hac["alpha_ann"] > 0.15
    assert hac["p_alpha_hac"] < 0.005

    dsr_res = deflated_sharpe_ratio(strat, n_trials=12)
    assert dsr_res["dsr"] > 0.99

    timing = circular_shift_timing_test(weights_df, returns_df, metric="sharpe")
    assert timing["p_timing"] < 0.01

    boot = block_bootstrap_excess_test(strat, bnh, block_size=5, n_bootstrap=1000, seed=42)
    assert boot["p_boot_excess"] < 0.01
    assert boot["ci_low_ann"] > 0.0


def test_deflated_sharpe_penalizes_more_hyperopt_trials():
    """Holding returns fixed, searching more Hyperopt trials must strictly lower DSR."""
    rng = np.random.default_rng(11)
    dates = pd.bdate_range("2024-01-01", periods=250)
    r = pd.Series(rng.normal(0.0008, 0.01, size=len(dates)), index=dates)

    dsr_1 = deflated_sharpe_ratio(r, n_trials=1)["dsr"]
    dsr_12 = deflated_sharpe_ratio(r, n_trials=12)["dsr"]
    dsr_100 = deflated_sharpe_ratio(r, n_trials=100)["dsr"]

    assert dsr_1 > dsr_12 > dsr_100


def test_multiple_testing_fdr_and_holm_bonferroni_exact():
    p_vals = [0.001, 0.02, 0.04, 0.50]
    q_bh = benjamini_hochberg_fdr(p_vals)
    p_holm = holm_bonferroni(p_vals)

    # Exact BH: [0.001*4/1, 0.02*4/2, 0.04*4/3, 0.50*4/4] = [0.004, 0.04, 0.05333, 0.50]
    np.testing.assert_allclose(q_bh, [0.004, 0.04, 0.16 / 3.0, 0.50], atol=1e-9)
    # Exact Holm: [0.001*4, 0.02*3, 0.04*2, 0.50*1] = [0.004, 0.06, 0.08, 0.50]
    np.testing.assert_allclose(p_holm, [0.004, 0.06, 0.08, 0.50], atol=1e-9)

    assert (
        classify_significance(
            alpha_ann=0.20,
            p_alpha_hac=0.001,
            q_alpha_fdr=0.004,
            p_timing=0.003,
            q_timing_fdr=0.01,
            dsr=0.99,
        )
        == "STRONG_ALPHA"
    )
    assert (
        classify_significance(
            alpha_ann=-0.05,
            p_alpha_hac=0.90,
            q_alpha_fdr=0.95,
            p_timing=0.80,
            q_timing_fdr=0.90,
            dsr=0.10,
        )
        == "NOT_SIGNIFICANT"
    )
