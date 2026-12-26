# trading_system/tests/test_sprint1_fixes.py

"""Regression tests for Sprint 1 issues (#46, #55, #56, #62, #63, #70, #71, #73, #74, #92)."""

import numpy as np
import pandas as pd

from src.allocator import AllocationConfig, SignalStrengthAllocator
from src.data.returns import compute_buy_and_hold_returns
from src.factors.cross_sectional import CrossSectionalFactorEngine
from src.optimizer.hypothesis_testing import evaluate_ensemble_significance
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.pipelines.optimize import FAST_STRATEGY_REGISTRY
from src.pipelines.validate_ensemble import simulate_factor_portfolio
from src.strategies.momentum.sma_crossover_strat import SMAStrategy
from src.strategies.risk_management import RiskManager


class _MemPriceRepo:
    def __init__(self, df: pd.DataFrame) -> None:
        self._df = df.sort_index()

    def get_historical_prices(self, tickers, lookback=None, from_date=None, to_date=None, **kw):
        tks = [tickers] if isinstance(tickers, str) else list(tickers)
        df = self._df[self._df.index.get_level_values("ticker").isin(tks)].copy()
        if from_date is not None:
            df = df[df.index.get_level_values("date") >= pd.to_datetime(from_date)]
        if to_date is not None:
            df = df[df.index.get_level_values("date") <= pd.to_datetime(to_date)]
        if lookback is not None and not (from_date or to_date):
            df = df.groupby(level="ticker", group_keys=False).tail(int(lookback))
        if isinstance(tickers, str) and isinstance(df.index, pd.MultiIndex):
            return df.xs(tickers, level="ticker")
        return df


# ---------------------------------------------------------------------------
# #62: Long-only impulse strategies cleanly exit on bearish crossovers without shorting
# ---------------------------------------------------------------------------
def test_issue_62_long_only_impulse_exits_on_bearish_signal_and_never_shorts():
    dates = pd.bdate_range("2024-01-01", periods=100)
    # Clean inverted-V rally then decline so SMA(5, 20) crosses up then crosses down
    closes = np.concatenate(
        [
            np.linspace(100.0, 95.0, 20),
            np.linspace(95.0, 140.0, 35),
            np.linspace(140.0, 95.0, 45),
        ]
    )
    panel = pd.DataFrame(
        {
            "ticker": "TREND.NS",
            "date": dates,
            "open": closes * 0.999,
            "high": closes * 1.005,
            "low": closes * 0.995,
            "close": closes,
            "volume": 500_000.0,
        }
    ).set_index(["ticker", "date"])

    # Disable fixed barriers so ONLY signal_exit can close the long!
    strat = SMAStrategy(
        params={
            "short_window": 5,
            "long_window": 20,
            "long_only": True,
            "stop_loss_pct": 0.90,
            "take_profit_pct": None,
        },
        price_repo=_MemPriceRepo(panel),
    )
    out = strat.generate_signals("TREND.NS")
    # Never opens a short position
    assert (out["position"] >= 0).all()
    assert (out["target_position"] >= 0).all()
    # Actually entered long during rally AND exited via signal_exit during decline!
    assert (out["position"] == 1).any()
    assert (out["rm_action"] == "signal_exit").any()
    assert out["position"].iloc[-1] == 0

    # RiskManager direct unit check: long_only=True ignores -1 when flat, exits when long
    df_rm = pd.DataFrame(
        {
            "open": [100.0, 100.0, 102.0, 104.0, 103.0, 101.0],
            "high": [101.0, 103.0, 105.0, 105.0, 104.0, 102.0],
            "low": [99.0, 99.0, 101.0, 102.0, 100.0, 99.0],
            "close": [100.0, 102.0, 104.0, 103.0, 101.0, 100.0],
            "signal": [-1, 1, 0, -1, -1, 0],
        },
        index=dates[:6],
    )
    rm = RiskManager(
        stop_loss_pct=0.50,
        take_profit_pct=None,
        exit_on_zero_signal=False,
        long_only=True,
    )
    res = rm.apply(df_rm)
    # Bar 1 ignores bar-0's -1 (flat), Bar 2 enters long from bar-1's +1,
    # Bar 3 holds on bar-2's 0, Bar 4 exits on bar-3's -1 without shorting!
    assert list(res["position"]) == [0, 0, 1, 1, 0, 0]
    assert list(res["target_position"]) == [0, 1, 1, 0, 0, 0]
    assert res["exit_type"].iloc[4] == "signal_exit"


# ---------------------------------------------------------------------------
# #63: ALL 28 FAST_STRATEGY_REGISTRY strategies must preserve target_position
# ---------------------------------------------------------------------------
def test_issue_63_all_tier1_strategies_emit_target_position():
    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2023-01-02", periods=360)
    close = 100.0 * np.exp(np.cumsum(rng.normal(0.0004, 0.015, len(dates))))
    panel = pd.DataFrame(
        {
            "ticker": "AAA.NS",
            "date": dates,
            "open": close * 0.998,
            "high": close * 1.015,
            "low": close * 0.985,
            "close": close,
            "volume": 500_000.0,
        }
    ).set_index(["ticker", "date"])
    repo = _MemPriceRepo(panel)

    missing = []
    for name, spec in FAST_STRATEGY_REGISTRY.items():
        cls, _ = spec.load()
        out = cls(price_repo=repo).generate_signals(
            "AAA.NS", start_date="2023-09-01", end_date="2024-03-01"
        )
        if not out.empty and "target_position" not in out.columns:
            missing.append(name)
    assert missing == []


# ---------------------------------------------------------------------------
# #73: Allocator selects sector-diversified candidates BEFORE truncating to max_positions
# ---------------------------------------------------------------------------
def test_issue_73_allocator_sector_cap_does_not_exclude_other_sectors():
    rows, sectors, vols, closes = [], {}, {}, {}
    for i in range(25):
        tk = f"FIN{i}.NS"
        rows.append({"ticker": tk, "strategy_name": "s", "signal": 1, "position": 1, "signal_strength": 0.9})
        sectors[tk] = "Financials"
        vols[tk] = 0.20
        closes[tk] = 100.0
    for i in range(10):
        tk = f"IT{i}.NS"
        rows.append({"ticker": tk, "strategy_name": "s", "signal": 1, "position": 1, "signal_strength": 0.8})
        sectors[tk] = "IT"
        vols[tk] = 0.20
        closes[tk] = 100.0

    alloc = SignalStrengthAllocator(
        AllocationConfig(max_positions=20, max_sector_weight=0.25, max_position_weight=0.10)
    )
    orders = alloc.allocate(
        pd.DataFrame(rows),
        strategy_weights={"s": 1.0},
        volatilities=vols,
        sectors=sectors,
        close_prices=closes,
    )
    # Must include IT tickers and invest full 0.50 cap across the 2 sectors (NOT 0.25!)
    assert sum(orders["ticker"].str.startswith("IT")) >= 3
    assert np.isclose(orders["target_weight"].sum(), 0.50, atol=1e-6)
    fin_w = orders.loc[orders["ticker"].str.startswith("FIN"), "target_weight"].sum()
    it_w = orders.loc[orders["ticker"].str.startswith("IT"), "target_weight"].sum()
    assert fin_w <= 0.25 + 1e-9 and it_w <= 0.25 + 1e-9


# ---------------------------------------------------------------------------
# #46 reopened: Cash earns T-bill yield by default -> flat cash has 0 excess, 0 Sortino
# ---------------------------------------------------------------------------
def test_issue_46_cash_earns_rf_by_default_in_single_and_portfolio_paths():
    dates = pd.bdate_range("2024-01-01", periods=100)
    flat_df = pd.DataFrame(
        {"close": [100.0] * 100, "position": [0] * 100, "signal": [0] * 100, "mtm_return": [0.0] * 100},
        index=dates,
    )
    m_single = PerformanceEvaluator.compute_single_asset_metrics(flat_df)
    m_port = PerformanceEvaluator.compute_portfolio_metrics({"A.NS": flat_df, "B.NS": flat_df})

    # Flat cash earning rf_daily -> zero excess return, zero Sharpe/Sortino/composite, 0 active_days
    for m in (m_single, m_port):
        assert np.isclose(m["sharpe_ratio"], 0.0, atol=1e-9)
        assert np.isclose(m["sortino_ratio"], 0.0, atol=1e-9)
        assert np.isclose(m["composite_risk_adjusted"], 0.0, atol=1e-9)
        assert m["active_days"] == 0.0
        assert m["cumulative_return"] > 0.02


# ---------------------------------------------------------------------------
# #70, #92, #56: Downside semideviation, NaN preservation, 60d guard, decile cutoff
# ---------------------------------------------------------------------------
def test_issue_70_92_56_factor_math_nan_safety_short_guard_and_decile_cutoff():
    dates = pd.bdate_range("2023-01-02", periods=150)
    # Stock A drops -1% on 80% of days & +0.5% on 20% (high downside RMS = 0.00894)
    # Stock B drops -1% on 20% of days & +0.49% on 80% (same ~0.6% vol, half downside RMS = 0.00447)
    r_a = np.array([-0.01 if (i % 5 != 0) else 0.005 for i in range(150)])
    r_b = np.array([-0.01 if (i % 5 == 0) else 0.0049 for i in range(150)])
    r_c = np.array([0.004 if (i % 3 != 0) else -0.002 for i in range(150)])
    px_a = 100.0 * np.cumprod(1.0 + r_a)
    px_b = 100.0 * np.cumprod(1.0 + r_b)
    px_c = 100.0 * np.cumprod(1.0 + r_c)

    # Stock D has NaN for first 100 bars (IPO -> only 50 valid bars < min_periods=63 for 126d ud_vol)
    px_d = np.concatenate([np.full(100, np.nan), 100.0 * np.cumprod(1.0 + np.full(50, 0.002))])

    frames = []
    for tk, px in (("A.NS", px_a), ("B.NS", px_b), ("C.NS", px_c), ("D.NS", px_d)):
        frames.append(
            pd.DataFrame(
                {"ticker": tk, "date": dates, "open": px, "high": px * 1.01, "low": px * 0.99, "close": px, "volume": 1e5}
            )
        )
    panel = pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])
    eng = CrossSectionalFactorEngine()
    factors = eng.compute_price_factors(panel, factors=["low_volatility_bab", "upside_downside_vol"])

    # #70: B (fewer down days) MUST rank safer than A (90% down days)
    bab_last = factors["low_volatility_bab"].iloc[-1]
    assert bab_last["B.NS"] > bab_last["A.NS"]

    # #92: D has only 49 valid returns (< min_periods=63) -> upside_downside_vol MUST be NaN (not diluted with 0s!)
    assert pd.isna(factors["upside_downside_vol"].iloc[-1]["D.NS"])

    # #56: latest_signals_frame default top_pct=0.10 selects ~10% long & ~10% short (NOT 40%!)
    scores_100 = pd.DataFrame(
        [np.linspace(-1.0, 1.0, 100)],
        index=[dates[-1]],
        columns=[f"S{i:02d}.NS" for i in range(100)],
    )
    sig_df = eng.latest_signals_frame({"test": scores_100})
    n_long = int((sig_df["signal"] == 1).sum())
    n_short = int((sig_df["signal"] == -1).sum())
    assert 9 <= n_long <= 11 and 9 <= n_short <= 11

    # #92: evaluate_ensemble_significance guards short windows (<60 days) from annualization explosion
    short_s = pd.Series([0.02] * 15, index=dates[:15])
    res_short = evaluate_ensemble_significance(short_s, short_s * 0.5, n_bootstrap=50)
    expected_cum = (1.02 ** 15) - 1.0
    assert np.isclose(res_short["ann_return"], expected_cum, atol=1e-9)


# ---------------------------------------------------------------------------
# #71 & #74: Initial t=0 factor cost charged; Buy-and-Hold benchmark drifts (not daily rebalanced)
# ---------------------------------------------------------------------------
def test_issue_71_and_74_factor_init_cost_and_drifting_buy_and_hold():
    dates = pd.bdate_range("2024-01-01", periods=25)
    sc = pd.DataFrame({"A": [1.0] * 25, "B": [-1.0] * 25}, index=dates)
    cl = pd.DataFrame({"A": np.linspace(100.0, 110.0, 25), "B": [100.0] * 25}, index=dates)

    _, r0 = simulate_factor_portfolio(sc, cl, top_pct=0.5, rebalance_freq=50, cost_bps_one_way=0.0, credit_cash_rf=False)
    _, r100 = simulate_factor_portfolio(sc, cl, top_pct=0.5, rebalance_freq=50, cost_bps_one_way=100.0, credit_cash_rf=False)
    # 100 bps initial buy-in cost MUST strictly reduce day-1 return by ~1%
    assert r100.iloc[0] < r0.iloc[0] - 0.009

    # #74: DeepSeek's exact 2-stock example A=[100,150,75], B=[100,50,75] -> true 50/50 B&H = -25% (NOT 0%!)
    bnh_closes = pd.DataFrame(
        {"A": [100.0, 150.0, 75.0], "B": [100.0, 50.0, 75.0]},
        index=dates[:3],
    )
    bnh_rets = compute_buy_and_hold_returns(bnh_closes)
    cum_bnh = float((1.0 + bnh_rets).prod() - 1.0)
    assert np.isclose(cum_bnh, -0.25, atol=1e-9)
