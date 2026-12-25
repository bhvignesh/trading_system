# trading_system/tests/factors/test_factors_and_regime.py

"""Offline tests for cross-sectional alpha factors, +60d SEBI filing lag, and market regime."""

import numpy as np
import pandas as pd

from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors import (
    CrossSectionalFactorEngine,
    RegimeConfig,
    compute_market_regime,
)
from src.optimizer.hypothesis_testing import effective_number_of_bets


def _build_synthetic_panel(n_days: int = 320, n_stocks: int = 12) -> pd.DataFrame:
    rng = np.random.default_rng(101)
    dates = pd.bdate_range("2023-01-02", periods=n_days)
    frames = []
    for i in range(n_stocks):
        tk = f"STK{i:02d}.NS"
        # Give higher-index stocks higher drift & lower vol for deterministic ranking checks
        drift = -0.0005 + 0.0002 * i
        vol = 0.025 - 0.0012 * i
        rets = rng.normal(drift, vol, size=n_days)
        close = 100.0 * np.cumprod(1.0 + rets)
        open_px = close * (1.0 + rng.normal(0.0, 0.002, size=n_days))
        high = np.maximum(open_px, close) * 1.01
        low = np.minimum(open_px, close) * 0.99
        frames.append(
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates,
                    "open": open_px,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": 100_000.0,
                }
            )
        )
    return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"]).sort_index()


def test_cross_sectional_price_factors_ranks_bounded_and_directional():
    prices = _build_synthetic_panel(n_days=320, n_stocks=12)
    sectors = {f"STK{i:02d}.NS": ("IT" if i < 6 else "Finance") for i in range(12)}
    engine = CrossSectionalFactorEngine()

    panels = engine.compute_price_factors(prices, sectors=sectors)
    expected = {
        "momentum_12_1",
        "residual_momentum",
        "high_52w_proximity",
        "reversal_5d_sector_neutral",
        "low_volatility_bab",
        "overnight_drift",
    }
    assert expected.issubset(panels.keys())

    for name, panel in panels.items():
        valid = panel.dropna(how="all")
        assert not valid.empty, f"Factor {name} produced all-NaN"
        vals = valid.to_numpy()
        vals = vals[np.isfinite(vals)]
        assert vals.min() >= -1.0 - 1e-9
        assert vals.max() <= 1.0 + 1e-9

    # Lowest-volatility stock (STK11.NS) must rank highest on low_volatility_bab
    last_lv = panels["low_volatility_bab"].dropna(how="all").iloc[-1]
    assert last_lv["STK11.NS"] > last_lv["STK00.NS"]

    # Highest-drift stock (STK11.NS) must outrank lowest-drift (STK00.NS) on momentum_12_1
    last_mom = panels["momentum_12_1"].dropna(how="all").iloc[-1]
    assert last_mom["STK11.NS"] > last_mom["STK00.NS"]

    # Latest signals conversion emits valid allocator columns
    sig_df = engine.latest_signals_frame(panels, factor_weights={"momentum_12_1": 1.5})
    assert {"ticker", "date", "strategy_name", "signal", "signal_strength", "strategy_weight"}.issubset(
        sig_df.columns
    )
    assert set(sig_df["signal"].unique()).issubset({-1, 0, 1})


def test_fundamental_quality_value_enforces_60_day_filing_lag(tmp_path):
    """Fiscal year-end 2024-03-31 data must NOT appear on 2024-04-15 (zero lookahead)."""
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'fund_lag.db'}")
    db_engine = create_db_engine(db_config)
    try:
        bs = pd.DataFrame(
            {
                "ticker": ["GOOD.NS", "WEAK.NS"],
                "date": ["2024-03-31", "2024-03-31"],
                "total_assets": [1000.0, 1000.0],
                "total_debt": [100.0, 800.0],
                "ordinary_shares_number": [10.0, 10.0],
            }
        )
        inc = pd.DataFrame(
            {
                "ticker": ["GOOD.NS", "WEAK.NS"],
                "date": ["2024-03-31", "2024-03-31"],
                "gross_profit": [500.0, 100.0],
                "net_income": [200.0, 50.0],
            }
        )
        cf = pd.DataFrame(
            {
                "ticker": ["GOOD.NS", "WEAK.NS"],
                "date": ["2024-03-31", "2024-03-31"],
                "operating_cash_flow": [250.0, 10.0],
                "free_cash_flow": [200.0, -20.0],
            }
        )
        with db_engine.begin() as conn:
            bs.to_sql("balance_sheet", conn, index=False)
            inc.to_sql("income_statement", conn, index=False)
            cf.to_sql("cash_flow", conn, index=False)

        dates = pd.bdate_range("2024-03-20", "2024-07-01")
        close_wide = pd.DataFrame({"GOOD.NS": 100.0, "WEAK.NS": 100.0}, index=dates)

        engine = CrossSectionalFactorEngine(filing_lag_days=60)
        qv = engine.compute_fundamental_quality_value(db_engine, close_wide)

        # Before 2024-03-31 + 60 days (= 2024-05-30), scores MUST be NaN
        assert qv.loc["2024-04-15"].isna().all()
        assert qv.loc["2024-05-29"].isna().all()
        # After 2024-05-30, GOOD.NS must strictly outrank WEAK.NS
        assert qv.loc["2024-06-10", "GOOD.NS"] > qv.loc["2024-06-10", "WEAK.NS"]
    finally:
        db_engine.dispose()


def test_market_regime_detects_bull_and_crisis_and_throttles_exposure():
    dates = pd.bdate_range("2023-01-02", periods=260)
    rng = np.random.default_rng(7)
    # 210 calm upward days followed by a sharp 50-day crash with 4x volatility
    calm_rets = rng.normal(0.001, 0.006, size=(210, 10))
    crash_rets = rng.normal(-0.008, 0.030, size=(50, 10))
    rets = np.vstack([calm_rets, crash_rets])
    close_wide = pd.DataFrame(
        100.0 * np.cumprod(1.0 + rets, axis=0),
        index=dates,
        columns=[f"S{i}.NS" for i in range(10)],
    )

    reg = compute_market_regime(close_wide, RegimeConfig())
    # Calm bull day before crash
    assert reg.iloc[205]["regime"] == "BULL_CALM"
    assert reg.iloc[205]["exposure_multiplier"] == 1.0
    # During crash: vol ratio spikes & breadth collapses -> CRISIS_DEFENSIVE (0.25)
    assert reg.iloc[-1]["regime"] == "CRISIS_DEFENSIVE"
    assert reg.iloc[-1]["exposure_multiplier"] == 0.25


def test_effective_number_of_bets_bounds():
    rng = np.random.default_rng(5)
    base = rng.normal(0, 0.01, size=300)
    # 4 identical strategies => N_eff == 1.0
    identical = pd.DataFrame({f"s{i}": base for i in range(4)})
    res_same = effective_number_of_bets(identical)
    assert abs(res_same["n_eff"] - 1.0) < 1e-6

    # 4 independent random strategies => N_eff close to 4.0
    indep = pd.DataFrame({f"s{i}": rng.normal(0, 0.01, size=300) for i in range(4)})
    res_indep = effective_number_of_bets(indep)
    assert res_indep["n_eff"] > 3.5
