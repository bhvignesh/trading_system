# trading_system/tests/strategies/test_audit_bug_fixes.py

"""Regression tests for bugs identified in the repository & transcript audit."""

import numpy as np
import pandas as pd

from src.data import FundamentalsRepository, QueryExecutor
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.pipelines.validate_ensemble import simulate_factor_portfolio
from src.strategies.momentum.coppock_curve_strat import CoppockCurveStrategy
from src.strategies.momentum.know_sure_thing_strat import KSTStrategy
from src.strategies.trend_following.donchian_channel_strat import DonchianChannelStrategy
from src.strategies.volatility.volatility_breakout_strat import VolatilityBreakout


class _MixedLengthPriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data

    def get_historical_prices(self, tickers, from_date=None, to_date=None, lookback=None, **kwargs):
        tks = [tickers] if isinstance(tickers, str) else list(tickers)
        df = self._data[self._data.index.get_level_values("ticker").isin(tks)].copy()
        if from_date is not None:
            df = df[df.index.get_level_values("date") >= pd.to_datetime(from_date)]
        if to_date is not None:
            df = df[df.index.get_level_values("date") <= pd.to_datetime(to_date)]
        return df


def _make_ohlcv(ticker: str, dates: pd.DatetimeIndex, seed: int = 1) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    c = 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, len(dates)))
    return pd.DataFrame(
        {
            "ticker": ticker,
            "date": dates,
            "open": c * 0.998,
            "high": c * 1.01,
            "low": c * 0.99,
            "close": c,
            "volume": 500_000.0,
        }
    )


def test_volatility_breakout_skips_short_ipo_instead_of_aborting_batch():
    long_df = _make_ohlcv("NORMAL.NS", pd.bdate_range("2024-01-01", periods=120), seed=1)
    short_df = _make_ohlcv("IPO.NS", pd.bdate_range("2024-06-01", periods=8), seed=2)
    panel = pd.concat([long_df, short_df], ignore_index=True).set_index(["ticker", "date"]).sort_index()

    strat = VolatilityBreakout(params={"lookback_period": 20}, price_repo=_MixedLengthPriceRepo(panel))
    out = strat.generate_signals(["NORMAL.NS", "IPO.NS"], start_date="2024-01-01", end_date="2024-07-01")
    assert not out.empty
    assert set(out.index.get_level_values("ticker")) == {"NORMAL.NS"}


def test_coppock_curve_fetches_warmup_and_ignores_strength_window_in_min_periods():
    # 3 years of history so warmup prior to 2024-01-01 is available
    dates = pd.bdate_range("2022-01-03", "2025-06-30")
    panel = _make_ohlcv("AAA.NS", dates, seed=3).set_index(["ticker", "date"]).sort_index()

    strat = CoppockCurveStrategy(
        params={"roc1_months": 10, "roc2_months": 6, "wma_lookback": 6, "strength_window": 441},
        price_repo=_MixedLengthPriceRepo(panel),
    )
    out = strat.generate_signals(["AAA.NS"], start_date="2024-01-01", end_date="2025-06-30")
    assert not out.empty
    assert out.index.get_level_values("date").min() >= pd.Timestamp("2024-01-01")
    assert out.index.get_level_values("date").max() <= pd.Timestamp("2025-06-30")


def test_kst_and_donchian_honor_hyperopt_risk_param_keys():
    panel = _make_ohlcv("AAA.NS", pd.bdate_range("2024-01-01", periods=120), seed=4).set_index(["ticker", "date"])
    repo = _MixedLengthPriceRepo(panel)

    # KST nested risk_params dict from Hyperopt search_space
    kst = KSTStrategy(
        params={
            "risk_params": {
                "stop_loss_pct": 0.075,
                "take_profit_pct": 0.145,
                "trailing_stop_pct": 0.045,
            }
        },
        price_repo=repo,
    )
    assert np.isclose(kst.risk_manager.stop_loss_pct, 0.075)
    assert np.isclose(kst.risk_manager.take_profit_pct, 0.145)
    assert np.isclose(kst.risk_manager.trailing_stop_pct, 0.045)

    # Donchian honors canonical 'trailing_stop_pct' (not just legacy 'trail_stop_pct')
    donchian = DonchianChannelStrategy(
        params={"lookback_period": 15, "trailing_stop_pct": 0.06},
        price_repo=repo,
    )
    out = donchian.generate_signals("AAA.NS", start_date="2024-01-01", end_date="2024-06-30")
    assert not out.empty


def test_fundamentals_repository_applies_optional_60_day_sebi_filing_lag(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'fin_lag.db'}")
    engine = create_db_engine(db_config)
    try:
        bs = pd.DataFrame(
            {
                "ticker": ["AAA.NS"],
                "date": ["2025-03-31"],
                "total_assets": [1000.0],
                "data_source": ["yfinance"],
            }
        )
        with engine.begin() as conn:
            bs.to_sql("balance_sheet", conn, index=False)

        repo_raw = FundamentalsRepository(QueryExecutor(engine), filing_lag_days=0)
        repo_lagged = FundamentalsRepository(QueryExecutor(engine), filing_lag_days=60)

        df_raw = repo_raw.get_financials("AAA.NS", "balance_sheet")
        df_lagged = repo_lagged.get_financials("AAA.NS", "balance_sheet")

        assert df_raw.index[0] == pd.Timestamp("2025-03-31")
        assert df_lagged.index[0] == pd.Timestamp("2025-05-30")
    finally:
        engine.dispose()


def test_hysteresis_hold_buffer_reduces_turnover():
    rng = np.random.default_rng(9)
    dates = pd.bdate_range("2024-01-01", periods=100)
    cols = [f"S{i}.NS" for i in range(10)]
    scores = pd.DataFrame(rng.uniform(-1, 1, size=(100, 10)), index=dates, columns=cols)
    closes = pd.DataFrame(
        100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.01, size=(100, 10)), axis=0),
        index=dates,
        columns=cols,
    )

    w_raw, _ = simulate_factor_portfolio(scores, closes, top_pct=0.20, hold_pct=None, rebalance_freq=1)
    w_buf, _ = simulate_factor_portfolio(scores, closes, top_pct=0.20, hold_pct=0.60, rebalance_freq=1)

    turn_raw = float(w_raw.diff().abs().sum(axis=1).mean())
    turn_buf = float(w_buf.diff().abs().sum(axis=1).mean())
    assert turn_buf < turn_raw


def test_all_tier1_strategies_declare_signal_semantics_and_forward_atr_params():
    from src.pipelines.optimize import FAST_STRATEGY_REGISTRY
    from src.strategies.momentum.sma_crossover_strat import SMAStrategy

    state_expected = {"aroon", "choppiness_index", "donchian_channel", "tsmom"}
    for name, spec in FAST_STRATEGY_REGISTRY.items():
        cls, _ = spec.load()
        assert cls.SIGNAL_SEMANTICS in {"impulse", "state"}
        if name in state_expected:
            assert cls.SIGNAL_SEMANTICS == "state"
        else:
            assert cls.SIGNAL_SEMANTICS == "impulse"

    panel = _make_ohlcv("AAA.NS", pd.bdate_range("2024-01-01", periods=100), seed=12).set_index(["ticker", "date"])
    sma = SMAStrategy(
        params={"short_window": 5, "long_window": 20, "stop_loss_atr": 2.5, "trailing_stop_atr": 3.0},
        price_repo=_MixedLengthPriceRepo(panel),
    )
    assert sma.exit_on_zero_signal is False
    assert sma.risk_manager.exit_on_zero_signal is False
    assert sma.risk_manager.stop_loss_atr == 2.5
    assert sma.risk_manager.trailing_stop_atr == 3.0
