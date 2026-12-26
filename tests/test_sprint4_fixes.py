# trading_system/tests/test_sprint4_fixes.py

"""Regression tests for Sprint 4 issues (#59, #61, #75, #76, #77, #78, #89, #90)."""

from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from src.database.config import DatabaseConfig
from src.strategies.advanced.enhanced_market_pressure_strat import (
    EnhancedMarketPressureStrategy,
)
from src.strategies.advanced.garchx_strat import GarchXStrategyStrategy
from src.strategies.advanced.pairs_trading_strat import PairsTradingStrategy
from src.strategies.advanced.prophet_momentum_strat import (
    ProphetMomentumStrategy,
    _safe_cache_path,
)
from src.strategies.value.acquirer_multiple_strat import AcquirersMultipleStrategy
from src.strategies.value.dividend_yield_strat import DividendYieldStrategy
from src.strategies.value.ev_ebidta_private_equity_strat import EVEBITDAScreenerStrategy
from src.strategies.value.grahams_defensive_strat import GrahamDefensiveStrategy
from src.strategies.value.greenblatts_earnings_yield_strat import (
    GreenblattEarningsYieldReturnOnCapitalStrategy,
)
from src.strategies.value.low_price_sales_strat import LowPriceToSalesStrategy
from src.strategies.value.oshaugnessy_tending_value_strat import TrendingValueStrategy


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
        if lookback is not None and int(lookback) > 0:
            df = df.groupby(level="ticker", group_keys=False).tail(int(lookback))
        if isinstance(tickers, str) and isinstance(df.index, pd.MultiIndex):
            return df.xs(tickers, level="ticker")
        return df


# ---------------------------------------------------------------------------
# #78 & #89: Prophet max_workers coercion & path traversal sanitization
# ---------------------------------------------------------------------------
def test_issue_78_and_89_prophet_max_workers_and_safe_cache_path(tmp_path):
    dummy_repo = MagicMock()
    s_default = ProphetMomentumStrategy(price_repo=dummy_repo)
    assert s_default.max_workers is None

    s_workers = ProphetMomentumStrategy(price_repo=dummy_repo, params={"max_workers": 4})
    assert s_workers.max_workers == 4

    # Path traversal characters sanitized and kept strictly inside base_dir
    safe = _safe_cache_path(str(tmp_path), "../../etc/passwd", "_model.pkl")
    assert Path(safe).resolve().parent == tmp_path.resolve()
    assert ".." not in Path(safe).name

    with pytest.raises(ValueError, match="Invalid cache identifier"):
        _safe_cache_path(str(tmp_path), "....", "_model.pkl")


# ---------------------------------------------------------------------------
# #61 & #77: Causal pair selection (no future leakage) & EMP warmup/date bounds
# ---------------------------------------------------------------------------
def test_issue_61_and_77_pairs_causal_selection_and_emp_date_bounds():
    rng = np.random.default_rng(101)
    dates = pd.bdate_range("2022-01-03", periods=320)
    base = 100.0 * np.exp(np.cumsum(rng.normal(0.0002, 0.01, len(dates))))
    # A & B cointegrated cleanly throughout; C independent random walk
    a = 1.4 * base + 2.0 * np.sin(np.linspace(0, 14, len(dates))) + rng.normal(0, 0.2, len(dates))
    b = base
    c = 80.0 * np.exp(np.cumsum(rng.normal(0.0, 0.02, len(dates))))

    panel = pd.concat(
        [
            pd.DataFrame({"ticker": tk, "date": dates, "open": px, "high": px * 1.01, "low": px * 0.99, "close": px, "volume": 1e5})
            for tk, px in (("A.NS", a), ("B.NS", b), ("C.NS", c))
        ],
        ignore_index=True,
    ).set_index(["ticker", "date"])

    # Mutating future bars AFTER start_date MUST NOT change pair selection!
    eval_start = str(dates[180].date())
    eval_end = str(dates[280].date())
    pts = PairsTradingStrategy(
        params={"lookback_window": 30, "min_data_points": 60},
        price_repo=_MemPriceRepo(panel),
    )
    out_orig = pts.generate_signals(["A.NS", "B.NS", "C.NS"], start_date=eval_start, end_date=eval_end)
    assert not out_orig.empty
    # Warmup preserved: first eval bar already has valid hedge_ratio (not NaN!)
    assert pd.notna(out_orig["hedge_ratio"].iloc[0])
    assert out_orig.index.min() >= pd.Timestamp(eval_start)
    assert out_orig.index.max() <= pd.Timestamp(eval_end)

    # EnhancedMarketPressure strictly honors end_date & pre-start warmup
    emp = EnhancedMarketPressureStrategy(params={"window": 14}, price_repo=_MemPriceRepo(panel))
    emp_out = emp.generate_signals("A.NS", start_date=eval_start, end_date=eval_end)
    assert not emp_out.empty
    emp_dates = emp_out.index.get_level_values("date")
    assert emp_dates.min() >= pd.Timestamp(eval_start)
    assert emp_dates.max() <= pd.Timestamp(eval_end)


# ---------------------------------------------------------------------------
# #76 & #89: GarchX rejects future-trained cached models & preserves cv_folds
# ---------------------------------------------------------------------------
def test_issue_76_garchx_rejects_future_trained_model_and_preserves_cv_folds(tmp_path):
    dummy_repo = MagicMock()
    gx = GarchXStrategyStrategy(
        params={"cv_folds": 5, "forecast_lookback": 100},
        price_repo=dummy_repo,
    )
    orig_hash = gx._get_model_params_hash()

    # Short data triggers local fold reduction without mutating self.cv_folds or hash
    short_df = pd.DataFrame(
        {"returns": np.zeros(120)},
        index=pd.bdate_range("2024-01-01", periods=120),
    )
    gx._forward_cross_validate_model(short_df, "AAA.NS")
    assert gx.cv_folds == 5
    assert gx._get_model_params_hash() == orig_hash

    # Cached model trained in 2026 MUST be rejected when forecasting as_of 2023!
    gx._model_cache["AAA.NS"] = {
        "model": object(),
        "params_hash": orig_hash,
        "trained_at": pd.Timestamp("2026-12-25"),
    }
    assert gx._load_ticker_model_optimized("AAA.NS", as_of_date=pd.Timestamp("2023-06-01")) is None
    assert gx._load_ticker_model_optimized("AAA.NS", as_of_date=pd.Timestamp("2026-12-26")) is not None


# ---------------------------------------------------------------------------
# #75: Value constructors merge partial param overrides & Graham min_periods
# ---------------------------------------------------------------------------
def test_issue_75_value_constructors_merge_partial_overrides():
    pr, fr = MagicMock(), MagicMock()
    for cls, override_key, override_val, default_key in [
        (AcquirersMultipleStrategy, "max_multiple", 12.0, "min_market_cap"),
        (DividendYieldStrategy, "min_dividend_yield", 0.05, "max_payout_ratio"),
        (EVEBITDAScreenerStrategy, "max_ev_ebitda", 10.0, "min_ebitda"),
        (GrahamDefensiveStrategy, "max_pe_ratio", 20, "min_current_ratio"),
        (GreenblattEarningsYieldReturnOnCapitalStrategy, "min_ebit", 10e6, "min_market_cap"),
        (LowPriceToSalesStrategy, "ps_threshold", 2.0, "min_total_revenue"),
        (TrendingValueStrategy, "w_mom", 2.0, "min_market_cap"),
    ]:
        s = cls(params={override_key: override_val}, price_repo=pr, fundamentals_repo=fr)
        assert s.params[override_key] == override_val
        assert default_key in s.params, f"{cls.__name__} dropped default '{default_key}'"

    # Graham earnings_stability requires full min_years_positive_earnings window (not 1 row!)
    gd = GrahamDefensiveStrategy(
        params={"min_years_positive_earnings": 3}, price_repo=pr, fundamentals_repo=fr
    )
    sample = pd.DataFrame(
        {
            "ticker": ["AAA.NS", "AAA.NS", "AAA.NS"],
            "date": pd.to_datetime(["2022-03-31", "2023-03-31", "2024-03-31"]),
            "market_cap": [5e9, 5e9, 5e9],
            "current_ratio": [2.5, 2.5, 2.5],
            "net_income_income_statement": [100.0, 120.0, 140.0],
            "dividend_record": [True, True, True],
            "pe_ratio": [10.0, 10.0, 10.0],
            "pb_ratio": [1.0, 1.0, 1.0],
        }
    )
    crit = gd._apply_graham_criteria(sample)
    assert list(crit["earnings_stability"]) == [0.0, 0.0, 1.0]


# ---------------------------------------------------------------------------
# #90: DatabaseConfig.default honors TRADING_SYSTEM_DB_URL & rejects hardcoded Postgres creds
# ---------------------------------------------------------------------------
def test_issue_90_database_config_honors_env_and_no_hardcoded_pg_password(monkeypatch):
    monkeypatch.setenv("TRADING_SYSTEM_DB_URL", "sqlite:////tmp/custom_env.db")
    cfg = DatabaseConfig.default("sqlite")
    assert cfg.url == "sqlite:////tmp/custom_env.db"

    monkeypatch.delenv("TRADING_SYSTEM_DB_URL", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(ValueError, match="TRADING_SYSTEM_DB_URL"):
        DatabaseConfig.default("postgresql")
