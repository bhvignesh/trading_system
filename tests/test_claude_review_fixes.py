# trading_system/tests/test_claude_review_fixes.py

"""Regression tests for resolved issues from the external review (#43, #45, #46, #52, #54, #55)."""

import logging
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text

from src.collectors.price_collector import PriceCollector
from src.collectors.statements_collector import StatementsCollector
from src.data import FundamentalsRepository, QueryExecutor
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.pipelines.daily_signals import _extract_latest_rows, generate_daily_signals
from src.strategies.base_strat import BaseStrategy
from src.strategies.risk_management import RiskManager


# ---------------------------------------------------------------------------
# #52: PriceCollector truncation guard & StatementsCollector restatement upsert
# ---------------------------------------------------------------------------
def test_issue_52_price_collector_truncation_guard_preserves_history(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'trunc.db'}")
    engine = create_db_engine(db_config)
    try:
        dates = pd.bdate_range("2020-01-01", periods=200)
        full_df = pd.DataFrame(
            {
                "ticker": "SAFE.NS",
                "date": dates.strftime("%Y-%m-%d"),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 50_000,
                "data_source": "yfinance",
            }
        )
        with engine.begin() as conn:
            full_df.to_sql("daily_prices", conn, index=False)

        pc = PriceCollector(engine)
        req_cols = ["date", "open", "high", "low", "close", "volume", "ticker"]

        # 1. Truncated Yahoo response (only 20 recent rows vs 200 existing) MUST raise & preserve history!
        truncated = full_df.tail(20).copy()
        with pytest.raises(ValueError, match="Refusing destructive replace"):
            pc._replace_ticker_data(truncated, "daily_prices", "SAFE.NS", req_cols)
        with engine.connect() as conn:
            cnt = conn.execute(
                text("SELECT COUNT(*) FROM daily_prices WHERE ticker='SAFE.NS'")
            ).scalar()
        assert cnt == 200

        # 2. Same count but start date regressed forward by >30 days MUST also raise!
        shifted_dates = pd.bdate_range("2020-06-01", periods=200)
        regressed = full_df.copy()
        regressed["date"] = shifted_dates.strftime("%Y-%m-%d")
        with pytest.raises(ValueError, match="Refusing destructive replace"):
            pc._replace_ticker_data(regressed, "daily_prices", "SAFE.NS", req_cols)

        # 3. Valid full healed history (>=90% rows, start date preserved) replaces cleanly!
        healed = full_df.copy()
        healed["close"] = 50.5  # 2:1 split-adjusted prices
        pc._replace_ticker_data(healed, "daily_prices", "SAFE.NS", req_cols)
        with engine.connect() as conn:
            avg_close = conn.execute(
                text("SELECT AVG(close) FROM daily_prices WHERE ticker='SAFE.NS'")
            ).scalar()
        assert np.isclose(avg_close, 50.5)

        # 4. Explicit force=True overrides truncation guard when intentionally requested
        pc._replace_ticker_data(truncated, "daily_prices", "SAFE.NS", req_cols, force=True)
        with engine.connect() as conn:
            cnt_forced = conn.execute(
                text("SELECT COUNT(*) FROM daily_prices WHERE ticker='SAFE.NS'")
            ).scalar()
        assert cnt_forced == 20
    finally:
        engine.dispose()


def test_issue_52_statements_collector_upserts_restated_periods_without_wiping_older_years(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'stmt.db'}")
    engine = create_db_engine(db_config)
    try:
        sc = StatementsCollector(engine)
        # Seed FY2020 (old, no longer returned by yfinance) and FY2024 (about to be restated)
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "RESTATE.NS",
                        "date": "2020-03-31",
                        "total_assets": 500.0,
                        "updated_at": "2025-01-01T00:00:00+00:00",
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "RESTATE.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "updated_at": "2025-01-01T00:00:00+00:00",
                        "data_source": "yfinance",
                    },
                ]
            ).to_sql("balance_sheet", conn, index=False)

        # Yahoo now returns restated FY2024 (1150.0) and brand-new FY2025 (1300.0), without FY2020
        restated_raw = pd.DataFrame(
            {
                pd.Timestamp("2024-03-31"): [1150.0],
                pd.Timestamp("2025-03-31"): [1300.0],
            },
            index=["Total Assets"],
        )
        with patch.object(sc, "_fetch_raw_statement", return_value=restated_raw):
            sc.fetch_financial_statement(
                "RESTATE.NS",
                "balance_sheet",
                lambda s: s.balance_sheet,
                force=True,
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT date, total_assets FROM balance_sheet "
                    "WHERE ticker='RESTATE.NS' ORDER BY date"
                )
            ).fetchall()
        # FY2020 preserved, FY2024 restated to 1150, FY2025 appended!
        assert [(str(r[0])[:10], float(r[1])) for r in rows] == [
            ("2020-03-31", 500.0),
            ("2024-03-31", 1150.0),
            ("2025-03-31", 1300.0),
        ]
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #45: FundamentalsRepository safe default filing_lag_days=60
# ---------------------------------------------------------------------------
def test_issue_45_fundamentals_repository_defaults_to_60_day_sebi_lag(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'lag.db'}"))
    try:
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "LAG.NS",
                        "date": "2024-03-31",
                        "total_assets": 2000.0,
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("balance_sheet", conn, index=False)

        repo = FundamentalsRepository(QueryExecutor(engine))
        assert repo.filing_lag_days == 60
        df = repo.get_financials("LAG.NS", "balance_sheet")
        assert df.index[0] == pd.Timestamp("2024-05-30")
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #43: RiskManager next-open execution lag, target_position, & oracle immunity
# ---------------------------------------------------------------------------
def test_issue_43_next_open_execution_exact_fills_compounding_and_target_position():
    dates = pd.bdate_range("2025-01-01", periods=5)
    # Bar 0: signal=+1 at close=100 (target_position=1, position=0)
    # Bar 1: overnight gap open=102 -> enters at open=102, closes=105 (does NOT capture 100->102!)
    # Bar 2: signal=0 at close=108 (still holding position=1, target_position=0 for next open)
    # Bar 3: exits at open=106 (captures overnight close2->open3 move accurately!)
    # Bar 4: flat, fresh signal=+1 at close=107 -> target_position=1 for tomorrow open!
    df = pd.DataFrame(
        {
            "open": [100.0, 102.0, 107.0, 106.0, 106.0],
            "high": [101.0, 106.0, 110.0, 109.0, 108.0],
            "low": [99.0, 101.0, 106.0, 105.0, 105.0],
            "close": [100.0, 105.0, 108.0, 107.0, 107.0],
            "signal": [1, 1, 0, 0, 1],
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_pct=0.20,
        take_profit_pct=None,
        slippage_pct=0.0,
        transaction_cost_pct=0.0,
    )
    assert rm.execution_lag == 1
    assert rm.fill_price == "next_open"
    out = rm.apply(df)

    # Positions vs target_positions
    assert list(out["position"]) == [0, 1, 1, 0, 0]
    assert list(out["target_position"]) == [1, 1, 0, 0, 1]

    # Exact entry at open[1]=102, exit at open[3]=106
    expected_ret = (106.0 / 102.0) - 1.0
    assert out.loc[dates[3], "exit_type"] == "signal_exit"
    assert np.isclose(out.loc[dates[3], "return"], expected_ret, atol=1e-9)

    # Compounded mtm_return equals realized cumulative_return to machine precision
    comp_mtm = float((1.0 + out["mtm_return"]).prod() - 1.0)
    assert np.isclose(comp_mtm, expected_ret, atol=1e-9)
    assert np.isclose(out["cumulative_return"].iloc[-1], expected_ret, atol=1e-9)

    # daily_signals _extract_latest_rows reads target_position so bar-4 fresh BUY is actionable
    latest = _extract_latest_rows(
        out.assign(ticker="TEST.NS").reset_index(names="date"),
        "test_strat",
        max_signal_age_days=None,
    )
    assert int(latest["position"].iloc[0]) == 1


def test_issue_43_same_day_oracle_signal_cannot_profit_under_default_risk_manager():
    """An oracle that buys whenever close[t] > open[t] must NOT beat 0 under next-open lag."""
    rng = np.random.default_rng(2026)
    n = 500
    dates = pd.bdate_range("2023-01-01", periods=n)
    # Pure zero-drift i.i.d. random walk with independent overnight & intraday shocks
    overnight = rng.normal(0.0, 0.008, size=n)
    intraday = rng.normal(0.0, 0.010, size=n)
    opens = np.empty(n)
    closes = np.empty(n)
    prev_c = 100.0
    for i in range(n):
        opens[i] = prev_c * np.exp(overnight[i])
        closes[i] = opens[i] * np.exp(intraday[i])
        prev_c = closes[i]
    highs = np.maximum(opens, closes) * 1.005
    lows = np.minimum(opens, closes) * 0.995
    # Signal knows today's close[t] > open[t] (available only AT close[t])
    oracle_sig = np.where(closes > opens, 1, -1)

    df = pd.DataFrame(
        {"open": opens, "high": highs, "low": lows, "close": closes, "signal": oracle_sig},
        index=dates,
    )
    rm = RiskManager(stop_loss_pct=0.25, take_profit_pct=None)
    out = rm.apply(df)
    # With 20bps round-trip slippage+costs and zero autocorrelation, net return MUST be negative!
    comp_ret = float((1.0 + out["mtm_return"]).prod() - 1.0)
    assert comp_ret < 0.0


def test_issue_43_portfolio_captures_same_day_stop_loss_without_survival_lookahead():
    """If ticker B enters at open[t] and hits an intraday stop on day t, portfolio MUST book its loss."""
    dates = pd.bdate_range("2025-02-01", periods=4)
    # Both A and B signal +1 on day 0 -> both enter at day 1 open (weight 0.5 each from t-1 target_position!)
    # Day 1: A rallies +10% (100->110), B crashes intraday to 90 -> hits 5% stop at 95 (-5%)!
    df_a = pd.DataFrame(
        {
            "open": [100.0, 100.0, 110.0, 110.0],
            "high": [101.0, 111.0, 111.0, 111.0],
            "low": [99.0, 99.0, 109.0, 109.0],
            "close": [100.0, 110.0, 110.0, 110.0],
            "signal": [1, 1, 1, 1],
        },
        index=dates,
    )
    df_b = pd.DataFrame(
        {
            "open": [100.0, 100.0, 92.0, 92.0],
            "high": [101.0, 100.5, 93.0, 93.0],
            "low": [99.0, 90.0, 91.0, 91.0],
            "close": [100.0, 92.0, 92.0, 92.0],
            "signal": [1, 1, 1, 1],
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_pct=0.05,
        take_profit_pct=None,
        slippage_pct=0.0,
        transaction_cost_pct=0.0,
    )
    out_a = rm.apply(df_a)
    out_b = rm.apply(df_b)
    assert out_b.loc[dates[1], "exit_type"] == "stop_loss"
    assert out_b.loc[dates[1], "position"] == 0
    assert np.isclose(out_b.loc[dates[1], "mtm_return"], -0.05, atol=1e-9)

    _, _, port_rets, _, _ = PerformanceEvaluator.build_portfolio_series(
        {"A.NS": out_a, "B.NS": out_b}, rebalance_cost_bps=0.0
    )
    # Day 1 portfolio return MUST be 0.5*(+0.10) + 0.5*(-0.05) = +0.025 (NOT +0.10!)
    assert np.isclose(port_rets.loc[dates[1]], 0.025, atol=1e-9)


# ---------------------------------------------------------------------------
# #46: India 6.5% Rf, short-window annualization guard, & optional cash Rf
# ---------------------------------------------------------------------------
def test_issue_46_risk_free_rate_short_window_guard_and_cash_yield():
    # 1. Strategy earning ~4% annualized with volatility must have NEGATIVE Sharpe/Sortino vs India 6.5% Rf
    rng = np.random.default_rng(123)
    dates = pd.bdate_range("2024-01-01", periods=252)
    rets = pd.Series(0.04 / 252.0 + rng.normal(0.0, 0.004, size=252), index=dates)
    rets = rets - rets.mean() + (0.04 / 252.0)  # Exact 4% annual mean

    m_india = PerformanceEvaluator._calculate_metrics_from_returns(rets)
    m_zero = PerformanceEvaluator._calculate_metrics_from_returns(rets, rf_annual=0.0)
    assert m_zero["sharpe_ratio"] > 0.0
    assert m_india["sharpe_ratio"] < 0.0
    assert m_india["sortino_ratio"] < 0.0

    # 2. Short-window guard (<60 days) prevents geometric compounding explosion
    short_rets = pd.Series([0.05, 0.05, 0.05, 0.05])
    m_short = PerformanceEvaluator._calculate_metrics_from_returns(short_rets)
    expected_cum = (1.05 ** 4) - 1.0
    assert np.isclose(m_short["cumulative_return"], expected_cum, atol=1e-9)
    assert np.isclose(m_short["annualized_return"], expected_cum, atol=1e-9)

    # 3. Optional credit_cash_rf=True credits idle cash with daily T-bill yield
    flat_df = pd.DataFrame(
        {"close": [100.0] * 10, "position": [0] * 10, "signal": [0] * 10},
        index=pd.bdate_range("2025-01-01", periods=10),
    )
    _, _, r_no_cash, _, _ = PerformanceEvaluator.build_portfolio_series(
        {"A.NS": flat_df, "B.NS": flat_df}, credit_cash_rf=False
    )
    _, _, r_with_cash, _, _ = PerformanceEvaluator.build_portfolio_series(
        {"A.NS": flat_df, "B.NS": flat_df}, credit_cash_rf=True, rf_annual=0.065
    )
    assert np.allclose(r_no_cash.to_numpy(), 0.0)
    rf_daily = (1.065 ** (1.0 / 252.0)) - 1.0
    assert np.allclose(r_with_cash.to_numpy(), rf_daily, rtol=1e-6)


# ---------------------------------------------------------------------------
# #55 & #47 & #54: Partial-fold CV rejection, configurable seed, DB staleness, pyproject
# ---------------------------------------------------------------------------
class _FailSecondFoldStrat(BaseStrategy):
    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        if start_date and pd.Timestamp(start_date) >= pd.Timestamp("2024-01-01"):
            raise RuntimeError("Simulated fold crash")
        tks = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.bdate_range(start_date or "2023-01-01", end_date or "2023-12-31")
        frames = [
            pd.DataFrame(
                {"ticker": tk, "date": dates, "close": 100.0, "signal": 1, "position": 1}
            )
            for tk in tks
        ]
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def test_issue_55_walk_forward_cv_rejects_partial_fold_failure_and_supports_seed():
    with StrategyOptimizer(
        strategy_class=_FailSecondFoldStrat,
        db_config=None,
        search_space={},
        tickers=["AAA.NS"],
        start_date="2023-01-01",
        end_date="2024-12-31",
        cv_folds=2,
        n_jobs=1,
        seed=1337,
    ) as opt:
        assert opt.seed == 1337
        # Simulate fold 0 ok, fold 1 error
        with patch.object(
            opt,
            "_evaluate_fold",
            side_effect=[
                {
                    "status": "ok",
                    "fold": 0,
                    "portfolio_metrics": {"composite_risk_adjusted": 1.5},
                    "portfolio_returns": pd.Series(dtype=float),
                    "ticker_metrics": {},
                },
                {"status": "error", "fold": 1, "error": "boom"},
            ],
        ):
            pf, tk = opt.walk_forward_cv({"x": 1})
        assert pf is None and tk is None


def test_issue_55_daily_signals_warns_when_price_db_is_stale(tmp_path, caplog):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'stale.db'}")
    engine = create_db_engine(db_config)
    dates = pd.bdate_range("2020-01-01", periods=40)
    rows = pd.DataFrame(
        {
            "ticker": "OLD.NS",
            "date": dates.strftime("%Y-%m-%d"),
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 100_000,
            "data_source": "yfinance",
        }
    )
    with engine.begin() as conn:
        rows.to_sql("daily_prices", conn, index=False)
    engine.dispose()

    with caplog.at_level(logging.WARNING):
        generate_daily_signals(
            db_config=db_config,
            strategy_names=[],
            tickers=["OLD.NS"],
            max_signal_age_days=7,
            persist_signals=False,
        )
    assert any("Price database appears stale" in rec.message for rec in caplog.records)


def test_issue_54_pytest_is_in_dev_group_not_runtime_dependencies():
    import tomllib

    pyproject_path = Path(__file__).resolve().parents[1] / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text())
    runtime_deps = data["project"]["dependencies"]
    dev_deps = data["dependency-groups"]["dev"]
    assert not any(dep.lower().startswith("pytest") for dep in runtime_deps)
    assert any(dep.lower().startswith("pytest>=") for dep in dev_deps)
