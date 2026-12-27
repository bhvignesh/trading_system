"""Offline end-to-end tests for benchmark metrics, idempotent signals, and daily pipeline."""

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.allocator import AllocationConfig, SignalStrengthAllocator
from src.data import PriceRepository, QueryExecutor, SignalRepository, StrategyParamsRepository
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.pipelines.daily_signals import (
    compute_trailing_volatility_and_close,
    filter_liquid_tickers,
    generate_daily_signals,
)
from src.pipelines.optimize import compute_equal_weight_benchmark


def _seed_price_db(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'daily.db'}")
    engine = create_db_engine(db_config)
    dates = pd.bdate_range("2025-01-01", periods=160)
    rows = []
    for idx, (tk, vol) in enumerate([("LIQ_A.NS", 500_000), ("LIQ_B.NS", 400_000), ("THIN.NS", 10)]):
        # Upward trend with mid-period pullback and breakout so SMA(5/20) genuinely crosses up
        prices = (100.0 + idx * 50.0) * np.exp(
            np.linspace(0.0, 0.25, len(dates)) + 0.07 * np.sin(np.linspace(0, 7.5, len(dates)))
        )
        for dt, px in zip(dates, prices):
            rows.append(
                {
                    "ticker": tk,
                    "date": dt.strftime("%Y-%m-%d"),
                    "open": float(px * 0.995),
                    "high": float(px * 1.01),
                    "low": float(px * 0.99),
                    "close": float(px),
                    "volume": vol,
                    "data_source": "yfinance",
                }
            )
    with engine.begin() as conn:
        pd.DataFrame(rows).to_sql("daily_prices", conn, index=False)
    engine.dispose()
    return db_config


def test_signal_repository_save_signals_is_idempotent(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'sig.db'}")
    engine = create_db_engine(db_config)
    try:
        repo = SignalRepository(QueryExecutor(engine))
        df = pd.DataFrame(
            [{"ticker": "AAA.NS", "date": "2026-12-24", "signal": 1, "signal_strength": 0.7}]
        )
        repo.save_signals(df, strategy_name="sma_crossover", confidence=0.8)

        # Second save on same (ticker, date, strategy_name) replaces cleanly instead of failing
        df_updated = pd.DataFrame(
            [{"ticker": "AAA.NS", "date": "2026-12-24", "signal": -1, "signal_strength": 0.9}]
        )
        repo.save_signals(df_updated, strategy_name="sma_crossover", confidence=0.9)

        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT ticker, signal, signal_strength, confidence FROM signals")
            ).fetchall()
        assert rows == [("AAA.NS", -1, 0.9, 0.9)]
    finally:
        engine.dispose()


def test_equal_weight_benchmark_and_daily_signals_to_allocator_end_to_end(tmp_path):
    db_config = _seed_price_db(tmp_path)
    engine = create_db_engine(db_config)
    try:
        price_repo = PriceRepository(QueryExecutor(engine))

        # 1. Equal-weight Buy-and-Hold benchmark
        bench = compute_equal_weight_benchmark(
            price_repo, ["LIQ_A.NS", "LIQ_B.NS"], "2025-01-01", "2025-12-31"
        )
        assert bench is not None
        assert bench["cumulative_return"] > 0.15
        assert "composite_risk_adjusted" in bench

        # 2. Liquidity filter drops THIN.NS (turnover ~ 2,000) and keeps LIQ_A / LIQ_B
        liquid = filter_liquid_tickers(
            price_repo, ["LIQ_A.NS", "LIQ_B.NS", "THIN.NS"], min_median_turnover=1_000_000.0
        )
        assert liquid == ["LIQ_A.NS", "LIQ_B.NS"]

        # 3. Seed validated params in strategy_params (uncapped trend hold so active position reaches allocator)
        params_repo = StrategyParamsRepository(engine)
        params_repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={
                "short_window": 5,
                "long_window": 20,
                "long_only": True,
                "take_profit_pct": None,
            },
            train_start="2020-01-01",
            train_end="2024-12-31",
            val_score=1.25,
        )
    finally:
        engine.dispose()

    # 4. Run daily signals pipeline (persists into signals table)
    signals_df, weights, sectors, closes = generate_daily_signals(
        db_config=db_config,
        strategy_names=["sma_crossover"],
        tickers=["LIQ_A.NS", "LIQ_B.NS", "THIN.NS"],
        lookback_days=1000,
        min_median_turnover=1_000_000.0,
        persist_signals=True,
    )
    assert set(signals_df["ticker"]) == {"LIQ_A.NS", "LIQ_B.NS"}
    assert weights["sma_crossover"] == 1.25

    # Re-running same day is idempotent (no duplicate key error)
    generate_daily_signals(
        db_config=db_config,
        strategy_names=["sma_crossover"],
        tickers=["LIQ_A.NS", "LIQ_B.NS"],
        lookback_days=1000,
        persist_signals=True,
    )

    engine = create_db_engine(db_config)
    try:
        with engine.connect() as conn:
            saved_count = conn.execute(text("SELECT COUNT(*) FROM signals")).scalar()
        assert saved_count == 2
        vols, latest_closes = compute_trailing_volatility_and_close(
            PriceRepository(QueryExecutor(engine)), ["LIQ_A.NS", "LIQ_B.NS"]
        )
    finally:
        engine.dispose()

    # 5. Feed directly into SignalStrengthAllocator
    alloc = SignalStrengthAllocator(AllocationConfig(capital=500_000.0, min_conviction=0.0))
    orders = alloc.allocate(
        signals_df,
        strategy_weights=weights,
        volatilities=vols,
        sectors=sectors,
        close_prices=latest_closes,
    )
    assert not orders.empty
    assert (orders["action"] == "BUY").all()
    assert (orders["target_weight"] <= 0.10 + 1e-9).all()


def test_daily_signals_factors_and_market_regime_throttle(tmp_path):
    from src.pipelines.daily_signals import compute_latest_market_regime

    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'factor_daily.db'}")
    engine = create_db_engine(db_config)
    dates = pd.bdate_range("2025-01-01", periods=300)
    rng = np.random.default_rng(17)
    rows = []
    for i in range(6):
        tk = f"F{i}.NS"
        px = 100.0 * np.cumprod(1.0 + rng.normal(0.0005 + i * 0.0002, 0.012, len(dates)))
        for dt, c in zip(dates, px):
            rows.append(
                {
                    "ticker": tk,
                    "date": dt.strftime("%Y-%m-%d"),
                    "open": float(c * 0.998),
                    "high": float(c * 1.01),
                    "low": float(c * 0.99),
                    "close": float(c),
                    "volume": 500_000,
                    "data_source": "yfinance",
                }
            )
    with engine.begin() as conn:
        pd.DataFrame(rows).to_sql("daily_prices", conn, index=False)

    regime = compute_latest_market_regime(
        PriceRepository(QueryExecutor(engine)), [f"F{i}.NS" for i in range(6)]
    )
    engine.dispose()

    assert regime["regime"] in {"BULL_CALM", "CHOPPY_CAUTION", "CRISIS_DEFENSIVE"}
    assert 0.25 <= regime["exposure_multiplier"] <= 1.0

    sig_df, weights, _, _ = generate_daily_signals(
        db_config=db_config,
        strategy_names=[],
        tickers=[f"F{i}.NS" for i in range(6)],
        lookback_days=1000,
        persist_signals=True,
        include_factors=True,
        factor_weight=3.0,
    )
    from src.factors.cross_sectional import PRODUCTION_FACTORS

    assert not sig_df.empty
    expected_factor_strats = {f"factor_{f}" for f in PRODUCTION_FACTORS}
    assert expected_factor_strats <= set(sig_df["strategy_name"])
    for fname in expected_factor_strats:
        assert weights[fname] == 3.0
