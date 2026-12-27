"""High-ROI CI hardening: registry invariants, causality, schemas, goldens, and multiprocessing."""

import json
import multiprocessing
import pickle
from datetime import datetime, timedelta, timezone
from multiprocessing.pool import Pool as MultiprocessingPool

import numpy as np
import pandas as pd
import pytest
from hyperopt import hp
from sqlalchemy import text

import src.collectors.price_collector as price_collector_mod
import src.optimizer.strategy_optimizer as strategy_optimizer_mod
import src.pipelines.daily_signals as daily_signals
import src.pipelines.optimize as optimize
import src.pipelines.validate_ensemble as validate_ensemble_mod
import src.pipelines.validate_significance as validate_significance_mod
from src.allocator import AllocationConfig, SignalStrengthAllocator
from src.collectors.price_collector import CORPORATE_ACTIONS_TABLE_SQL
from src.config import settings
from src.data import (
    PipelineRunTracker,
    PriceRepository,
    QueryExecutor,
    StrategyParamsRepository,
)
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors import (
    CROSS_SECTIONAL_FACTORS,
    PRODUCTION_FACTORS,
    CrossSectionalFactorEngine,
)
from src.optimizer import search_space as search_space_mod
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.pipelines.optimize import FAST_STRATEGY_REGISTRY
from src.strategies.base_strat import BaseStrategy
from src.strategies.risk_management import RiskManager


# ---------------------------------------------------------------------------
# 1. Registry, search-space, OOS, and CLI alignment invariants
# ---------------------------------------------------------------------------
def test_canonical_factor_search_space_and_pipeline_default_invariants():
    assert isinstance(PRODUCTION_FACTORS, tuple) and PRODUCTION_FACTORS
    assert len(set(PRODUCTION_FACTORS)) == len(PRODUCTION_FACTORS)
    assert set(PRODUCTION_FACTORS) <= set(CROSS_SECTIONAL_FACTORS)
    assert daily_signals.PRODUCTION_FACTORS is PRODUCTION_FACTORS
    assert validate_ensemble_mod.PRODUCTION_FACTORS is PRODUCTION_FACTORS

    canonical_specs = {
        "macd": ("macd_strat_search_space", "mcad_strat_search_space"),
        "volatility_breakout": (
            "volatility_breakout_strat_search_space",
            "volatality_breakout_strat_search_space",
        ),
        "volatility_squeeze": (
            "volatility_squeeze_strat_search_space",
            "volatality_squeeze_strat_search_space",
        ),
    }
    for strategy_name, (attr_name, legacy_name) in canonical_specs.items():
        assert not hasattr(search_space_mod, legacy_name)
        assert isinstance(getattr(search_space_mod, attr_name), dict)
        spec = FAST_STRATEGY_REGISTRY[strategy_name]
        assert spec.search_space_attr == attr_name
        cls, space = spec.load()
        assert issubclass(cls, BaseStrategy)
        assert space is getattr(search_space_mod, attr_name)

    assert settings.OOS_END == "2026-12-24"
    assert validate_ensemble_mod.OOS_END == settings.OOS_END
    assert optimize._parse_args(["--all-fast"]).oos_end == settings.OOS_END
    assert validate_significance_mod._parse_args([]).n_trials == 30


# ---------------------------------------------------------------------------
# 2. Universal zero-future-leak causality across 28 strategies + 12 factors
# ---------------------------------------------------------------------------
class _PanelPriceRepo:
    def __init__(self, panel: pd.DataFrame) -> None:
        self._panel = panel.sort_index()

    def get_historical_prices(
        self,
        tickers,
        lookback=None,
        data_source="yfinance",
        from_date=None,
        to_date=None,
        columns=None,
    ) -> pd.DataFrame:
        del data_source, columns
        tks = [tickers] if isinstance(tickers, str) else list(tickers)
        df = self._panel[self._panel.index.get_level_values("ticker").isin(tks)].copy()
        date_idx = df.index.get_level_values("date")
        if from_date is not None:
            df = df[date_idx >= pd.to_datetime(from_date)]
        if to_date is not None:
            df = df[df.index.get_level_values("date") <= pd.to_datetime(to_date)]
        if lookback is not None and not (from_date or to_date):
            df = df.groupby(level="ticker", group_keys=False).tail(int(lookback))
        if isinstance(tickers, str) and isinstance(df.index, pd.MultiIndex):
            return df.xs(tickers, level="ticker")
        return df


def _causality_panel(n_days: int = 320, n_tickers: int = 4) -> pd.DataFrame:
    rng = np.random.default_rng(601)
    dates = pd.bdate_range("2023-01-02", periods=n_days)
    frames = []
    for i, ticker in enumerate(("AAA.NS", "BBB.NS", "CCC.NS", "DDD.NS")[:n_tickers]):
        drift = 0.0002 + 0.00012 * i
        vol = 0.012 + 0.0025 * i
        close = (100.0 + 20.0 * i) * np.exp(
            np.cumsum(rng.normal(drift, vol, n_days))
        )
        prev_close = np.r_[close[0], close[:-1]]
        open_px = prev_close * (1.0 + rng.normal(0.0, 0.001, n_days))
        high = np.maximum(open_px, close) * (
            1.0 + np.abs(rng.normal(0.004, 0.002, n_days))
        )
        low = np.minimum(open_px, close) * (
            1.0 - np.abs(rng.normal(0.004, 0.002, n_days))
        )
        volume = rng.integers(200_000, 900_000, n_days).astype(float)
        frames.append(
            pd.DataFrame(
                {
                    "ticker": ticker,
                    "date": dates,
                    "open": open_px,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                }
            )
        )
    return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def _perturb_after_cutoff(panel: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    out = panel.copy()
    date_idx = out.index.get_level_values("date")
    future = date_idx > cutoff
    count = int(future.sum())
    assert count > 0
    # Alternating large positive/negative price shifts and volume spikes after cutoff.
    scale = np.where(np.arange(count) % 3 == 0, 1.85, np.where(np.arange(count) % 3 == 1, 0.45, 1.25))
    price_cols = ["open", "high", "low", "close"]
    out.loc[future, price_cols] = (
        out.loc[future, price_cols].to_numpy(dtype=float) * scale[:, None]
    )
    out.loc[future, "volume"] = out.loc[future, "volume"].to_numpy(dtype=float) * (
        1.0 + (np.arange(count) % 4) * 2.5
    )
    return out


def _through_cutoff(df: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    if isinstance(df.index, pd.MultiIndex):
        date_name = "date" if "date" in df.index.names else df.index.names[-1]
        dates = pd.to_datetime(df.index.get_level_values(date_name))
        return df.loc[np.asarray(dates <= cutoff)]
    if isinstance(df.index, pd.DatetimeIndex):
        return df.loc[df.index <= cutoff]
    if "date" in df.columns:
        dates = pd.to_datetime(df["date"])
        return df.loc[np.asarray(dates <= cutoff)]
    raise AssertionError("Output frame has no date index or date column")


def _assert_frames_identical(left: pd.DataFrame, right: pd.DataFrame, label: str) -> None:
    assert not left.empty, f"{label}: empty pre-cutoff output"
    assert not right.empty, f"{label}: empty pre-cutoff output after perturbation"
    pd.testing.assert_frame_equal(
        left,
        right,
        check_exact=False,
        rtol=1e-10,
        atol=1e-12,
    )


def test_universal_zero_future_leak_causality_all_strategies_and_factors(tmp_path):
    panel = _causality_panel()
    dates = panel.index.get_level_values("date").unique().sort_values()
    cutoff = pd.Timestamp(dates[-25])
    perturbed = _perturb_after_cutoff(panel, cutoff)
    tickers = sorted(panel.index.get_level_values("ticker").unique().tolist())
    start_str = pd.Timestamp(dates[0]).strftime("%Y-%m-%d")
    end_str = pd.Timestamp(dates[-1]).strftime("%Y-%m-%d")

    base_repo = _PanelPriceRepo(panel)
    pert_repo = _PanelPriceRepo(perturbed)
    for name, spec in FAST_STRATEGY_REGISTRY.items():
        cls, _ = spec.load()
        # Default Coppock needs ~461 bars (14m ROC + 168d WMA); shorten periods so the
        # full 28-strategy causality sweep stays compact while still exercising its math.
        params = (
            {"roc1_months": 2, "roc2_months": 1, "wma_lookback": 1}
            if name == "coppock_curve"
            else {}
        )
        base_out = cls(price_repo=base_repo, params=params).generate_signals(
            tickers, start_date=start_str, end_date=end_str
        )
        pert_out = cls(price_repo=pert_repo, params=params).generate_signals(
            tickers, start_date=start_str, end_date=end_str
        )
        _assert_frames_identical(
            _through_cutoff(base_out, cutoff),
            _through_cutoff(pert_out, cutoff),
            name,
        )

    factor_engine = CrossSectionalFactorEngine()
    sectors = {ticker: ("IT", "Financials", "Energy", "Pharma")[i % 4] for i, ticker in enumerate(tickers)}
    price_factors = [f for f in CROSS_SECTIONAL_FACTORS if f != "fundamental_quality_value"]
    assert len(price_factors) == 11
    base_panels = factor_engine.compute_price_factors(
        panel, sectors=sectors, factors=price_factors
    )
    pert_panels = factor_engine.compute_price_factors(
        perturbed, sectors=sectors, factors=price_factors
    )
    assert set(base_panels) == set(price_factors)
    for factor_name in price_factors:
        _assert_frames_identical(
            _through_cutoff(base_panels[factor_name], cutoff),
            _through_cutoff(pert_panels[factor_name], cutoff),
            factor_name,
        )

    # Fundamental quality/value factor on a temp SQLite DB with PIT statement data.
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'causality_factors.db'}")
    db_engine = create_db_engine(db_config)
    try:
        with db_engine.begin() as conn:
            bs_rows, inc_rows, cf_rows = [], [], []
            for i, ticker in enumerate(tickers):
                bs_rows.append(
                    {
                        "ticker": ticker,
                        "date": "2022-03-31",
                        "total_assets": 1000.0 + 150.0 * i,
                        "total_debt": 120.0 + 30.0 * i,
                        "ordinary_shares_number": 80.0 + 10.0 * i,
                        "data_source": "yfinance",
                    }
                )
                inc_rows.append(
                    {
                        "ticker": ticker,
                        "date": "2022-03-31",
                        "gross_profit": 320.0 + 25.0 * i,
                        "net_income": 80.0 + 12.0 * i,
                        "total_revenue": 700.0 + 40.0 * i,
                        "operating_income": 120.0 + 18.0 * i,
                        "data_source": "yfinance",
                    }
                )
                cf_rows.append(
                    {
                        "ticker": ticker,
                        "date": "2022-03-31",
                        "operating_cash_flow": 150.0 + 17.0 * i,
                        "free_cash_flow": 110.0 + 13.0 * i,
                        "data_source": "yfinance",
                    }
                )
            pd.DataFrame(bs_rows).to_sql("balance_sheet", conn, index=False)
            pd.DataFrame(inc_rows).to_sql("income_statement", conn, index=False)
            pd.DataFrame(cf_rows).to_sql("cash_flow", conn, index=False)

        base_close = panel["close"].unstack("ticker").sort_index()
        pert_close = perturbed["close"].unstack("ticker").sort_index()
        no_splits = pd.DataFrame(columns=["ticker", "ex_date", "action_type", "value"])
        base_fund = factor_engine.compute_fundamental_quality_value(
            db_engine,
            base_close,
            raw_close_wide=base_close,
            splits_df=no_splits,
        )
        pert_fund = factor_engine.compute_fundamental_quality_value(
            db_engine,
            pert_close,
            raw_close_wide=pert_close,
            splits_df=no_splits,
        )
        _assert_frames_identical(
            _through_cutoff(base_fund, cutoff),
            _through_cutoff(pert_fund, cutoff),
            "fundamental_quality_value",
        )
    finally:
        db_engine.dispose()


# ---------------------------------------------------------------------------
# 3. Production schema, legacy migration, corporate actions/raw_close, provenance
# ---------------------------------------------------------------------------
_LEGACY_STRATEGY_PARAMS_SQL = """
CREATE TABLE strategy_params (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_name VARCHAR(100) NOT NULL,
    scope_type VARCHAR(30) NOT NULL,
    scope_value VARCHAR(100) NOT NULL,
    params_json TEXT NOT NULL,
    train_start DATE NOT NULL,
    train_end DATE NOT NULL,
    val_start DATE,
    val_end DATE,
    train_score FLOAT,
    val_score FLOAT,
    oos_score FLOAT,
    metrics_json TEXT,
    is_active INTEGER DEFAULT 1,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(strategy_name, scope_type, scope_value, train_end)
)
"""


def test_real_schema_legacy_migration_provenance_and_actions(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'real_schema.db'}")
    engine = create_db_engine(db_config)
    with engine.begin() as conn:
        conn.execute(text(_LEGACY_STRATEGY_PARAMS_SQL))
        conn.execute(text(price_collector_mod._DAILY_PRICES_TABLE_SQL))
        conn.execute(text(CORPORATE_ACTIONS_TABLE_SQL))
        conn.execute(
            text(
                """
                INSERT INTO strategy_params
                (strategy_name, scope_type, scope_value, params_json,
                 train_start, train_end, train_score, is_active)
                VALUES ('legacy_strat', 'market_cap', 'large_cap', '{"window": 10}',
                        '2016-01-01', '2023-12-31', 1.0, 1)
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO daily_prices
                (date, open, high, low, close, raw_close, volume, ticker, data_source)
                VALUES ('2026-12-24', 49, 51, 48, 50, 100, 1000, 'AAA.NS', 'yfinance')
                """
            )
        )
        conn.execute(
            text(
                """
                INSERT INTO corporate_actions
                (ticker, ex_date, action_type, value, data_source, updated_at)
                VALUES ('AAA.NS', '2026-12-01', 'split', 2.0, 'yfinance', '2026-12-01')
                """
            )
        )
    engine.dispose()

    # Recreate through production bootstrap: applies production indexes to existing tables.
    engine = create_db_engine(db_config)
    try:
        with engine.connect() as conn:
            daily_indexes = {
                r[0]
                for r in conn.execute(
                    text(
                        "SELECT name FROM sqlite_master "
                        "WHERE type='index' AND tbl_name='daily_prices'"
                    )
                )
            }
            assert {"idx_daily_prices_ticker_date", "idx_daily_prices_date"} <= daily_indexes
            daily_cols = {
                r[1] for r in conn.execute(text("PRAGMA table_info(daily_prices)"))
            }
            assert "raw_close" in daily_cols
            action_cols = {
                r[1]
                for r in conn.execute(text("PRAGMA table_info(corporate_actions)"))
            }
            assert {
                "ticker",
                "ex_date",
                "action_type",
                "value",
                "data_source",
                "updated_at",
            } <= action_cols
            action_pk = [
                r[1]
                for r in conn.execute(text("PRAGMA table_info(corporate_actions)"))
                if r[5] > 0
            ]
            assert action_pk == ["ticker", "ex_date", "action_type"]

        params_repo = StrategyParamsRepository(engine)
        with engine.connect() as conn:
            migrated_cols = {
                r[1]
                for r in conn.execute(text("PRAGMA table_info(strategy_params)"))
            }
            assert {
                "val_excess_composite",
                "code_sha",
                "data_as_of",
                "run_id",
                "seed",
                "max_evals",
                "n_trials",
                "trial_sr_std",
            } <= migrated_cols
            assert conn.execute(
                text(
                    "SELECT COUNT(*) FROM sqlite_master "
                    "WHERE type='index' AND name='idx_strategy_params_lookup'"
                )
            ).scalar() == 1
        assert len(params_repo.list_active_params("legacy_strat")) == 1

        params_repo.save_params(
            strategy_name="provenance_strat",
            scope_type="market_cap",
            scope_value="large_cap",
            params={"window": 20},
            train_start="2016-01-01",
            train_end="2023-12-31",
            val_start="2024-01-01",
            val_end="2025-06-30",
            val_score=1.2,
            val_excess_composite=0.4,
            code_sha="deadbeef",
            data_as_of="2026-12-24",
            run_id="run-schema-1",
            seed=42,
            max_evals=30,
            n_trials=30,
            trial_sr_std=0.18,
        )
        saved = params_repo.list_active_params("provenance_strat")
        assert len(saved) == 1
        row = saved.iloc[0]
        assert row["code_sha"] == "deadbeef"
        assert row["data_as_of"] == "2026-12-24"
        assert row["run_id"] == "run-schema-1"
        assert int(row["seed"]) == 42
        assert int(row["n_trials"]) == 30
        assert np.isclose(float(row["trial_sr_std"]), 0.18)
        assert np.isclose(float(row["val_excess_composite"]), 0.4)

        repo = PriceRepository(QueryExecutor(engine))
        prices = repo.get_historical_prices("AAA.NS", columns=["close", "raw_close"])
        assert np.isclose(prices.iloc[0]["close"], 50.0)
        assert np.isclose(prices.iloc[0]["raw_close"], 100.0)
        actions = repo.get_corporate_actions("AAA.NS", action_type="split")
        assert len(actions) == 1
        assert actions.iloc[0]["value"] == 2.0
        assert pd.Timestamp(actions.iloc[0]["ex_date"]) == pd.Timestamp("2026-12-01")

        with PipelineRunTracker(
            engine,
            "ci_contract",
            code_sha="abc123",
            data_as_of="2026-12-24",
            run_id="run-success",
        ) as tracker:
            tracker.summary["rows"] = 4
        with pytest.raises(RuntimeError, match="boom"):
            with PipelineRunTracker(engine, "ci_fail", run_id="run-fail"):
                raise RuntimeError("boom")

        with engine.connect() as conn:
            success = conn.execute(
                text(
                    "SELECT status, finished_at, code_sha, data_as_of, summary_json "
                    "FROM pipeline_runs WHERE run_id='run-success'"
                )
            ).fetchone()
            failure = conn.execute(
                text(
                    "SELECT status, finished_at, summary_json FROM pipeline_runs "
                    "WHERE run_id='run-fail'"
                )
            ).fetchone()
        assert success[0] == "success" and success[1] is not None
        assert success[2] == "abc123" and success[3] == "2026-12-24"
        assert json.loads(success[4])["rows"] == 4
        assert failure[0] == "failed" and failure[1] is not None
        assert "boom" in json.loads(failure[2])["error"]
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 4. Deterministic golden fixtures: RiskManager, PerformanceEvaluator, Allocator
# ---------------------------------------------------------------------------
def test_deterministic_golden_risk_performance_and_allocator():
    dates = pd.bdate_range("2024-01-01", periods=5)
    ohlc = pd.DataFrame(
        {
            "open": [100.0, 102.0, 103.0, 100.0, 100.0],
            "high": [101.0, 105.0, 104.0, 101.0, 101.0],
            "low": [99.0, 102.0, 102.0, 99.0, 99.0],
            "close": [100.0, 104.0, 103.0, 100.0, 100.0],
            "signal": [1, 1, 1, 0, 0],
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_atr=1.0,
        trailing_stop_atr=0.5,
        atr_period=1,
        take_profit_pct=None,
        execution_lag=1,
        fill_price="next_open",
        slippage_pct=0.001,
        transaction_cost_pct=0.001,
    )
    rm_out = rm.apply(ohlc)
    assert rm_out["position"].tolist() == [0, 1, 0, 0, 0]
    assert rm_out["target_position"].tolist() == [1, 1, 0, 0, 0]
    assert rm_out["exit_type"].tolist() == ["none", "none", "trailing_stop", "none", "none"]
    assert rm_out["mtm_return"].iloc[1] == pytest.approx(0.017572697731815135, rel=1e-9)
    assert rm_out["mtm_return"].iloc[2] == pytest.approx(-0.016394230769230744, rel=1e-9)
    assert rm_out["return"].iloc[2] == pytest.approx(0.0008903761007310607, rel=1e-9)

    metrics = PerformanceEvaluator.compute_single_asset_metrics(rm_out)
    assert metrics["cumulative_return"] == pytest.approx(0.0016410249512610608, rel=1e-9)
    assert metrics["active_days"] == 2.0
    assert metrics["win_rate"] == pytest.approx(0.5, rel=1e-12)
    assert metrics["sharpe_ratio"] == pytest.approx(0.17938401083811853, rel=1e-9)
    assert metrics["sortino_ratio"] == pytest.approx(0.2894476836551095, rel=1e-9)
    assert metrics["num_trades"] == 1.0

    # ATR stop-loss path (trailing disabled) must fill at the breached stop (or gap open).
    stop_ohlc = ohlc.copy()
    stop_ohlc.loc[dates[2], ["open", "high", "low", "close"]] = [103.0, 104.0, 99.0, 100.0]
    stop_rm = RiskManager(
        stop_loss_atr=1.0,
        trailing_stop_atr=0.0,
        atr_period=1,
        take_profit_pct=None,
        execution_lag=1,
        fill_price="next_open",
        slippage_pct=0.001,
        transaction_cost_pct=0.001,
    )
    stop_out = stop_rm.apply(stop_ohlc)
    assert stop_out["exit_type"].tolist()[2] == "stop_loss"
    assert stop_out["return"].iloc[2] == pytest.approx(-0.021529568323925385, rel=1e-9)

    signals = pd.DataFrame(
        [
            {"ticker": "A.NS", "strategy_name": "s", "signal": 1, "signal_strength": 1.0},
            {"ticker": "B.NS", "strategy_name": "s", "signal": 1, "signal_strength": 0.8},
            {"ticker": "C.NS", "strategy_name": "s", "signal": 1, "signal_strength": 0.6},
        ]
    )
    sectors = {"A.NS": "IT", "B.NS": "IT", "C.NS": "Pharma"}
    vols = {"A.NS": 0.20, "B.NS": 0.20, "C.NS": 0.20}
    closes = {"A.NS": 100.0, "B.NS": 200.0, "C.NS": 50.0}

    alloc_sector = SignalStrengthAllocator(
        AllocationConfig(
            capital=1_000_000.0,
            min_conviction=0.2,
            max_positions=2,
            max_position_weight=0.30,
            max_sector_weight=0.25,
            max_gross_exposure=0.50,
        )
    )
    out_sector = alloc_sector.allocate(
        signals,
        strategy_weights={"s": 1.0},
        volatilities=vols,
        sectors=sectors,
        close_prices=closes,
    ).set_index("ticker")
    assert set(out_sector.index) == {"A.NS", "C.NS"}
    assert np.allclose(
        out_sector.loc[["A.NS", "C.NS"], "target_weight"].to_numpy(),
        [0.25, 0.25],
    )
    assert out_sector["target_weight"].sum() == pytest.approx(0.50, abs=1e-9)
    assert out_sector.loc["A.NS", "est_shares"] == 2500
    assert out_sector.loc["C.NS", "est_shares"] == 4999

    alloc_pos = SignalStrengthAllocator(
        AllocationConfig(
            capital=1_000_000.0,
            min_conviction=0.2,
            max_positions=3,
            max_position_weight=0.20,
            max_sector_weight=0.50,
            max_gross_exposure=0.50,
        )
    )
    out_pos = alloc_pos.allocate(
        signals[signals["ticker"].isin(["A.NS", "C.NS"])],
        strategy_weights={"s": 1.0},
        volatilities=vols,
        sectors=sectors,
        close_prices=closes,
    ).set_index("ticker")
    assert np.allclose(
        out_pos.loc[["A.NS", "C.NS"], "target_weight"].to_numpy(),
        [0.20, 0.20],
    )
    assert (out_pos["target_weight"] <= 0.20 + 1e-9).all()

    # Vol-target de-levering is an exposure multiplier applied after gross-exposure scaling.
    alloc_vol = SignalStrengthAllocator(
        AllocationConfig(
            capital=1_000_000.0,
            min_conviction=0.2,
            max_positions=2,
            max_position_weight=1.0,
            max_sector_weight=1.0,
            max_gross_exposure=0.50,
            target_portfolio_vol=0.05,
            assumed_avg_correlation=0.0,
        )
    )
    vol_signals = signals[signals["ticker"].isin(["A.NS", "B.NS"])].copy()
    vol_signals["signal_strength"] = 1.0
    out_vol = alloc_vol.allocate(
        vol_signals,
        strategy_weights={"s": 1.0},
        volatilities=vols,
        sectors=sectors,
        close_prices=closes,
    )
    assert np.allclose(
        out_vol["target_weight"].to_numpy(),
        [0.1767766952966369, 0.1767766952966369],
        rtol=1e-9,
    )
    assert out_vol["target_weight"].sum() == pytest.approx(
        0.3535533905932738, rel=1e-9
    )


# ---------------------------------------------------------------------------
# 5. Multiprocessing optimizer (n_jobs=2) pickling + fold aggregation
# ---------------------------------------------------------------------------
class _MPDeterministicStrategy(BaseStrategy):
    def generate_signals(
        self,
        ticker,
        start_date=None,
        end_date=None,
        initial_position=0,
        latest_only=False,
    ) -> pd.DataFrame:
        tickers = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.bdate_range(start_date or "2024-01-01", end_date or "2024-03-31")
        step = int(self.params.get("step", 2))
        frames = []
        for tk in tickers:
            base = np.linspace(100.0, 112.0, len(dates))
            positions = ((np.arange(len(dates)) // step) % 2).astype(int)
            frames.append(
                pd.DataFrame(
                    {
                        "ticker": tk,
                        "date": dates,
                        "close": base,
                        "signal": positions,
                        "position": positions,
                    }
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


class _PicklingInlinePool:
    """Exercises the n_jobs=2 Pool path with pickle round-trips (no OS semaphores)."""

    instances: list["_PicklingInlinePool"] = []

    def __init__(self, processes=None):
        self.processes = processes
        self.map_calls = 0
        self.closed = False
        self.terminated = False
        _PicklingInlinePool.instances.append(self)

    def map(self, func, iterable):
        self.map_calls += 1
        # Real Pool workers receive tasks via pickle; reproduce that contract here.
        worker = pickle.loads(pickle.dumps(func))
        return [worker(item) for item in iterable]

    def close(self):
        self.closed = True

    def join(self):
        return None

    def terminate(self):
        self.terminated = True


def test_optimizer_n_jobs_2_pickles_worker_and_aggregates_folds(
    tmp_path, monkeypatch
):
    real_pool_allowed = True
    try:
        probe = multiprocessing.Pool(processes=1)
        probe.close()
        probe.join()
    except (OSError, PermissionError):
        # Sandboxed environments without POSIX semaphore permission still exercise
        # the n_jobs=2 branch through an in-process pickle-roundtrip pool.
        real_pool_allowed = False
        _PicklingInlinePool.instances = []
        monkeypatch.setattr(strategy_optimizer_mod, "Pool", _PicklingInlinePool)
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'mp.db'}")
    search_space = {"step": hp.choice("step", [2, 3])}
    base_kwargs = dict(
        strategy_class=_MPDeterministicStrategy,
        db_config=db_config,
        search_space=search_space,
        tickers=["AAA.NS"],
        start_date="2024-01-01",
        end_date="2024-03-31",
        cv_folds=2,
        purge_days=0,
        min_trades=1,
        max_evals=2,
        artifacts_dir=tmp_path / "artifacts",
    )
    with StrategyOptimizer(**base_kwargs, n_jobs=2) as parallel_opt:
        parallel_step2 = parallel_opt.walk_forward_cv({"step": 2})[0]
        parallel_step3 = parallel_opt.walk_forward_cv({"step": 3})[0]
        assert parallel_opt._pool is not None
        pool = parallel_opt._pool
        if real_pool_allowed:
            assert isinstance(pool, MultiprocessingPool)
        else:
            assert isinstance(pool, _PicklingInlinePool)
            assert pool.processes == 2
            assert pool.map_calls == 2  # two distinct param evals, two folds each
    assert parallel_step2 is not None and parallel_step3 is not None
    assert parallel_step2["num_trades"] >= 2
    if not real_pool_allowed:
        assert pool.closed and not pool.terminated

    with StrategyOptimizer(**base_kwargs, n_jobs=1) as sequential_opt:
        sequential_metrics = sequential_opt.walk_forward_cv({"step": 2})[0]
    assert sequential_metrics is not None
    for key in ("composite_risk_adjusted", "cumulative_return", "num_trades"):
        assert parallel_step2[key] == pytest.approx(
            sequential_metrics[key], rel=1e-12, abs=1e-12
        )


# ---------------------------------------------------------------------------
# 6. Significance audit: stored trial metadata, defaults, and CLI output
# ---------------------------------------------------------------------------
def test_significance_audit_uses_stored_trials_and_cli_writes_report(
    tmp_path, monkeypatch
):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'sig.db'}")
    engine = create_db_engine(db_config)
    try:
        with engine.begin() as conn:
            conn.execute(text(price_collector_mod._DAILY_PRICES_TABLE_SQL))
            dates = pd.bdate_range("2023-10-02", periods=130)
            close = 100.0 + np.linspace(0.0, 12.0, len(dates)) + 4.0 * np.sin(
                np.arange(len(dates)) / 5.0
            )
            rows = [
                {
                    "date": d,
                    "open": c * 0.999,
                    "high": c * 1.01,
                    "low": c * 0.99,
                    "close": c,
                    "raw_close": c,
                    "volume": 100000.0,
                    "ticker": "AAA.NS",
                    "data_source": "yfinance",
                }
                for d, c in zip(dates, close)
            ]
            pd.DataFrame(rows).to_sql("daily_prices", conn, index=False, if_exists="append")
        repo = StrategyParamsRepository(engine)
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={
                "short_window": 5,
                "long_window": 15,
                "long_only": True,
                "stop_loss_pct": 0.5,
                "take_profit_pct": None,
                "trailing_stop_pct": None,
            },
            train_start="2023-10-02",
            train_end="2023-12-29",
            val_start="2024-01-02",
            val_end="2024-03-29",
            val_score=1.1,
            n_trials=30,
            trial_sr_std=0.17,
        )
    finally:
        engine.dispose()

    captured = {}
    real_dsr = validate_significance_mod.deflated_sharpe_ratio

    def _capture_dsr(returns, **kwargs):
        captured.update(kwargs)
        return real_dsr(returns, **kwargs)

    monkeypatch.setattr(
        validate_significance_mod, "deflated_sharpe_ratio", _capture_dsr
    )
    result = validate_significance_mod.run_significance_audit(
        db_config=db_config,
        scope_type_filter="global",
        strategies_filter=["sma_crossover"],
        start_date="2024-01-02",
        end_date="2024-03-29",
        n_trials=12,
        block_size=2,
        n_bootstrap=80,
    )
    assert not result.empty
    assert captured["n_trials"] == 30
    assert captured["trial_sr_std"] == pytest.approx(0.17)
    assert {"verdict", "q_alpha_fdr", "p_alpha_holm"}.issubset(result.columns)

    # CLI main path writes the report and returns the same frame.
    monkeypatch.setattr(
        validate_significance_mod, "run_significance_audit", lambda **kwargs: result
    )
    out_csv = tmp_path / "hypothesis_report.csv"
    cli_result = validate_significance_mod.main(
        ["--scope-type", "global", "--output-csv", str(out_csv)]
    )
    assert cli_result is result
    assert out_csv.exists() and not pd.read_csv(out_csv).empty

    # Empty-result CLI branch and helper edge paths.
    monkeypatch.setattr(
        validate_significance_mod,
        "run_significance_audit",
        lambda **kwargs: pd.DataFrame(),
    )
    assert validate_significance_mod.main([]).empty
    assert validate_significance_mod._extract_signals_dict(pd.DataFrame()) == {}
    single = pd.DataFrame({"close": [1.0, 2.0]})
    assert list(validate_significance_mod._extract_signals_dict(single)) == ["SINGLE"]
    multi = pd.DataFrame(
        {"close": [1.0, 2.0]},
        index=pd.MultiIndex.from_tuples(
            [("AAA.NS", pd.Timestamp("2024-01-01")), ("BBB.NS", pd.Timestamp("2024-01-01"))]
        ),
    )
    extracted = validate_significance_mod._extract_signals_dict(multi)
    assert set(extracted) == {"AAA.NS", "BBB.NS"}


# ---------------------------------------------------------------------------
# 7. Fundamental helper / split reconciliation edge branches
# ---------------------------------------------------------------------------
def test_fundamental_utils_enrichment_currency_and_split_edges():
    from src.data import fundamental_utils as fu

    assert fu.is_financial_sector(None) is False
    assert fu.is_financial_sector(123) is False  # type: ignore[arg-type]
    assert fu.is_financial_sector(" Banking & Finance ") is True
    assert fu.is_financial_sector("IT Services") is False

    assert np.isnan(
        fu.coalesce_columns(pd.DataFrame({"x": [1.0]}), "total_revenue").iloc[0]
    )
    assert fu.coalesce_columns(pd.DataFrame({"x": [3.0]}), "y", aliases=("x",)).iloc[0] == 3.0

    assert fu.enrich_statement_columns(None) is None  # type: ignore[arg-type]
    assert fu.enrich_statement_columns(pd.DataFrame()).empty

    existing = pd.DataFrame(
        {
            "gross_profit": [np.nan],
            "total_revenue": [100.0],
            "cost_of_revenue": [60.0],
            "total_debt": [np.nan],
            "long_term_debt": [30.0],
            "short_term_debt": [10.0],
            "ebitda": [np.nan],
            "operating_income": [20.0],
            "depreciation_and_amortization": [-5.0],
            "diluted_eps": [np.nan],
            "net_income": [10.0],
            "ordinary_shares_number": [100.0],
            "free_cash_flow": [np.nan],
            "operating_cash_flow": [12.0],
            "capital_expenditure": [-2.0],
        }
    )
    enriched = fu.enrich_statement_columns(existing)
    assert enriched.at[0, "gross_profit"] == 40.0
    assert enriched.at[0, "total_debt"] == 40.0
    assert enriched.at[0, "ebitda"] == 25.0
    assert enriched.at[0, "diluted_eps"] == pytest.approx(0.1)
    assert enriched.at[0, "free_cash_flow"] == 10.0

    derived = pd.DataFrame(
        {
            "operating_revenue": [90.0],
            "revenue": [80.0],
            "cost_of_revenue": [30.0],
            "operating_income": [15.0],
            "reconciled_depreciation": [-3.0],
            "net_income": [6.0],
            "share_issued": [50.0],
            "long_term_debt": [12.0],
            "short_term_debt": [3.0],
            "operating_cash_flow": [9.0],
            "capital_expenditure": [-1.0],
        }
    )
    derived_out = fu.enrich_statement_columns(derived)
    assert derived_out.at[0, "total_revenue"] == 90.0
    assert derived_out.at[0, "gross_profit"] == 60.0
    assert derived_out.at[0, "total_debt"] == 15.0
    assert derived_out.at[0, "ebitda"] == 18.0
    assert derived_out.at[0, "diluted_eps"] == pytest.approx(0.12)
    assert derived_out.at[0, "free_cash_flow"] == 8.0

    nan_debt = fu.enrich_statement_columns(pd.DataFrame({"total_debt": [np.nan]}))
    assert np.isnan(nan_debt.at[0, "total_debt"])
    assert fu.expand_wanted_columns(["total_revenue", "unknown"]) >= {
        "total_revenue",
        "operating_revenue",
        "revenue",
        "unknown",
    }

    assert fu.detect_currency_mismatches(None) == set()  # type: ignore[arg-type]
    assert fu.detect_currency_mismatches(pd.DataFrame()) == set()
    assert (
        fu.detect_currency_mismatches(
            pd.DataFrame({"currency": ["INR"], "financialcurrency": ["USD"]})
        )
        == set()
    )
    assert (
        fu.detect_currency_mismatches(
            pd.DataFrame({"ticker": ["A.NS"], "currency": ["INR"]})
        )
        == set()
    )
    idx_info = pd.DataFrame(
        {
            "currency": ["inr", None, "USD"],
            "financialcurrency": ["USD", "USD", "USD"],
        },
        index=pd.Index(["A.NS", "B.NS", "C.NS"], name="ticker"),
    )
    assert fu.detect_currency_mismatches(idx_info) == {"A.NS"}

    class _FundRepo:
        def __init__(self, result=None, fail=False):
            self.result = result
            self.fail = fail

        def get_company_info(self, tickers):
            if self.fail:
                raise RuntimeError("info unavailable")
            return self.result

    info = pd.DataFrame(
        {"ticker": ["A.NS", "B.NS"], "x": [1, 2]}
    )
    assert fu.filter_currency_mismatches(None, None, []) is None  # type: ignore[arg-type]
    empty = pd.DataFrame()
    assert fu.filter_currency_mismatches(empty, None, []).empty
    assert fu.filter_currency_mismatches(info, None, []) is info
    assert fu.filter_currency_mismatches(info, _FundRepo(fail=True), []) is info
    assert fu.filter_currency_mismatches(info, _FundRepo(None), []) is info
    assert fu.filter_currency_mismatches(info, _FundRepo(pd.DataFrame()), []) is info
    same = pd.DataFrame(
        {"ticker": ["A.NS"], "currency": ["INR"], "financialcurrency": ["INR"]}
    )
    assert fu.filter_currency_mismatches(info, _FundRepo(same), []) is info
    mismatch_a = pd.DataFrame(
        {"ticker": ["A.NS"], "currency": ["INR"], "financialcurrency": ["USD"]}
    )
    filtered_a = fu.filter_currency_mismatches(info, _FundRepo(mismatch_a), [])
    assert filtered_a["ticker"].tolist() == ["B.NS"]
    mismatch_b = pd.DataFrame(
        {"ticker": ["B.NS"], "currency": ["INR"], "financialcurrency": ["USD"]}
    )
    series_info = pd.Series({"currency": "INR", "financialcurrency": "USD"})
    filtered = fu.filter_currency_mismatches(
        info, _FundRepo(series_info), ["B.NS"]
    )
    assert filtered["ticker"].tolist() == ["A.NS"]
    mi_info = info.assign(date=["2024-01-01", "2024-01-01"]).set_index(
        ["ticker", "date"]
    )
    filtered_mi = fu.filter_currency_mismatches(mi_info, _FundRepo(mismatch_b), [])
    assert filtered_mi.index.tolist() == [("A.NS", "2024-01-01")]
    assert fu.filter_currency_mismatches(
        pd.DataFrame({"x": [1.0]}), _FundRepo(series_info), "B.NS"
    ).empty
    assert fu.filter_currency_mismatches(
        pd.DataFrame({"x": [1.0]}), _FundRepo(series_info), ["B.NS"]
    ) is not None

    aware = pd.Series(
        pd.to_datetime(["2024-01-01 10:00", "bad"], utc=True, errors="coerce")
    )
    normalized = fu._normalize_utc_naive_dates(aware)
    assert normalized.iloc[0] == pd.Timestamp("2024-01-01")
    assert pd.isna(normalized.iloc[1])
    idx_dates = fu._normalize_utc_naive_dates(
        pd.DatetimeIndex(["2024-01-01"], tz="UTC")
    )
    assert idx_dates.iloc[0] == pd.Timestamp("2024-01-01")

    assert fu._normalize_split_events(None).empty
    raw_events = pd.DataFrame(
        {
            "action_type": ["Split", "dividend", "split", "split"],
            "factor": ["2:1", "3:1", "bad", "1:0"],
            "split_date": ["2024-06-01", "2024-06-01", "2024-06-01", "2024-06-01"],
        }
    )
    norm_events = fu._normalize_split_events(raw_events)
    assert len(norm_events) == 1 and norm_events.iloc[0]["value"] == 2.0
    assert fu._normalize_split_events(
        pd.DataFrame({"action_type": ["dividend"], "value": [1.0], "ex_date": ["2024-06-01"]})
    ).empty
    assert fu._normalize_split_events(
        pd.DataFrame({"action_type": ["split"], "ex_date": ["2024-06-01"]})
    ).empty

    split_dates = pd.Series([pd.Timestamp("2024-01-01"), pd.Timestamp("2024-06-02")])
    empty_events = pd.DataFrame(columns=["ticker", "ex_date", "value"])
    assert fu._split_factor_series(empty_events, split_dates).tolist() == [1.0, 1.0]
    one_event = pd.DataFrame(
        {"ticker": ["A.NS"], "ex_date": [pd.Timestamp("2024-06-01")], "value": [2.0]}
    )
    assert fu._split_factor_series(one_event, split_dates, ticker="Z.NS").tolist() == [1.0, 1.0]
    assert fu._split_factor_series(one_event, split_dates, ticker="A.NS").tolist() == [2.0, 1.0]

    series_prices = pd.Series([100.0, 200.0], index=split_dates, name="A.NS")
    assert fu.compute_split_only_close(
        series_prices,
        pd.DataFrame({"ticker": ["A.NS"], "ex_date": ["2024-06-01"], "value": [2.0]}),
    ).tolist() == [50.0, 200.0]
    unnamed = pd.Series([100.0, 200.0], index=split_dates)
    assert fu.compute_split_only_close(
        unnamed,
        pd.DataFrame({"ticker": ["A.NS"], "ex_date": ["2024-06-01"], "value": [2.0]}),
    ).tolist() == [50.0, 200.0]
    assert fu.compute_split_only_close(series_prices, None).tolist() == [100.0, 200.0]
    wide = pd.DataFrame(
        {"A.NS": [100.0, 200.0], "B.NS": [100.0, 200.0]}, index=split_dates
    )
    mixed_events = pd.DataFrame(
        {
            "ticker": ["A.NS", None, "C.NS"],
            "ex_date": ["2024-06-01", "2024-06-01", "2024-06-01"],
            "value": [2.0, 3.0, 2.0],
        }
    )
    mixed_out = fu.compute_split_only_close(wide, mixed_events)
    assert mixed_out["A.NS"].tolist() == [50.0, 200.0]
    assert mixed_out["B.NS"].tolist() == [100.0, 200.0]
    no_ticker_events = pd.DataFrame({"ex_date": ["2024-06-01"], "value": [2.0]})
    no_ticker_out = fu.compute_split_only_close(wide, no_ticker_events)
    assert no_ticker_out["B.NS"].tolist() == [50.0, 200.0]
    assert fu.compute_split_only_close(wide, None).equals(wide)

    events = pd.DataFrame(
        {
            "ticker": ["A.NS", "B.NS", "D.NS", "E.NS", "F.NS", "G.NS"],
            "ex_date": ["2024-06-01"] * 6,
            "value": [2.0] * 6,
        }
    )
    stmt = pd.DataFrame(
        {
            "ticker": ["A.NS", "A.NS", "B.NS", "D.NS", "E.NS", "G.NS", "F.NS"],
            "date": [
                "2023-12-31",
                "2024-06-02",
                "2024-01-31",
                "2024-02-01",
                "2024-02-02",
                "2024-02-03",
                "2024-07-01",
            ],
            "ordinary_shares_number": [50.0, 100.0, 100.0, 100.0, 0.0, 100.0, 100.0],
            "diluted_eps": [10.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0],
        }
    )
    original = stmt.copy()
    reconciled = fu.reconcile_split_adjusted_shares(
        stmt,
        events,
        reference_shares={"D.NS": 10.0, "E.NS": 10.0, "G.NS": 100.0, "F.NS": 100.0},
    )
    assert stmt.equals(original)
    by_ticker = reconciled.assign(ticker=reconciled["ticker"]).reset_index(drop=True)
    a_rows = by_ticker[by_ticker["ticker"] == "A.NS"]
    assert a_rows.iloc[0]["ordinary_shares_number"] == 100.0
    assert a_rows.iloc[0]["diluted_eps"] == 5.0
    assert a_rows.iloc[1]["ordinary_shares_number"] == 100.0
    for tk in ("B.NS", "D.NS", "E.NS"):
        row = by_ticker[by_ticker["ticker"] == tk].iloc[0]
        assert pd.isna(row["ordinary_shares_number"])
        assert pd.isna(row["diluted_eps"])
        assert bool(row["split_basis_quarantined"]) is True
    for tk in ("F.NS", "G.NS"):
        row = by_ticker[by_ticker["ticker"] == tk].iloc[0]
        assert row["ordinary_shares_number"] == 100.0
        assert row["diluted_eps"] == 5.0
        assert bool(row["split_basis_quarantined"]) is False

    assert fu.reconcile_split_adjusted_shares(
        pd.DataFrame({"foo": [1]}), events
    )["split_basis_quarantined"].tolist() == [False]
    empty_stmt = fu.reconcile_split_adjusted_shares(pd.DataFrame(), events)
    assert empty_stmt.empty and "split_basis_quarantined" in empty_stmt.columns
    no_event_stmt = fu.reconcile_split_adjusted_shares(stmt, None)
    assert not no_event_stmt["split_basis_quarantined"].any()
    plain = fu.reconcile_split_adjusted_shares(
        pd.DataFrame({"ordinary_shares_number": [100.0], "diluted_eps": [5.0]}),
        no_ticker_events,
    )
    assert plain["ordinary_shares_number"].iloc[0] == 100.0
    mi_stmt = pd.DataFrame(
        {"ordinary_shares_number": [25.0], "diluted_eps": [10.0]},
        index=pd.MultiIndex.from_tuples(
            [("A.NS", pd.Timestamp("2023-12-31"))], names=["ticker", "date"]
        ),
    )
    mi_out = fu.reconcile_split_adjusted_shares(
        mi_stmt, events[events["ticker"] == "A.NS"], reference_shares={"A.NS": 50.0}
    )
    assert mi_out["ordinary_shares_number"].iloc[0] == 50.0
    assert mi_out["diluted_eps"].iloc[0] == 5.0

    prices = pd.DataFrame(
        {
            "date": split_dates.to_list(),
            "ticker": ["A.NS", "A.NS"],
            "close": [95.0, 190.0],
            "raw_close": [100.0, 200.0],
        }
    )
    split_df = pd.DataFrame(
        {"ticker": ["A.NS"], "ex_date": ["2024-06-01"], "value": [2.0]}
    )
    assert fu.prepare_valuation_prices(pd.DataFrame()).empty
    no_raw = prices.drop(columns="raw_close")
    assert fu.prepare_valuation_prices(no_raw, split_df).equals(no_raw)
    prepared = fu.prepare_valuation_prices(prices, split_df)
    assert prepared["close"].tolist() == [50.0, 200.0]
    mi_prices = prices.set_index(["ticker", "date"])
    assert fu.prepare_valuation_prices(mi_prices, split_df)["close"].tolist() == [
        50.0,
        200.0,
    ]
    single = pd.DataFrame(
        {"raw_close": [100.0, 200.0], "ticker": ["A.NS", "A.NS"]}, index=split_dates
    )
    assert fu.prepare_valuation_prices(single, split_df)["close"].tolist() == [50.0, 200.0]
    single_no_ticker = single.drop(columns="ticker")
    assert fu.prepare_valuation_prices(
        single_no_ticker, split_df.drop(columns="ticker")
    )["close"].tolist() == [50.0, 200.0]


# ---------------------------------------------------------------------------
# 8. Price collector retry / extraction / validation edge branches
# ---------------------------------------------------------------------------
def test_price_collector_retry_extract_actions_and_validation(tmp_path, monkeypatch):
    import src.collectors.price_collector as pc_mod
    from src.collectors.price_collector import PriceCollector

    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'pc_edges.db'}"))
    try:
        pc = PriceCollector(engine)
        sleeps = []

        def _fake_sleep(seconds):
            sleeps.append(seconds)

        monkeypatch.setattr(pc_mod.time, "sleep", _fake_sleep)
        attempts = {"n": 0}

        def _flaky_download(**kwargs):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise ConnectionError("temporary")
            return pd.DataFrame({"ok": [1]})

        monkeypatch.setattr(pc_mod.yf, "download", _flaky_download)
        retried = pc._download_with_retry(max_attempts=2, base_backoff=0.01, tickers=["A"])
        assert len(retried) == 1 and len(sleeps) == 1
        attempts["n"] = 0
        assert len(pc._download_with_retry(max_attempts=2, base_backoff=0.0, tickers=["A"])) == 1
        assert len(sleeps) == 1

        def _always_fail(**kwargs):
            raise ConnectionError("down")

        monkeypatch.setattr(pc_mod.yf, "download", _always_fail)
        with pytest.raises(ConnectionError, match="down"):
            pc._download_with_retry(max_attempts=1, base_backoff=0.0, tickers=["A"])
        monkeypatch.setattr(pc_mod.yf, "download", _flaky_download)

        assert pc._extract_ticker_frame(None, "A").empty  # type: ignore[arg-type]
        assert pc._extract_ticker_frame(pd.DataFrame(), "A").empty
        cols0 = pd.MultiIndex.from_product([["A", "B"], ["Open", "Close"]])
        batch0 = pd.DataFrame(
            [[np.nan, np.nan, 5.0, 6.0], [1.0, 2.0, 3.0, 4.0]], columns=cols0
        )
        extracted0 = pc._extract_ticker_frame(batch0, "A")
        assert len(extracted0) == 1 and extracted0.iloc[0]["Open"] == 1.0
        cols1 = pd.MultiIndex.from_product([["Open", "Close"], ["A", "B"]])
        batch1 = pd.DataFrame([[1.0, 2.0, 3.0, 4.0]], columns=cols1)
        assert len(pc._extract_ticker_frame(batch1, "A")) == 1
        assert pc._extract_ticker_frame(batch0, "C").empty
        flat = pd.DataFrame({"Open": [np.nan, 2.0], "Close": [np.nan, 3.0]})
        assert len(pc._extract_ticker_frame(flat, "A")) == 1

        assert pc._extract_corporate_actions(pd.DataFrame(), "A").empty
        tz_idx = pd.DatetimeIndex(
            ["2024-01-02", "2024-06-01", "2024-07-01"], tz="UTC"
        )
        tz_data = pd.DataFrame(
            {"Dividends": [0.0, 1.5, 0.0], "Stock Splits": [0.0, 0.0, 2.0]},
            index=tz_idx,
        )
        acts = pc._extract_corporate_actions(tz_data, "A")
        assert len(acts) == 2
        assert set(acts["action_type"]) == {"dividend", "split"}
        date_col_data = pd.DataFrame(
            {
                "Date": ["2024-01-02", "2024-02-01"],
                "dividends": [0.0, 2.0],
                "stock_splits": [0.0, 0.0],
            }
        )
        assert len(pc._extract_corporate_actions(date_col_data, "A")) == 1
        lower_date_data = pd.DataFrame(
            {"date": ["2024-01-02"], "Dividends": [1.0]}
        )
        assert len(pc._extract_corporate_actions(lower_date_data, "A")) == 1
        no_dates = pd.DataFrame({"Dividends": [1.0]}, index=[0])
        assert len(pc._extract_corporate_actions(no_dates, "A")) == 1
        assert pc._extract_corporate_actions(pd.DataFrame({"Other": [1.0]}), "A").empty
        with engine.begin() as conn:
            pc._upsert_corporate_actions(conn, "A.NS", None, replace=True)

        history = pd.DataFrame(
            {
                "Open": [100.0, 102.0],
                "High": [101.0, 105.0],
                "Low": [99.0, 101.0],
                "Close": [100.0, 104.0],
                "Adj Close": [90.0, 93.6],
                "Volume": [1000.0, 1200.0],
                "Dividends": [0.0, 0.0],
                "Stock Splits": [0.0, 0.0],
            },
            index=pd.DatetimeIndex(["2024-01-02", "2024-01-03"], tz="UTC"),
        )
        processed = pc._process_price_data(history, "A.NS")
        assert processed["raw_close"].tolist() == [100.0, 104.0]
        assert processed["close"].tolist() == pytest.approx([90.0, 93.6])
        assert pc._process_price_data(pd.DataFrame(), "A.NS").empty
        lower_adj = pd.DataFrame(
            {
                "date": ["2024-01-02", "2024-01-03"],
                "open": [100.0, 102.0],
                "high": [101.0, 105.0],
                "low": [99.0, 101.0],
                "close": [100.0, 104.0],
                "adj_close": [90.0, 93.6],
                "volume": [1000.0, 1200.0],
            }
        )
        proc_lower = pc._process_price_data(lower_adj, "A.NS")
        assert proc_lower["close"].tolist() == pytest.approx([90.0, 93.6])
        unnamed_index = pd.DataFrame(
            {
                "Open": [100.0],
                "High": [101.0],
                "Low": [99.0],
                "Close": [100.0],
                "Volume": [1000.0],
            },
            index=pd.DatetimeIndex(["2024-01-02"]),
        )
        assert len(pc._process_price_data(unnamed_index, "A.NS")) == 1
        no_close = pd.DataFrame(
            {
                "date": ["2024-01-02"],
                "open": [100.0],
                "high": [101.0],
                "low": [99.0],
                "volume": [1000.0],
            }
        )
        assert pc._process_price_data(no_close, "A.NS").empty

        assert pc._adjusted_close_series(pd.DataFrame()).empty
        assert pc._adjusted_close_series(
            pd.DataFrame({"Adj Close": [1.0]})
        ).iloc[0] == 1.0
        assert pc._adjusted_close_series(
            pd.DataFrame({"adj_close": [2.0]})
        ).iloc[0] == 2.0
        assert pc._adjusted_close_series(pd.DataFrame({"Close": [3.0]})).iloc[0] == 3.0
        assert pc._adjusted_close_series(pd.DataFrame({"close": [4.0]})).iloc[0] == 4.0
        assert np.isnan(
            pc._adjusted_close_series(pd.DataFrame({"x": [1.0]})).iloc[0]
        )

        dates = pd.bdate_range("2024-01-01", periods=14)
        dfv = pd.DataFrame(
            {
                "date": dates,
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
                "volume": 1000.0,
            }
        )
        dfv.loc[0, "close"] = np.nan
        dfv.loc[1, ["high", "low"]] = [98.0, 99.0]
        dfv.loc[2, "open"] = 0.0
        dfv.loc[3, "close"] = 108.0
        dfv.loc[4, "close"] = 100.4
        dfv.loc[4, "high"] = 100.3
        dfv.loc[5, "close"] = 98.8
        dfv.loc[5, "low"] = 99.0
        dfv.loc[6, "volume"] = 1_000_000.0
        dfv.loc[7, ["open", "high", "low", "close"]] = [150.0, 155.0, 145.0, 150.0]
        clean = pc._validate_price_data(dfv, "A.NS")
        assert len(clean) == 10
        assert pd.Timestamp(dates[0]) not in set(clean["date"])
        assert clean.loc[clean["date"] == dates[4], "high"].iloc[0] == 100.4
        assert clean.loc[clean["date"] == dates[5], "low"].iloc[0] == 98.8
        assert clean.loc[clean["date"] == dates[6], "volume"].iloc[0] == 1_000_000.0
        assert pd.Timestamp(dates[7]) in set(clean["date"])
        all_bad = dfv.copy()
        all_bad["close"] = np.nan
        assert pc._validate_price_data(all_bad, "A.NS").empty

        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS daily_prices"))
        assert pc._get_latest_price_bar("daily_prices", "A.NS") is None
        assert pc.find_jump_anomalies().empty
        with engine.begin() as conn:
            conn.execute(text(pc_mod._DAILY_PRICES_TABLE_SQL))
        assert pc._get_latest_price_bar("daily_prices", "A.NS") is None
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO daily_prices (date, close, ticker, data_source) "
                    "VALUES ('2024-01-02', 100.0, 'A.NS', 'yfinance')"
                )
            )
        latest = pc._get_latest_price_bar("daily_prices", "A.NS")
        assert latest is not None and latest[1] == 100.0
        pc._delete_existing_data("daily_prices", "A.NS")
        pc._delete_existing_data("no_such_table", "A.NS")
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 9. Price collector fetch / refresh / backfill batching branches
# ---------------------------------------------------------------------------
def test_price_collector_fetch_refresh_and_backfill_branches(tmp_path, monkeypatch):
    import src.collectors.price_collector as pc_mod
    from src.collectors.price_collector import PriceCollector

    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'pc_batch.db'}"))
    try:
        pc = PriceCollector(engine)
        monkeypatch.setattr(pc_mod.time, "sleep", lambda seconds: None)
        with engine.begin() as conn:
            conn.execute(text(pc_mod._DAILY_PRICES_TABLE_SQL))
            conn.execute(text(CORPORATE_ACTIONS_TABLE_SQL))

        def _history(close=(100.0, 101.0), tz=True):
            idx = pd.date_range(
                "2024-01-02", periods=len(close), freq="B", tz="UTC" if tz else None
            )
            return pd.DataFrame(
                {
                    "Open": [c - 1 for c in close],
                    "High": [c + 1 for c in close],
                    "Low": [c - 2 for c in close],
                    "Close": list(close),
                    "Volume": 1000.0,
                    "Dividends": 0.0,
                    "Stock Splits": 0.0,
                },
                index=idx,
            )

        class _FakeStock:
            def __init__(self, data):
                self._data = data

            def history(self, **kwargs):
                return self._data.copy()

        stock_data = {"data": _history()}
        monkeypatch.setattr(pc_mod.yf, "Ticker", lambda ticker: _FakeStock(stock_data["data"]))

        # fetch_and_save: up-to-date early return, tz-aware incremental success,
        # empty history, all-invalid processing, and error propagation.
        monkeypatch.setattr(
            pc,
            "_get_latest_date",
            lambda table, ticker: datetime.now(timezone.utc).replace(tzinfo=None)
            + timedelta(days=5),
        )
        pc.fetch_and_save("A.NS")
        monkeypatch.setattr(
            pc, "_get_latest_date", lambda table, ticker: datetime(2024, 1, 1)
        )
        stock_data["data"] = _history(tz=True)
        pc.fetch_and_save("A.NS")
        assert (
            pd.read_sql_query(
                "SELECT COUNT(*) AS n FROM daily_prices WHERE ticker='A.NS'",
                engine,
            )["n"].iloc[0]
            == 2
        )
        stock_data["data"] = pd.DataFrame()
        pc.fetch_and_save("A.NS")
        invalid = _history()
        invalid["Close"] = np.nan
        stock_data["data"] = invalid
        pc.fetch_and_save("A.NS")
        monkeypatch.setattr(
            pc,
            "_get_latest_date",
            lambda table, ticker: (_ for _ in ()).throw(RuntimeError("db fail")),
        )
        with pytest.raises(RuntimeError, match="db fail"):
            pc.fetch_and_save("A.NS")

        # refresh_data: empty, invalid processing, valid replace, and raised errors.
        monkeypatch.setattr(
            pc, "_get_latest_date", lambda table, ticker: datetime(2024, 1, 1)
        )
        stock_data["data"] = pd.DataFrame()
        pc.refresh_data("A.NS")
        stock_data["data"] = invalid
        pc.refresh_data("A.NS")
        stock_data["data"] = _history(tz=False)
        pc.refresh_data("A.NS")
        monkeypatch.setattr(
            pc_mod.yf,
            "Ticker",
            lambda ticker: (_ for _ in ()).throw(RuntimeError("ticker fail")),
        )
        with pytest.raises(RuntimeError, match="ticker fail"):
            pc.refresh_data("A.NS")
        monkeypatch.setattr(pc_mod.yf, "Ticker", lambda ticker: _FakeStock(_history()))

        # backfill validation / error / success paths.
        assert pc.backfill_raw_close_and_actions([]) == ([], {})
        with pytest.raises(ValueError):
            pc.backfill_raw_close_and_actions(["A"], batch_size=0)
        monkeypatch.setattr(
            pc,
            "_download_with_retry",
            lambda **kwargs: (_ for _ in ()).throw(RuntimeError("net")),
        )
        ok, errs = pc.backfill_raw_close_and_actions(["NET"], batch_size=1, pause_seconds=0)
        assert ok == [] and "NET" in errs

        idx_tz = pd.date_range("2024-01-02", periods=2, freq="B", tz="UTC")
        backfill_batch = pd.DataFrame(
            {
                ("GOOD", "Open"): [100.0, 101.0],
                ("GOOD", "Close"): [101.0, 102.0],
                ("NOCLOSE", "Open"): [10.0, 11.0],
                ("RAISE", "Close"): [50.0, 51.0],
            },
            index=idx_tz,
        )
        orig_actions = pc._extract_corporate_actions

        def _actions_or_fail(data, ticker):
            if ticker == "RAISE":
                raise RuntimeError("actions failed")
            return orig_actions(data, ticker)

        monkeypatch.setattr(pc, "_extract_corporate_actions", _actions_or_fail)
        monkeypatch.setattr(pc, "_download_with_retry", lambda **kwargs: backfill_batch)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO daily_prices (date, close, ticker, data_source) "
                    "VALUES ('2024-01-02', 95.0, 'GOOD', 'yfinance')"
                )
            )
        ok, errs = pc.backfill_raw_close_and_actions(
            ["GOOD", "EMPTY", "NOCLOSE", "RAISE"],
            batch_size=1,
            pause_seconds=0.01,
        )
        assert ok == ["GOOD"]
        assert set(errs) == {"EMPTY", "NOCLOSE", "RAISE"}
        raw = pd.read_sql_query(
            "SELECT raw_close FROM daily_prices WHERE ticker='GOOD' AND date='2024-01-02'",
            engine,
        )
        assert raw["raw_close"].iloc[0] == 101.0

        # refresh_data_batch: empty/error/success/empty-warning/invalid-warning branches.
        assert pc.refresh_data_batch([]) == ([], {})
        with pytest.raises(ValueError):
            pc.refresh_data_batch(["A"], batch_size=0)
        monkeypatch.setattr(
            pc,
            "_download_with_retry",
            lambda **kwargs: (_ for _ in ()).throw(RuntimeError("net2")),
        )
        ok, errs = pc.refresh_data_batch(["NET2"], batch_size=1, pause_seconds=0)
        assert ok == [] and "NET2" in errs
        refresh_batch = pd.DataFrame(
            {
                ("GOOD2", "Open"): [10.0, 11.0],
                ("GOOD2", "High"): [12.0, 13.0],
                ("GOOD2", "Low"): [9.0, 10.0],
                ("GOOD2", "Close"): [11.0, 12.0],
                ("GOOD2", "Volume"): [1000.0, 1100.0],
                ("BAD2", "Open"): [1.0, np.nan],
                ("BAD2", "High"): [1.0, np.nan],
                ("BAD2", "Low"): [1.0, np.nan],
                ("BAD2", "Close"): [np.nan, np.nan],
                ("BAD2", "Volume"): [1.0, np.nan],
            },
            index=idx_tz,
        )
        monkeypatch.setattr(
            pc, "_download_with_retry", lambda **kwargs: refresh_batch
        )
        ok, errs = pc.refresh_data_batch(
            ["GOOD2", "BAD2", "EMPTY"], batch_size=2, pause_seconds=0.01
        )
        assert ok == ["GOOD2"]
        assert set(errs) == {"BAD2", "EMPTY"}

        # fetch_and_save_batch guard rails and simple failure paths.
        assert pc.fetch_and_save_batch([]) == ([], {})
        with pytest.raises(ValueError):
            pc.fetch_and_save_batch(["A"], batch_size=0)
        monkeypatch.setattr(
            pc, "_get_latest_price_bar", lambda table, ticker: None
        )
        ok, errs = pc.fetch_and_save_batch(["FULL"], batch_size=1, pause_seconds=0)
        assert ok == [] and "FULL" in errs
        monkeypatch.setattr(
            pc,
            "_get_latest_price_bar",
            lambda table, ticker: (
                datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=5),
                100.0,
            )
            if ticker == "FRESH"
            else (_ for _ in ()).throw(RuntimeError("prep fail")),
        )
        ok, errs = pc.fetch_and_save_batch(
            ["FRESH", "PREPERR"], batch_size=1, pause_seconds=0
        )
        assert ok == ["FRESH"]
        assert "PREPERR" in errs

        # Legacy daily_prices schema migration adds raw_close in place.
        legacy_engine = create_db_engine(
            DatabaseConfig(url=f"sqlite:///{tmp_path / 'pc_legacy.db'}")
        )
        try:
            with legacy_engine.begin() as conn:
                conn.execute(
                    text(
                        "CREATE TABLE daily_prices (date DATETIME, close FLOAT, "
                        "ticker VARCHAR, data_source VARCHAR)"
                    )
                )
            legacy_pc = PriceCollector(legacy_engine)
            legacy_pc._ensure_raw_close_schema()
            with legacy_engine.connect() as conn:
                cols = {
                    row[1]
                    for row in conn.execute(text("PRAGMA table_info(daily_prices)"))
                }
            assert "raw_close" in cols
        finally:
            legacy_engine.dispose()
    finally:
        engine.dispose()


def test_calmar_excess_over_rf_blocks_cash_hiding_exploit():
    """Cash-hiding strategy earning < 6.5% T-bill Rf with tiny DD must have negative Calmar."""
    from src.config.settings import INDIA_RISK_FREE_RATE_ANNUAL
    from src.optimizer.hypothesis_testing import evaluate_ensemble_significance
    from src.optimizer.performance_evaluator import PerformanceEvaluator

    dates = pd.bdate_range("2024-01-01", periods=368)
    rf_daily = (1.0 + INDIA_RISK_FREE_RATE_ANNUAL) ** (1.0 / 252.0) - 1.0
    # 99% idle cash earning Rf, plus one -0.54% losing trade (replicates volume_breakout mid_cap)
    rets = pd.Series(rf_daily, index=dates, dtype=float)
    rets.iloc[100] = -0.0054
    bnh = pd.Series(0.001, index=dates, dtype=float)

    m = PerformanceEvaluator._calculate_metrics_from_returns(rets)
    assert m["annualized_return"] < INDIA_RISK_FREE_RATE_ANNUAL
    assert m["sharpe_ratio"] < 0.0
    assert m["calmar_ratio"] < 0.0
    assert m["composite_risk_adjusted"] < 0.0

    ens = evaluate_ensemble_significance(rets, bnh, n_trials=1, n_bootstrap=50)
    assert ens["calmar"] < 0.0


def test_mlflow_metric_name_sanitizes_ampersand_tickers(tmp_path):
    """Tickers containing '&' (e.g., M&M.NS) must not fail MLflow metric logging."""
    import mlflow
    from src.optimizer.performance_evaluator import PerformanceEvaluator

    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'mlflow_amp.db'}")
    dates = pd.bdate_range("2024-01-01", periods=90)
    df = pd.DataFrame(
        {
            "close": np.linspace(100.0, 120.0, len(dates)),
            "position": np.ones(len(dates)),
        },
        index=dates,
    )
    with mlflow.start_run() as run:
        metrics = PerformanceEvaluator.compute_single_asset_metrics(
            df, ticker_name="M&M.NS"
        )
    assert metrics["cumulative_return"] > 0.0
    client = mlflow.tracking.MlflowClient()
    logged_keys = set(client.get_run(run.info.run_id).data.metrics.keys())
    assert "asset_M_M.NS_sharpe_ratio" in logged_keys

