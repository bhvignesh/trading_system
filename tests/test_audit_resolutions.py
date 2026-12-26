# trading_system/tests/test_audit_resolutions.py

"""Comprehensive offline regression suite verifying resolved audit issues #19-#28 and #30-#42."""

from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
from hyperopt import hp
from sqlalchemy import text

import main as root_main
from src.allocator import AllocationConfig, SignalStrengthAllocator
from src.collectors.base_collector import BaseCollector
from src.collectors.price_collector import PriceCollector
from src.collectors.statements_collector import StatementsCollector
from src.collectors.universe_collector import UniverseCollector, _clean_optional_str
from src.config import settings as app_settings
from src.data import (
    FundamentalsRepository,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    TTLCache,
)
from src.data.fundamental_utils import detect_currency_mismatches, enrich_statement_columns
from src.data.returns import compute_safe_returns
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.database.remove_duplicates import clean_duplicate_dates
from src.factors import CrossSectionalFactorEngine, RegimeConfig, compute_market_regime
from src.optimizer.hypothesis_testing import (
    block_bootstrap_excess_test,
    circular_shift_timing_test,
    deflated_sharpe_ratio,
    newey_west_alpha_test,
)
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.search_space import (
    donchian_channel_strat_search_space,
    enhanced_market_pressure_strat_search_space,
)
from src.optimizer.sensitivity_analyzer import SensitivityAnalyzer
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.pipelines.daily_signals import _extract_latest_rows
from src.pipelines.optimize import FAST_STRATEGY_REGISTRY
from src.pipelines.validate_ensemble import simulate_factor_portfolio
from src.strategies.advanced.pairs_trading_strat import PairsTradingStrategy
from src.strategies.base_strat import BaseStrategy
from src.strategies.volatility.bollinger_bands_strat import BollingerBandsStrategy
from src.strategies.volatility.keltner_channel_strat import KeltnerChannelStrategy
from src.strategies.mean_reversion.relative_strength_index_strat import RSIStrategy
from src.strategies.breakout.cup_and_handle_strat import CupAndHandleStrategy
from src.strategies.breakout.triangle_breakout_strat import TriangleBreakout
from src.strategies.risk_management import RiskManager
from src.strategies.trend_following.aroon_strat import AroonStrategy
from src.strategies.trend_following.choppiness_index import ChoppinessIndexStrategy
from src.strategies.trend_following.donchian_channel_strat import DonchianChannelStrategy
from src.strategies.trend_following.ichimoku_cloud_strat import IchimokuCloudStrategy
from src.strategies.value.deep_value_strat import DeepValueStrategy
from src.strategies.value.insider_activist_strat import InsiderActivistInvestorStrategy
from src.strategies.value.net_net_strat import NetNetStrategy
from src.strategies.value.piotroski_f_score_strat import PiotroskiFScoreStrategy
from src.strategies.value.small_cap_value_strat import SmallCapValueScreenerStrategy
from src.strategies.volatility.atr_trailing_stops_strat import ATRTrailingStops
from src.strategies.volatility.garch_strat import GARCHModel
from src.strategies.volatility.volatility_squeeze_strat import VolatilitySqueezeStrategy


class _InMemPriceRepo:
    def __init__(self, df: pd.DataFrame) -> None:
        self._df = df.sort_index()

    def get_historical_prices(
        self, tickers, lookback=None, from_date=None, to_date=None, **kwargs
    ) -> pd.DataFrame:
        tks = [tickers] if isinstance(tickers, str) else list(tickers)
        df = self._df[self._df.index.get_level_values("ticker").isin(tks)].copy()
        if from_date is not None:
            df = df[df.index.get_level_values("date") >= pd.to_datetime(from_date)]
        if to_date is not None:
            df = df[df.index.get_level_values("date") <= pd.to_datetime(to_date)]
        if lookback is not None and lookback > 0 and not df.empty:
            df = df.groupby(level="ticker", group_keys=False).tail(int(lookback))
        if isinstance(tickers, str) and isinstance(df.index, pd.MultiIndex):
            return df.xs(tickers, level="ticker")
        return df


def _make_ohlcv_panel(
    tickers=("AAA.NS", "BBB.NS"),
    start="2023-01-02",
    periods=320,
    scale=100.0,
    seed=7,
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range(start, periods=periods)
    frames = []
    for i, tk in enumerate(tickers):
        drift = 0.0004 + 0.0002 * i
        wave = 0.06 * np.sin(np.linspace(0, 14 + i, periods))
        rets = rng.normal(drift, 0.014, size=periods)
        close = (scale * (1.0 + 0.3 * i)) * np.exp(np.cumsum(rets) + wave)
        frames.append(
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates,
                    "open": close * (1.0 + rng.uniform(-0.004, 0.004, size=periods)),
                    "high": close * (1.0 + rng.uniform(0.005, 0.02, size=periods)),
                    "low": close * (1.0 - rng.uniform(0.005, 0.02, size=periods)),
                    "close": close,
                    "volume": rng.integers(100_000, 1_000_000, size=periods).astype(float),
                }
            )
        )
    return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"]).sort_index()


# ---------------------------------------------------------------------------
# #19 & #40: Inclusive 26-char SQLite DATETIME bounds & clean WAL pragma setup
# ---------------------------------------------------------------------------
def test_issue_19_and_40_inclusive_26char_to_date_and_wal_mode(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'dt26.db'}")
    engine = create_db_engine(db_config)
    try:
        with engine.connect() as conn:
            mode = conn.execute(text("PRAGMA journal_mode")).scalar()
            assert str(mode).lower() == "wal"

        rows = pd.DataFrame(
            [
                {
                    "ticker": "RELIANCE.NS",
                    "date": f"2025-03-{day:02d} 00:00:00.000000",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.0 + day,
                    "volume": 1000,
                    "data_source": "yfinance",
                }
                for day in (10, 11, 12)
            ]
        )
        with engine.begin() as conn:
            rows.to_sql("daily_prices", conn, index=False)

        repo = PriceRepository(QueryExecutor(engine))
        out = repo.get_historical_prices(
            "RELIANCE.NS", from_date="2025-03-10", to_date="2025-03-12"
        )
        assert len(out) == 3
        assert pd.Timestamp("2025-03-12") in out.index
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #20 & #21: RiskManager exact MTM, gap-through stops, short formula, and cap
# ---------------------------------------------------------------------------
def test_issue_20_and_21_risk_manager_gap_short_and_portfolio_cap():
    dates = pd.bdate_range("2025-01-01", periods=5)
    # Short at close=100 on bar 0; bar 1 gaps UP open=115 above 5% stop (105) -> fills at open=115!
    df = pd.DataFrame(
        {
            "open": [100.0, 115.0, 115.0, 115.0, 115.0],
            "high": [100.0, 116.0, 116.0, 116.0, 116.0],
            "low": [100.0, 114.0, 114.0, 114.0, 114.0],
            "close": [100.0, 115.0, 115.0, 115.0, 115.0],
            "signal": [-1, 0, 0, 0, 0],
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_pct=0.05,
        take_profit_pct=None,
        slippage_pct=0.0,
        transaction_cost_pct=0.0,
        execution_lag=0,
    )
    res = rm.apply(df)
    assert res["exit_type"].iloc[1] == "stop_loss"
    # Exact short return at gap open=115: 1 - 115/100 = -0.15 (NOT -0.05!)
    assert np.isclose(res["return"].iloc[1], -0.15, atol=1e-9)
    assert np.isclose(np.prod(1.0 + res["mtm_return"].to_numpy()) - 1.0, -0.15, atol=1e-9)

    # Portfolio weight cap: 1 active ticker out of 12 must be capped at 0.10 weight (not 100%)
    sig_map = {}
    for idx in range(12):
        tk = f"S{idx}.NS"
        sig_map[tk] = pd.DataFrame(
            {
                "close": [100.0, 110.0, 121.0],
                "position": [1, 1, 1] if idx == 0 else [0, 0, 0],
                "mtm_return": [0.0, 0.10, 0.10] if idx == 0 else [0.0, 0.0, 0.0],
            },
            index=dates[:3],
        )
    weights_df, _, port_rets, _, _ = PerformanceEvaluator.build_portfolio_series(
        sig_map, max_weight=0.10, rebalance_cost_bps=0.0, credit_cash_rf=False
    )
    assert float(weights_df.abs().max().max()) <= 0.10 + 1e-9
    # Day 1 return with 10% weight on +10% stock == +1.0% (NOT +10%!)
    assert np.isclose(port_rets.iloc[0], 0.01, atol=1e-9)


# ---------------------------------------------------------------------------
# #22: Ichimoku no 26-bar drop, CupAndHandle causality, daily_signals freshness
# ---------------------------------------------------------------------------
def test_issue_22_ichimoku_cup_causality_and_staleness_gate():
    panel = _make_ohlcv_panel(("AAA.NS",), periods=240, seed=11)
    repo = _InMemPriceRepo(panel)

    ichi = IchimokuCloudStrategy(price_repo=repo)
    ichi_out = ichi.generate_signals("AAA.NS", start_date="2023-06-01", end_date="2023-12-01")
    last_avail = panel.xs("AAA.NS", level="ticker").loc["2023-06-01":"2023-12-01"].index.max()
    # Must NOT drop final 26 bars via future-shifted chikou_span
    assert ichi_out.index.get_level_values("date").max() == last_avail

    # Cup & Handle causality: mutating the last 20 bars must NOT alter earlier signals
    cup = CupAndHandleStrategy(price_repo=repo)
    base_out = cup.generate_signals("AAA.NS", start_date="2023-06-01", end_date="2023-12-01")
    mutated = panel.copy()
    cutoff_date = pd.Timestamp("2023-11-01")
    future_mask = mutated.index.get_level_values("date") > cutoff_date
    mutated.loc[future_mask, ["open", "high", "low", "close"]] *= 2.5
    mut_out = CupAndHandleStrategy(price_repo=_InMemPriceRepo(mutated)).generate_signals(
        "AAA.NS", start_date="2023-06-01", end_date="2023-12-01"
    )
    base_pre = base_out.loc[base_out.index.get_level_values("date") <= cutoff_date, "signal"]
    mut_pre = mut_out.loc[mut_out.index.get_level_values("date") <= cutoff_date, "signal"]
    pd.testing.assert_series_equal(base_pre, mut_pre)

    # Daily signals staleness gate drops delisted/stale ticker (>7 days older than latest)
    raw = pd.DataFrame(
        [
            {"ticker": "LIVE.NS", "date": "2025-12-20", "signal": 1, "signal_strength": 0.8, "position": 1},
            {"ticker": "DELISTED.NS", "date": "2025-10-01", "signal": 1, "signal_strength": 0.9, "position": 1},
        ]
    )
    fresh = _extract_latest_rows(raw, "sma_crossover", max_signal_age_days=7)
    assert list(fresh["ticker"]) == ["LIVE.NS"]


# ---------------------------------------------------------------------------
# #23 & #33: Broken strategies fixed (ATR, Squeeze, Choppiness, Aroon, GARCH,
#            Bollinger latest_only, Keltner bleed, Donchian state, search_space)
# ---------------------------------------------------------------------------
def test_issue_23_and_33_strategy_repairs_and_search_space():
    panel = _make_ohlcv_panel(("AAA.NS", "BBB.NS"), periods=260, seed=19)
    repo = _InMemPriceRepo(panel)

    # ATRTrailingStops produces non-zero signals & forwards trailing_stop_pct
    atr = ATRTrailingStops(
        params={"atr_period": 14, "atr_multiplier": 2.0, "trailing_stop_pct": 0.04},
        price_repo=repo,
    )
    assert np.isclose(atr.params["trailing_stop_pct"], 0.04)
    atr_out = atr.generate_signals("AAA.NS")
    assert (atr_out["signal"] != 0).any()
    assert "mtm_return" in atr_out.columns

    # VolatilitySqueeze preserves 'position' and 'mtm_return'
    sq = VolatilitySqueezeStrategy(price_repo=repo)
    sq_out = sq.generate_signals("AAA.NS")
    assert "position" in sq_out.columns and "mtm_return" in sq_out.columns

    # ChoppinessIndex & Aroon long_only=True exit cleanly to 0 on bearish reversals
    for cls in (ChoppinessIndexStrategy, AroonStrategy):
        out = cls(params={"long_only": True}, price_repo=repo).generate_signals("AAA.NS")
        assert set(out["signal"].dropna().unique()).issubset({0, 1})
        assert "mtm_return" in out.columns

    # GARCHModel runs with daily vol (no sqrt(252) blowup) & respects forecast_horizon
    garch = GARCHModel(
        params={"lookback_window": 120, "forecast_horizon": 3, "long_only": True},
        price_repo=repo,
    )
    garch_out = garch.generate_signals("AAA.NS")
    assert not garch_out.empty
    assert (garch_out["signal_strength"].dropna().between(0.0, 1.0)).all()

    # BollingerBands latest_only=True must not raise NameError
    bb_latest = BollingerBandsStrategy(price_repo=repo).generate_signals(
        ["AAA.NS", "BBB.NS"], latest_only=True
    )
    assert set(bb_latest.index.get_level_values("ticker")) == {"AAA.NS", "BBB.NS"}

    # KeltnerChannel accepts canonical *_pct keys and preserves mtm_return
    kc = KeltnerChannelStrategy(
        params={"stop_loss_pct": 0.04, "take_profit_pct": 0.12, "trailing_stop_pct": 0.03},
        price_repo=repo,
    )
    assert np.isclose(kc.risk_manager.stop_loss_pct, 0.04)
    kc_out = kc.generate_signals(["AAA.NS", "BBB.NS"])
    assert "mtm_return" in kc_out.columns

    # DonchianChannel uses state semantics so exit channel exits long positions
    assert DonchianChannelStrategy.SIGNAL_SEMANTICS == "state"
    don_out = DonchianChannelStrategy(
        params={"entry_period": 10, "exit_period": 5}, price_repo=repo
    ).generate_signals("AAA.NS")
    assert not don_out.empty

    # Search space fixes (#33): EnhancedMarketPressure keys & Donchian unused key removed
    assert "price_trend_window" in enhanced_market_pressure_strat_search_space
    assert "pressure_trend_window" in enhanced_market_pressure_strat_search_space
    assert "lookback_period" not in donchian_channel_strat_search_space


# ---------------------------------------------------------------------------
# #24 & #27 & #42: PriceCollector volume spike preservation, safe returns,
#                  StatementsCollector updated_at cooldown, Universe clean, dedup
# ---------------------------------------------------------------------------
def test_issue_24_27_and_42_collectors_and_hygiene(tmp_path):
    # Safe returns preserve resumption return across single-day missing close gap
    s = pd.Series([100.0, np.nan, 110.0])
    rets = compute_safe_returns(s)
    assert pd.isna(rets.iloc[1])
    assert np.isclose(rets.iloc[2], 0.10, atol=1e-9)

    # PriceCollector warns on >100x volume spike without deleting the row
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'coll.db'}")
    engine = create_db_engine(db_config)
    try:
        pc = PriceCollector(engine)
        dates = pd.bdate_range("2025-01-01", periods=10)
        raw = pd.DataFrame(
            {
                "date": dates,
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": [1000.0] * 9 + [500_000.0],  # 500x spike on final bar!
                "ticker": "SPIKE.NS",
                "data_source": "yfinance",
            }
        )
        cleaned = pc._validate_price_data(raw, "SPIKE.NS")
        assert len(cleaned) == 10

        # StatementsCollector cooldown uses MAX(updated_at), NOT fiscal year-end date
        sc = StatementsCollector(engine)
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "OLD_FY.NS",
                        "date": "2024-03-31",  # >1 year old fiscal date
                        "total_assets": 1000.0,
                        "updated_at": pd.Timestamp.now("UTC").isoformat(),
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("balance_sheet", conn, index=False)
        with patch.object(sc, "_fetch_raw_statement") as mock_fetch:
            sc.fetch_financial_statement("OLD_FY.NS", "balance_sheet", lambda s: s.balance_sheet)
            mock_fetch.assert_not_called()

        # UniverseCollector never converts NaN to literal "nan"
        cleaned_s = _clean_optional_str(pd.Series([float("nan"), "nan", "  IT  "]))
        assert cleaned_s.iloc[0] is None
        assert cleaned_s.iloc[1] is None
        assert cleaned_s.iloc[2] == "IT"

        # remove_duplicates keeps MAX(rowid) per (ticker, date, data_source)
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {"ticker": "DUP.NS", "date": "2025-01-02", "close": 100.0, "data_source": "yfinance"},
                    {"ticker": "DUP.NS", "date": "2025-01-02", "close": 105.0, "data_source": "yfinance"},
                ]
            ).to_sql("daily_prices", conn, index=False)
        clean_duplicate_dates(db_config)
        with engine.connect() as conn:
            closes = [
                r[0]
                for r in conn.execute(
                    text("SELECT close FROM daily_prices WHERE ticker='DUP.NS'")
                ).fetchall()
            ]
        assert closes == [105.0]

        # Wide-table chunksize respects SQLite bind-parameter cap (#36)
        assert BaseCollector._safe_chunksize(200) <= 150
    finally:
        engine.dispose()

    assert app_settings.INDIA_RISK_FREE_RATE_ANNUAL == 0.065


# ---------------------------------------------------------------------------
# #25: Fundamental alias coalescing & USD/INR currency mismatch masking
# ---------------------------------------------------------------------------
def test_issue_25_fundamental_utils_coalescing_and_currency_mismatch():
    df = pd.DataFrame(
        {
            "total_revenue": [np.nan, 500.0],
            "operating_revenue": [400.0, 450.0],
            "ebitda": [np.nan, np.nan],
            "normalized_ebitda": [120.0, 150.0],
            "current_debt": [30.0, 40.0],
            "long_term_debt": [70.0, 60.0],
        }
    )
    enriched = enrich_statement_columns(df)
    assert list(enriched["total_revenue"]) == [400.0, 500.0]
    assert list(enriched["ebitda"]) == [120.0, 150.0]
    assert list(enriched["short_term_debt"]) == [30.0, 40.0]
    assert list(enriched["total_debt"]) == [100.0, 100.0]

    info = pd.DataFrame(
        [
            {"ticker": "INFY.NS", "currency": "INR", "financialcurrency": "USD"},
            {"ticker": "TCS.NS", "currency": "INR", "financialcurrency": "INR"},
        ]
    )
    assert detect_currency_mismatches(info) == {"INFY.NS"}


# ---------------------------------------------------------------------------
# #26 & #36 & #37: Purged disjoint CV folds, SensitivityAnalyzer isolated output
# ---------------------------------------------------------------------------
class _LinearTrendStrat(BaseStrategy):
    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        tks = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.bdate_range(start_date or "2023-01-01", end_date or "2024-12-31")
        step = int(self.params.get("step", 5))
        frames = []
        for tk in tks:
            close = 100.0 * np.cumprod(
                1.0 + np.where(np.arange(len(dates)) % step == 0, -0.005, 0.004)
            )
            pos = ((np.arange(len(dates)) // step) % 2).astype(int)
            frames.append(
                pd.DataFrame(
                    {
                        "ticker": tk,
                        "date": dates,
                        "close": close,
                        "signal": pos,
                        "position": pos,
                    }
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def test_issue_26_and_37_purged_cv_and_isolated_sensitivity_run(tmp_path):
    repo_artifacts = Path(__file__).resolve().parents[1] / "optimization_artifacts"
    before_files = set(repo_artifacts.glob("*")) if repo_artifacts.exists() else set()

    with StrategyOptimizer(
        strategy_class=_LinearTrendStrat,
        db_config=None,
        search_space={"step": hp.choice("step", [4, 6])},
        tickers=["AAA.NS", "BBB.NS"],
        start_date="2023-01-01",
        end_date="2024-12-31",
        cv_folds=3,
        purge_days=5,
        max_evals=1,
        n_jobs=1,
        scope_tag="unit_test_scope",
    ) as opt:
        folds = opt._fold_ranges
        assert len(folds) == 3
        for (_, prev_end), (next_start, _) in zip(folds, folds[1:]):
            # Disjoint + >=5 day purge gap between consecutive folds
            assert (pd.Timestamp(next_start) - pd.Timestamp(prev_end)).days >= 6

        best_params, _, _ = opt.run_optimization()
        assert (opt.artifacts_dir / "optimization_artifact__LinearTrendStrat_unit_test_scope_bestparams.json").exists()

        sa = SensitivityAnalyzer(
            opt,
            base_params=best_params,
            num_samples_per_param=2,
            num_random_samples=1,
        )
        sens_df, impact_df = sa.run()
        assert not sens_df.empty
        assert (sa.artifacts_dir / "sensitivity_analysis__LinearTrendStrat_results.csv").exists()

    # Repo optimization_artifacts/ must remain completely untouched by pytest!
    after_files = set(repo_artifacts.glob("*")) if repo_artifacts.exists() else set()
    assert after_files == before_files


# ---------------------------------------------------------------------------
# #28, #35, #41: SignalRepository NULL confidence, JSON metadata, LRU TTLCache
# ---------------------------------------------------------------------------
def test_issue_28_35_and_41_signal_repo_and_cache(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'sig28.db'}")
    engine = create_db_engine(db_config)
    try:
        cache = TTLCache(ttl_seconds=60, max_size=2, evict_count=1, max_bytes=10_000_000)
        cache.set(("k", 1), "v1")
        cache.set(("k", 2), "v2")
        assert cache.get(("k", 1)) == "v1"  # touches k1 -> k2 becomes LRU
        cache.set(("k", 3), "v3")
        assert cache.get(("k", 1)) == "v1"
        assert cache.get(("k", 2)) is None  # LRU evicted!

        repo = SignalRepository(QueryExecutor(engine), cache=cache)
        df = pd.DataFrame(
            [
                {
                    "ticker": "AAA.NS",
                    "date": "2025-05-02",
                    "signal": 1,
                    "signal_strength": 0.75,
                    "metadata": {"source": "unit_test"},
                }
            ]
        )
        # Save with confidence=None (#28) and JSON metadata + query via tuple tickers (#35)
        repo.save_signals(
            df,
            strategy_name="test_strat",
            confidence=None,
            metadata={"source": "unit_test"},
        )
        hist = repo.get_signals_history(
            strategy_name="test_strat", tickers=("AAA.NS",), min_confidence=0.0
        )
        assert len(hist) == 1
        assert hist["metadata"].iloc[0] == '{"source": "unit_test"}'

        # Cache invalidation on subsequent save_signals
        df2 = df.copy()
        df2["signal"] = -1
        repo.save_signals(df2, strategy_name="test_strat", confidence=None)
        hist2 = repo.get_signals_history(
            strategy_name="test_strat", tickers=("AAA.NS",), min_confidence=0.0
        )
        assert int(hist2["signal"].iloc[0]) == -1
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #30 & #32: All 27 Tier-1 strategies emit [0, 1] signal_strength & RSI warmup
# ---------------------------------------------------------------------------
def test_issue_30_and_32_tier1_strength_bounds_and_rsi_warmup():
    panel = _make_ohlcv_panel(("AAA.NS",), periods=340, seed=31)
    repo = _InMemPriceRepo(panel)

    # RSI warmup (#32): bar 0 of requested start_date must already have valid non-NaN RSI
    rsi_out = RSIStrategy(params={"period": 14}, price_repo=repo).generate_signals(
        "AAA.NS", start_date="2023-06-01", end_date="2023-09-01"
    )
    assert not rsi_out.empty
    assert pd.notna(rsi_out["rsi"].iloc[0])

    # Every Tier-1 strategy emits finite signal_strength within [0, 1]
    for name, spec in FAST_STRATEGY_REGISTRY.items():
        cls, _ = spec.load()
        strat = cls(price_repo=repo)
        out = strat.generate_signals("AAA.NS", start_date="2023-09-01", end_date="2024-02-01")
        if out.empty:
            continue
        assert "signal_strength" in out.columns, f"{name} missing signal_strength"
        s = out["signal_strength"].dropna()
        if not s.empty:
            assert (s >= -1e-9).all() and (s <= 1.0 + 1e-9).all(), f"{name} strength out of [0,1]"


# ---------------------------------------------------------------------------
# #30 & #38: Allocator conviction rules, reversal labels, vol targeting, regime
# ---------------------------------------------------------------------------
def test_issue_30_and_38_allocator_and_regime_and_drift():
    alloc = SignalStrengthAllocator(
        AllocationConfig(
            capital=1_000_000.0,
            long_only=False,
            min_conviction=0.10,
            default_hold_strength=0.50,
            target_portfolio_vol=0.12,
        )
    )
    # Contradicting negative strength on long position must NOT flip to positive confirmation
    sig_df = pd.DataFrame(
        [
            {"ticker": "CONTRA.NS", "strategy_name": "s1", "signal": 0, "position": 1, "signal_strength": -0.9},
            {"ticker": "SHORT_OK.NS", "strategy_name": "s1", "signal": -1, "position": -1, "signal_strength": 0.8},
        ]
    )
    conv = alloc.compute_ticker_convictions(sig_df, strategy_weights={"s1": 1.0})
    assert np.isclose(conv["CONTRA.NS"], 0.0)
    assert np.isclose(conv["SHORT_OK.NS"], -0.8)

    # Reversal action label: currently long +0.08, now short target -> REVERSE_SHORT
    orders = alloc.allocate(
        sig_df,
        strategy_weights={"s1": 1.0},
        volatilities={"SHORT_OK.NS": 0.25},
        close_prices={"SHORT_OK.NS": 100.0},
        current_holdings={"SHORT_OK.NS": 0.08},
    )
    row = orders.set_index("ticker").loc["SHORT_OK.NS"]
    assert row["action"] == "REVERSE_SHORT"

    # Market regime absolute vol ceiling catches steady crisis vol (>30% annualized)
    rng = np.random.default_rng(5)
    dates = pd.bdate_range("2023-01-01", periods=280)
    # Steady ~40% annualized MARKET vol across all bars (common shock -> vol_ratio ~ 1.0, abs vol ceiling fires!)
    mkt = rng.normal(0.0, 0.025, size=len(dates))
    high_vol_closes = pd.DataFrame(
        {
            f"V{i}.NS": 100.0 * np.cumprod(1.0 + mkt + rng.normal(0.0, 0.005, size=len(dates)))
            for i in range(6)
        },
        index=dates,
    )
    reg = compute_market_regime(high_vol_closes, RegimeConfig())
    assert reg["regime"].iloc[-1] in {"CHOPPY_CAUTION", "CRISIS_DEFENSIVE"}
    assert reg["exposure_multiplier"].iloc[-1] < 1.0

    # Weight drift between rebalance dates (#38)
    scores = pd.DataFrame({"A.NS": [1.0] * 25, "B.NS": [1.0] * 25}, index=dates[:25])
    closes = pd.DataFrame(
        {"A.NS": np.linspace(100.0, 150.0, 25), "B.NS": [100.0] * 25},
        index=dates[:25],
    )
    w_df, _ = simulate_factor_portfolio(scores, closes, top_pct=1.0, rebalance_freq=30)
    # A.NS rallies +50% while B.NS is flat -> A.NS weight must drift > 0.55 before next rebalance
    assert w_df["A.NS"].iloc[-1] > 0.55


# ---------------------------------------------------------------------------
# #31 & #39: Risk-free rate, Lo(2002) autocorrelation DSR, expanding shift,
#            studentized bootstrap, TriangleBreakout INR scale invariance
# ---------------------------------------------------------------------------
def test_issue_31_and_39_statistical_rigor_and_triangle_invariance():
    rng = np.random.default_rng(99)
    dates = pd.bdate_range("2020-01-01", periods=500)
    # Positively autocorrelated AR(1) returns inflate naive Sharpe -> Lo(2002) DSR must lower it
    eps = rng.normal(0.0008, 0.008, size=len(dates))
    ar = np.zeros_like(eps)
    for t in range(1, len(eps)):
        ar[t] = 0.45 * ar[t - 1] + eps[t]
    ar_series = pd.Series(ar, index=dates)

    dsr_ac = deflated_sharpe_ratio(ar_series, n_trials=20, autocorr_adjust=True)
    dsr_iid = deflated_sharpe_ratio(ar_series, n_trials=20, autocorr_adjust=False)
    assert dsr_ac["lo_var_factor"] > 1.2
    assert dsr_ac["dsr"] < dsr_iid["dsr"]

    # Default India risk-free rate (6.5%) charges cash drag -(1-beta)*r_f on half-cash portfolio
    bench_s = pd.Series(rng.normal(0.0005, 0.01, len(dates)), index=dates)
    nw_default = newey_west_alpha_test(0.5 * bench_s, bench_s)
    nw_zero_rf = newey_west_alpha_test(0.5 * bench_s, bench_s, rf_annual=0.0)
    assert np.isclose(nw_zero_rf["alpha_ann"], 0.0, atol=1e-6)
    assert nw_default["alpha_ann"] < -0.025

    # Studentized block bootstrap returns finite p-value & CI
    bench_s = pd.Series(rng.normal(0.0004, 0.01, len(dates)), index=dates)
    boot = block_bootstrap_excess_test(ar_series, bench_s, n_bootstrap=100, seed=7, studentized=True)
    assert 0.0 <= boot["p_boot_excess"] <= 1.0

    # Expanding-universe circular shift preserves live row gross exposure
    w = pd.DataFrame(
        {
            "OLD.NS": [1.0] * 100 + [0.5] * 100,
            "IPO.NS": [0.0] * 100 + [0.5] * 100,
        },
        index=dates[:200],
    )
    r = pd.DataFrame(
        {
            "OLD.NS": rng.normal(0.0005, 0.01, 200),
            "IPO.NS": [np.nan] * 100 + list(rng.normal(0.0005, 0.01, 100)),
        },
        index=dates[:200],
    )
    shift_res = circular_shift_timing_test(w, r)
    assert np.isfinite(shift_res["p_timing"])

    # TriangleBreakout INR scale invariance (Rs 50 vs Rs 50,000 -> identical signals!)
    p_low = _make_ohlcv_panel(("AAA.NS",), periods=180, scale=50.0, seed=13)
    p_high = p_low.copy()
    p_high[["open", "high", "low", "close"]] *= 1000.0
    out_low = TriangleBreakout(price_repo=_InMemPriceRepo(p_low)).generate_signals("AAA.NS")
    out_high = TriangleBreakout(price_repo=_InMemPriceRepo(p_high)).generate_signals("AAA.NS")
    pd.testing.assert_series_equal(out_low["signal"], out_high["signal"])


# ---------------------------------------------------------------------------
# #34: Value strategies & PairsTrading causal two-leg accounting
# ---------------------------------------------------------------------------
def test_issue_34_value_strategies_and_pairs_trading(tmp_path):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'val34.db'}")
    engine = create_db_engine(db_config)
    try:
        # Weekend statement date 2024-03-31 (Sunday!) & 2023-03-31 (Friday)
        px_dates = pd.bdate_range("2023-01-02", "2024-04-10")
        px_df = pd.DataFrame(
            {
                "ticker": "VAL.NS",
                "date": px_dates.strftime("%Y-%m-%d"),
                "open": 100.0,
                "high": 102.0,
                "low": 98.0,
                "close": 100.0,  # Market cap = 100 * 10M = 1B INR
                "volume": 100_000,
                "data_source": "yfinance",
            }
        )
        # NCAV = 500M - 200M = 300M -> Market cap (1B) > 0.66 * 300M => NOT a Net-Net (signal == 0)!
        bs_df = pd.DataFrame(
            [
                {
                    "ticker": "VAL.NS",
                    "date": d,
                    "current_assets": 500e6,
                    "total_liabilities_net_minority_interest": 200e6,
                    "total_assets": 1200e6,
                    "long_term_debt": 100e6,
                    "total_debt": 100e6,
                    "current_liabilities": 100e6,
                    "stockholders_equity": 900e6,
                    "tangible_book_value": 900e6,
                    "ordinary_shares_number": 10e6,
                    "data_source": "yfinance",
                }
                for d in ("2023-03-31", "2024-03-31")
            ]
        )
        inc_df = pd.DataFrame(
            [
                {
                    "ticker": "VAL.NS",
                    "date": d,
                    "net_income": 120e6,
                    "gross_profit": 300e6,
                    "operating_revenue": 600e6,  # total_revenue intentionally omitted (#25)
                    "diluted_eps": 12.0,
                    "data_source": "yfinance",
                }
                for d in ("2023-03-31", "2024-03-31")
            ]
        )
        cf_df = pd.DataFrame(
            [
                {
                    "ticker": "VAL.NS",
                    "date": d,
                    "operating_cash_flow": 150e6,
                    "free_cash_flow": 100e6,
                    "cash_dividends_paid": -40e6,  # Negative cash outflow!
                    "data_source": "yfinance",
                }
                for d in ("2023-03-31", "2024-03-31")
            ]
        )
        info_df = pd.DataFrame(
            [
                {
                    "ticker": "VAL.NS",
                    "heldpercentinsiders": 0.35,
                    "companyofficers": '[{"name": "Rakesh Jhunjhunwala"}]',
                    "debttoequity": 25.0,  # yfinance % = 0.25 ratio
                    "currency": "INR",
                    "financialcurrency": "INR",
                    "updated_at": "2024-04-10",
                    "data_source": "yfinance",
                }
            ]
        )
        with engine.begin() as conn:
            px_df.to_sql("daily_prices", conn, index=False)
            bs_df.to_sql("balance_sheet", conn, index=False)
            inc_df.to_sql("income_statement", conn, index=False)
            cf_df.to_sql("cash_flow", conn, index=False)
            info_df.to_sql("company_info", conn, index=False)

        ex = QueryExecutor(engine)
        pr = PriceRepository(ex)
        fr = FundamentalsRepository(ex)

        # 1. NetNet: market_cap(1B) / NCAV(300M) = 3.33 -> signal MUST be 0 (not 1!)
        nn = NetNetStrategy(price_repo=pr, fundamentals_repo=fr).generate_signals("VAL.NS")
        assert len(nn) == 2
        assert np.isclose(nn["net_net_ratio"].iloc[-1], 1e9 / 300e6, rtol=1e-5)
        assert (nn["signal"] == 0).all()

        # 2. DeepValue: negative cash_dividends_paid -> positive yield 4%, NaN scores 0 (not 3), honors dates
        dv = DeepValueStrategy(price_repo=pr, fundamentals_repo=fr)
        assert list(dv._vectorized_score(pd.Series([np.nan, -0.05, 0.0]), [0.04, 0.03, 0.02], True)) == [0, 0, 0]
        assert list(dv._vectorized_score(pd.Series([-5.0, np.nan, 8.0]), [10, 15, 20], False, True)) == [0, 0, 3]
        assert list(dv._vectorized_score(pd.Series([0.0]), [0.3, 0.6, 1.0], False, False)) == [3]
        dv_out = dv.generate_signals("VAL.NS", start_date="2024-01-01", end_date="2024-12-31")
        assert len(dv_out) == 1
        assert np.isclose(dv_out["dividend_yield"].iloc[0], 0.04, rtol=1e-5)

        # 3. InsiderActivist: strict PIT default masks snapshot; opt-in allow_snapshot_fallback=True reads latest
        ia_pit = InsiderActivistInvestorStrategy(
            params={"activist_names": ["Rakesh Jhunjhunwala"]},
            price_repo=pr,
            fundamentals_repo=fr,
        ).generate_signals("VAL.NS")
        assert pd.isna(ia_pit["heldpercentinsiders"]).all()

        ia = InsiderActivistInvestorStrategy(
            params={"activist_names": ["Rakesh Jhunjhunwala"], "allow_snapshot_fallback": True},
            price_repo=pr,
            fundamentals_repo=fr,
        ).generate_signals("VAL.NS")
        assert "signal" in ia.columns
        assert pd.isna(ia["heldpercentinsiders"].iloc[0])  # Historical row masked
        assert ia["activist_flag"].iloc[-1] == 1
        assert ia["signal"].iloc[-1] == 1

        # 4. SmallCapValue: strict PIT default masks snapshot; opt-in allow_snapshot_fallback=True exposes latest only
        scv = SmallCapValueScreenerStrategy(
            params={"allow_snapshot_fallback": True},
            price_repo=pr,
            fundamentals_repo=fr,
        ).generate_signals("VAL.NS")
        assert pd.isna(scv["insider_ownership"].iloc[0])
        assert np.isclose(scv["insider_ownership"].iloc[-1], 0.35)

        # 5. Piotroski: default SEBI 60-day filing lag maps 2024-03-31 -> 2024-05-30;
        #    and raw filing_lag_days=0 aligns weekend 2024-03-31 Sunday cleanly via backward merge_asof!
        pio = PiotroskiFScoreStrategy(price_repo=pr, fundamentals_repo=fr).generate_signals("VAL.NS")
        assert len(pio) == 2
        assert pd.Timestamp("2024-05-30") in set(pio["date"])
        fr_raw = FundamentalsRepository(ex, filing_lag_days=0)
        pio_raw = PiotroskiFScoreStrategy(price_repo=pr, fundamentals_repo=fr_raw).generate_signals("VAL.NS")
        assert len(pio_raw) == 2
        assert pd.Timestamp("2024-03-31") in set(pio_raw["date"])
    finally:
        engine.dispose()

    # 6. PairsTrading: strictly causal (no bfill), zero-crossing spread safe, true 2-leg mtm_return
    dates = pd.bdate_range("2023-01-02", periods=200)
    rng = np.random.default_rng(42)
    leg2 = 100.0 * np.exp(np.cumsum(rng.normal(0.0, 0.01, len(dates))))
    # Mean-reverting spread oscillating around 0 -> crosses 0 frequently!
    spread_noise = 3.0 * np.sin(np.linspace(0, 12, len(dates))) + rng.normal(0, 0.3, len(dates))
    leg1 = 1.5 * leg2 + spread_noise
    pair_panel = pd.concat(
        [
            pd.DataFrame({"ticker": "L1.NS", "date": dates, "open": leg1, "high": leg1 * 1.01, "low": leg1 * 0.99, "close": leg1, "volume": 10000}),
            pd.DataFrame({"ticker": "L2.NS", "date": dates, "open": leg2, "high": leg2 * 1.01, "low": leg2 * 0.99, "close": leg2, "volume": 10000}),
        ],
        ignore_index=True,
    ).set_index(["ticker", "date"])
    pts = PairsTradingStrategy(
        params={"lookback_window": 30, "entry_threshold": 1.2, "exit_threshold": 0.2},
        price_repo=_InMemPriceRepo(pair_panel),
    )
    pair_out = pts.generate_signals(("L1.NS", "L2.NS"))
    assert not pair_out.empty
    assert "mtm_return" in pair_out.columns
    # No bfill lookahead on warmup bars
    assert pd.isna(pair_out["hedge_ratio"].iloc[0])
    # Exact compounding consistency of two-leg mtm_return vs cumulative_return
    assert np.allclose(
        np.cumprod(1.0 + pair_out["mtm_return"].to_numpy()) - 1.0,
        pair_out["cumulative_return"].to_numpy(),
        atol=1e-9,
    )
    assert np.isfinite(pair_out["mtm_return"]).all()


# ---------------------------------------------------------------------------
# #37: Root main.py CLI & helper coverage
# ---------------------------------------------------------------------------
def test_issue_37_root_main_cli_and_suffix():
    assert root_main.add_ticker_suffix(pd.Series({"Security Name": "INFY", "Exchange": "NSE"})) == "INFY.NS"
    assert root_main.add_ticker_suffix(pd.Series({"Security Name": "INFY", "Exchange": "BSE"})) == "INFY.BO"
    args = root_main._parse_args(["--universe-source", "nifty500", "--batch-size", "10", "--max-workers", "3"])
    assert args.universe_source == "nifty500"
    assert args.batch_size == 10
    assert args.max_workers == 3
