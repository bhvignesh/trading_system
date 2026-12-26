# trading_system/tests/test_sprint2_fixes.py

"""Regression tests for Sprint 2 issues (#57, #58, #64, #65, #66, #67, #68, #69, #72)."""

import mlflow
import numpy as np
import pandas as pd
from hyperopt import hp

from src.data import StrategyParamsRepository
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.search_space import (
    triangle_breakout_strat_search_space,
    volume_breakout_strat_search_space,
)
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.pipelines.daily_signals import generate_daily_signals
from src.pipelines.optimize import optimize_strategy_for_scope
from src.strategies.base_strat import BaseStrategy
from src.strategies.breakout.triangle_breakout_strat import TriangleBreakout
from src.strategies.mean_reversion.disparity_index_strat import DisparityIndexStrategy
from src.strategies.mean_reversion.relative_strength_index_strat import RSIStrategy
from src.strategies.momentum.coppock_curve_strat import CoppockCurveStrategy
from src.strategies.momentum.sma_crossover_strat import SMAStrategy
from src.strategies.trend_following.adx_strat import ADXStrategy, _calculate_adx_core_njit
from src.strategies.volatility.atr_trailing_stops_strat import ATRTrailingStops
from src.strategies.volatility.keltner_channel_strat import KeltnerChannelStrategy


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


def _make_panel(periods=260, seed=42):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2023-01-02", periods=periods)
    close = 100.0 * np.exp(np.cumsum(rng.normal(0.0005, 0.015, periods)))
    return pd.DataFrame(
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


# ---------------------------------------------------------------------------
# #57 & #58: Provenance, old-row deactivation, excess activation gate, 0.0 fallback weight
# ---------------------------------------------------------------------------
class _UnderperformingStrat(BaseStrategy):
    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        tks = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.bdate_range(start_date or "2023-01-01", end_date or "2024-12-31")
        frames = []
        for tk in tks:
            # Always loses slightly relative to strong benchmark
            close = np.linspace(100.0, 95.0, len(dates))
            pos = ((np.arange(len(dates)) // 5) % 2).astype(int)
            frames.append(
                pd.DataFrame(
                    {"ticker": tk, "date": dates, "close": close, "signal": pos, "position": pos}
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def test_issue_57_58_params_deactivation_provenance_and_excess_gating(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'mlflow.db'}")
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'gate.db'}")
    engine = create_db_engine(db_config)
    try:
        dates = pd.bdate_range("2024-01-01", "2024-12-31")
        with engine.begin() as conn:
            pd.DataFrame(
                {
                    "ticker": "AAA.NS",
                    "date": dates.strftime("%Y-%m-%d"),
                    "open": 100.0,
                    "high": 102.0,
                    "low": 99.0,
                    "close": np.linspace(100.0, 140.0, len(dates)),
                    "volume": 500_000,
                    "data_source": "yfinance",
                }
            ).to_sql("daily_prices", conn, index=False)

        # 1. Saving a newer train_end atomically deactivates the older active row (#58)
        repo = StrategyParamsRepository(engine)
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={"short_window": 5},
            train_start="2016-01-01",
            train_end="2022-12-31",
            val_score=1.0,
            val_excess_composite=0.3,
            code_sha="oldsha",
        )
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={"short_window": 10},
            train_start="2016-01-01",
            train_end="2023-12-31",
            val_score=1.2,
            val_excess_composite=0.5,
            code_sha="newsha",
            n_trials=30,
            trial_sr_std=0.45,
        )
        active = repo.list_active_params("sma_crossover")
        assert len(active) == 1
        assert active["code_sha"].iloc[0] == "newsha"
        assert float(active["val_excess_composite"].iloc[0]) == 0.5
        assert int(active["n_trials"].iloc[0]) == 30

        # 2. Underperforming strategy MUST be saved with is_active=False (#57)
        summary = optimize_strategy_for_scope(
            strategy_name="bad_strat",
            strategy_class=_UnderperformingStrat,
            search_space={"step": hp.choice("step", [5])},
            db_config=db_config,
            tickers=["AAA.NS"],
            scope_type="global",
            scope_value="*",
            train_start="2023-01-01",
            train_end="2023-12-31",
            val_start="2024-01-01",
            val_end="2024-06-30",
            cv_folds=2,
            max_evals=1,
            min_trades=2,
            n_jobs=1,
            save_to_db=True,
        )
        assert summary["is_active"] is False
        assert repo.list_active_params("bad_strat").empty

        # 3. daily_signals defaults unvalidated strategy weight to 0.0 (not 1.0!) (#57)
        _, weights, _, _ = generate_daily_signals(
            db_config=db_config,
            strategy_names=["macd"],  # No active row in strategy_params!
            tickers=["AAA.NS"],
            persist_signals=False,
        )
        assert weights["macd"] == 0.0
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #64: Coppock WMA weights ascending (newest bar weighted highest)
# ---------------------------------------------------------------------------
def test_issue_64_coppock_wma_weights_newest_highest():
    w = CoppockCurveStrategy.generate_repeated_array(2)
    assert len(w) == 42
    assert list(w[:21]) == [1] * 21
    assert list(w[21:]) == [2] * 21
    # Monotonic increasing x -> weighted mean MUST exceed unweighted mean (20.5)
    x = np.arange(42, dtype=float)
    wma = float(np.dot(x, w) / w.sum())
    assert np.isclose(wma, 24.0, atol=1e-9)


# ---------------------------------------------------------------------------
# #65: Keltner, RSI, and SMA strictly honor end_date in single-bound and latest_only modes
# ---------------------------------------------------------------------------
def test_issue_65_tier1_date_bounds_never_leak_future_bars():
    panel = _make_panel(periods=300, seed=17)
    repo = _MemPriceRepo(panel)
    cutoff = "2023-09-15"
    cutoff_ts = pd.Timestamp(cutoff)

    for cls in (KeltnerChannelStrategy, RSIStrategy, SMAStrategy):
        strat = cls(price_repo=repo)
        out_end_only = strat.generate_signals("AAA.NS", end_date=cutoff, latest_only=False)
        assert not out_end_only.empty
        max_dt = (
            out_end_only.index.get_level_values("date").max()
            if isinstance(out_end_only.index, pd.MultiIndex)
            else out_end_only.index.max()
        )
        assert max_dt <= cutoff_ts, f"{cls.__name__} leaked dates past {cutoff}: {max_dt}"

        out_latest_end = strat.generate_signals("AAA.NS", end_date=cutoff, latest_only=True)
        assert len(out_latest_end) == 1
        max_dt_latest = (
            out_latest_end.index.get_level_values("date").max()
            if isinstance(out_latest_end.index, pd.MultiIndex)
            else out_latest_end.index.max()
        )
        assert max_dt_latest <= cutoff_ts


# ---------------------------------------------------------------------------
# #66, #67, #68: Triangle x_predict, ADX cost keys & Wilder NaN seed, ATR uncapped TP,
#                Keltner strength gating, ATRTrailing varying strength, empty inputs
# ---------------------------------------------------------------------------
def test_issue_66_67_68_tier1_wiring_and_robustness():
    panel = _make_panel(periods=260, seed=29)
    repo = _MemPriceRepo(panel)

    # #67: Search spaces include long_only
    assert "long_only" in triangle_breakout_strat_search_space
    assert "long_only" in volume_breakout_strat_search_space

    # #67: ADX honors canonical slippage_pct & transaction_cost_pct
    adx = ADXStrategy(
        params={"slippage_pct": 0.005, "transaction_cost_pct": 0.004},
        price_repo=repo,
    )
    assert np.isclose(adx.risk_manager.slippage_pct, 0.005)
    assert np.isclose(adx.risk_manager.transaction_cost_pct, 0.004)

    # #67: Passing ATR barriers via BaseStrategy.build_risk_manager auto-disables legacy 10% TP
    sma_atr = SMAStrategy(
        params={"short_window": 5, "long_window": 20, "stop_loss_atr": 2.5, "trailing_stop_atr": 3.0},
        price_repo=repo,
    )
    assert sma_atr.risk_manager.stop_loss_atr == 2.5
    assert sma_atr.risk_manager.take_profit_pct == 0.0

    # #68: Keltner never emits non-zero signal_strength when signal == 0
    kc_out = KeltnerChannelStrategy(price_repo=repo).generate_signals("AAA.NS")
    zero_sig = kc_out["signal"] == 0
    assert (kc_out.loc[zero_sig, "signal_strength"] == 0.0).all()

    # #68: ATRTrailingStops signal_strength is NOT tautologically constant across active entries
    atr_out = ATRTrailingStops(price_repo=repo).generate_signals("AAA.NS")
    active_str = atr_out.loc[atr_out["signal"] != 0, "signal_strength"].dropna()
    if len(active_str) >= 3:
        assert active_str.nunique() > 1

    # #68: ADX Wilder smoothing does NOT seed bar 0 with fake 0.0
    h = np.linspace(101.0, 130.0, 40)
    lo = np.linspace(99.0, 128.0, 40)
    c = np.linspace(100.0, 129.0, 40)
    pdi, mdi, _ = _calculate_adx_core_njit(h, lo, c, 14)
    # Bar 14 (first valid Wilder sum over bars 1..14) must be finite, bar 13 NaN
    assert np.isnan(pdi[13]) and np.isfinite(pdi[14])

    # #68: Empty inputs return clean empty MultiIndex without KeyError
    empty_repo = _MemPriceRepo(panel.iloc[0:0])
    assert DisparityIndexStrategy(price_repo=empty_repo).generate_signals([]).empty
    rsi_empty = RSIStrategy(price_repo=empty_repo).generate_signals("AAA.NS")
    assert rsi_empty.empty and isinstance(rsi_empty.index, pd.MultiIndex)

    # #66: TriangleBreakout runs cleanly with x_predict = max_lb
    tri_out = TriangleBreakout(price_repo=repo).generate_signals("AAA.NS")
    assert not tri_out.empty


# ---------------------------------------------------------------------------
# #72: StrategyOptimizer sums num_trades across folds rather than averaging
# ---------------------------------------------------------------------------
def test_issue_72_walk_forward_cv_sums_num_trades_across_folds():
    with StrategyOptimizer(
        strategy_class=_UnderperformingStrat,
        db_config=None,
        search_space={},
        tickers=["AAA.NS"],
        start_date="2023-01-01",
        end_date="2024-12-31",
        cv_folds=2,
        n_jobs=1,
    ) as opt:
        f0 = opt._evaluate_fold({}, 0)["portfolio_metrics"]["num_trades"]
        f1 = opt._evaluate_fold({}, 1)["portfolio_metrics"]["num_trades"]
        agg, _ = opt.walk_forward_cv({})
        assert agg is not None
        assert np.isclose(agg["num_trades"], f0 + f1, atol=1e-9)
