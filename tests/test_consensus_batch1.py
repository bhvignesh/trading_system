# trading_system/tests/test_consensus_batch1.py

"""Regression tests for Batch 1 consensus fixes (#57, #58, #61, #72, #76, #77)."""

from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from src.data import StrategyParamsRepository
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.pipelines.daily_signals import generate_daily_signals
from src.pipelines.optimize import (
    _compute_excess_metrics,
    _compute_information_ratio,
    get_data_snapshot,
    optimize_strategy_for_scope,
)
from src.strategies.advanced.garchx_strat import GarchXStrategyStrategy
from src.strategies.advanced.pairs_trading_strat import PairsTradingStrategy
from src.strategies.advanced.prophet_momentum_strat import ProphetMomentumStrategy
from src.strategies.base_strat import BaseStrategy


class _MemPriceRepo:
    def __init__(self, df: pd.DataFrame) -> None:
        self._df = df.sort_index()
        self.calls = []

    def get_historical_prices(self, tickers, lookback=None, from_date=None, to_date=None, **kw):
        self.calls.append(
            {
                "tickers": tickers,
                "lookback": lookback,
                "from_date": from_date,
                "to_date": to_date,
                **kw,
            }
        )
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


class _AlwaysLongStrat(BaseStrategy):
    """Positive-return strategy used for gate/provenance integration tests."""

    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        tks = [ticker] if isinstance(ticker, str) else list(ticker)
        dates = pd.bdate_range(start_date or "2024-01-01", end_date or "2024-12-31")
        rets = np.where(np.arange(len(dates)) % 3 == 0, -0.002, 0.004)
        closes = 100.0 * np.cumprod(1.0 + rets)
        positions = np.ones(len(dates), dtype=int)
        frames = []
        for tk in tks:
            frames.append(
                pd.DataFrame(
                    {
                        "ticker": tk,
                        "date": dates,
                        "open": closes * 0.999,
                        "high": closes * 1.01,
                        "low": closes * 0.99,
                        "close": closes,
                        "signal": positions,
                        "position": positions,
                        "signal_strength": np.ones(len(dates)),
                    }
                )
            )
        return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"])


def _to_sql_prices(engine, tickers=("AAA.NS",), dates=None, closes=None) -> int:
    dates = dates if dates is not None else pd.bdate_range("2024-01-01", "2024-12-31")
    rows = []
    for idx, tk in enumerate(tickers):
        if closes is not None:
            close = np.asarray(closes, dtype=float)
        else:
            close = 100.0 * (1.0005 ** np.arange(len(dates)))
            close = close * (1.0 + 0.02 * idx)
        rows.append(
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates.strftime("%Y-%m-%d"),
                    "open": close * 0.999,
                    "high": close * 1.01,
                    "low": close * 0.99,
                    "close": close,
                    "volume": 500_000.0,
                    "data_source": "yfinance",
                }
            )
        )
    frame = pd.concat(rows, ignore_index=True)
    with engine.begin() as conn:
        frame.to_sql("daily_prices", conn, index=False)
    return len(frame)


def _seed_recent_prices(engine, ticker="AAA.NS", periods=140) -> None:
    end = pd.Timestamp.today().normalize()
    dates = pd.bdate_range(end=end, periods=periods)
    close = 100.0 * (1.001 ** np.arange(len(dates)))
    frame = pd.DataFrame(
        {
            "ticker": ticker,
            "date": dates.strftime("%Y-%m-%d"),
            "open": close * 0.999,
            "high": close * 1.01,
            "low": close * 0.99,
            "close": close,
            "volume": 1_000_000.0,
            "data_source": "yfinance",
        }
    )
    with engine.begin() as conn:
        frame.to_sql("daily_prices", conn, index=False)


# ---------------------------------------------------------------------------
# #57: fail-closed excess activation gate + legacy/row-level daily_signals weights
# ---------------------------------------------------------------------------
def test_issue_57_optimize_gate_fails_closed_when_benchmark_missing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'gate.db'}")
    # Benchmark unavailable (e.g., price DB missing/error) => val_excess_comp is None.
    monkeypatch.setattr(
        "src.pipelines.optimize._compute_equal_weight_benchmark_returns",
        lambda *args, **kwargs: None,
    )

    summary_fail_closed = optimize_strategy_for_scope(
        strategy_name="always_long",
        strategy_class=_AlwaysLongStrat,
        search_space={"step": 1},
        db_config=db_config,
        tickers=["AAA.NS"],
        scope_type="global",
        scope_value="*",
        train_start="2023-01-01",
        train_end="2023-12-31",
        val_start="2024-01-01",
        val_end="2024-06-30",
        cv_folds=1,
        max_evals=1,
        min_trades=0,
        n_jobs=1,
        save_to_db=False,
        require_positive_excess=True,
    )
    assert summary_fail_closed["val_score"] > 0.0
    assert summary_fail_closed["val_excess_composite"] is None
    assert summary_fail_closed["is_active"] is False

    summary_legacy_gate_off = optimize_strategy_for_scope(
        strategy_name="always_long",
        strategy_class=_AlwaysLongStrat,
        search_space={"step": 1},
        db_config=db_config,
        tickers=["AAA.NS"],
        scope_type="global",
        scope_value="*",
        train_start="2023-01-01",
        train_end="2023-12-31",
        val_start="2024-01-01",
        val_end="2024-06-30",
        cv_folds=1,
        max_evals=1,
        min_trades=0,
        n_jobs=1,
        save_to_db=False,
        require_positive_excess=False,
    )
    assert summary_legacy_gate_off["is_active"] is True


def test_issue_57_daily_signals_fail_closed_and_legacy_fallback(tmp_path):
    # Non-legacy DB: column is populated for one sma row, so missing composite rows
    # contribute 0.0 to the strategy mean and to per-ticker weights (no val_score fallback).
    db_path = tmp_path / "signals_populated.db"
    db_config = DatabaseConfig(url=f"sqlite:///{db_path}")
    engine = create_db_engine(db_config)
    try:
        _seed_recent_prices(engine)
        repo = StrategyParamsRepository(engine)
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={"short_window": 5, "long_window": 10, "long_only": True},
            train_start="2020-01-01",
            train_end="2023-12-31",
            val_score=9.0,
            val_excess_composite=None,
        )
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="market_cap",
            scope_value="large_cap",
            params={"short_window": 5, "long_window": 10, "long_only": True},
            train_start="2020-01-01",
            train_end="2023-12-31",
            val_score=9.0,
            val_excess_composite=0.8,
        )

        signals_df, weights, _, _ = generate_daily_signals(
            db_config=db_config,
            strategy_names=["sma_crossover"],
            tickers=["AAA.NS"],
            persist_signals=False,
        )
        # mean includes the missing row as 0.0: (0.0 + 0.8) / 2 = 0.4 (not dropna 0.8)
        assert weights["sma_crossover"] == pytest.approx(0.4)
        # No universe_membership metadata => resolves global row with NULL composite => 0.0
        if not signals_df.empty:
            assert (signals_df["strategy_weight"] == 0.0).all()
    finally:
        engine.dispose()

    # Legacy DB: entire active val_excess_composite column is NULL => val_score fallback.
    db_path_legacy = tmp_path / "signals_legacy.db"
    db_config_legacy = DatabaseConfig(url=f"sqlite:///{db_path_legacy}")
    engine_legacy = create_db_engine(db_config_legacy)
    try:
        _seed_recent_prices(engine_legacy)
        repo_legacy = StrategyParamsRepository(engine_legacy)
        repo_legacy.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={"short_window": 5, "long_window": 10, "long_only": True},
            train_start="2020-01-01",
            train_end="2023-12-31",
            val_score=1.25,
            val_excess_composite=None,
        )
        signals_legacy, weights_legacy, _, _ = generate_daily_signals(
            db_config=db_config_legacy,
            strategy_names=["sma_crossover"],
            tickers=["AAA.NS"],
            persist_signals=False,
        )
        assert weights_legacy["sma_crossover"] == pytest.approx(1.25)
        if not signals_legacy.empty:
            assert (signals_legacy["strategy_weight"] == 1.25).all()
    finally:
        engine_legacy.dispose()


# ---------------------------------------------------------------------------
# #61: Pairs prefix fallback must not emit signals on selection dates
# ---------------------------------------------------------------------------
def _cointegrated_pairs_panel(periods=320, seed=101) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2022-01-03", periods=periods)
    base = 100.0 * np.exp(np.cumsum(rng.normal(0.0002, 0.01, len(dates))))
    a = 1.4 * base + rng.normal(0.0, 0.5, len(dates))
    b = base
    c = 80.0 * np.exp(np.cumsum(rng.normal(0.0, 0.02, len(dates))))
    return pd.concat(
        [
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates,
                    "open": px,
                    "high": px * 1.01,
                    "low": px * 0.99,
                    "close": px,
                    "volume": 1e5,
                }
            )
            for tk, px in (("A.NS", a), ("B.NS", b), ("C.NS", c))
        ],
        ignore_index=True,
    ).set_index(["ticker", "date"])


def test_issue_61_pairs_prefix_fallback_excludes_selection_dates():
    panel = _cointegrated_pairs_panel()
    pts = PairsTradingStrategy(
        params={"lookback_window": 30, "min_data_points": 60},
        price_repo=_MemPriceRepo(panel),
    )

    # No start_date => prefix fallback selects first 50% of fetched bars.
    out_no_start = pts.generate_signals(["A.NS", "B.NS", "C.NS"])
    all_dates = sorted(panel.index.get_level_values("date").unique())
    fetched_tail_len = 252  # default_lookback from _fetch_prices_with_warmup
    fetched_dates = all_dates[-fetched_tail_len:]
    cut_idx = max(60, len(fetched_dates) // 2)
    cutoff = fetched_dates[cut_idx - 1]
    assert not out_no_start.empty
    assert out_no_start.index.min() > cutoff

    # Insufficient pre-start history => cutoff applies to emitted signals too.
    start_date = str(all_dates[10].date())
    end_date = str(all_dates[-1].date())
    out_early_start = pts.generate_signals(
        ["A.NS", "B.NS", "C.NS"], start_date=start_date, end_date=end_date
    )
    assert not out_early_start.empty
    assert out_early_start.index.min() >= pd.Timestamp(start_date)
    early_cutoff = all_dates[max(60, len(all_dates) // 2) - 1]
    assert out_early_start.index.min() > early_cutoff

    # If the whole fetched history is used for selection, emit nothing.
    pts_huge = PairsTradingStrategy(
        params={"lookback_window": 30, "min_data_points": 400},
        price_repo=_MemPriceRepo(panel),
    )
    out_empty = pts_huge.generate_signals(["A.NS", "B.NS", "C.NS"])
    assert out_empty.empty


# ---------------------------------------------------------------------------
# #72: metrics definitions
# ---------------------------------------------------------------------------
def test_issue_72_win_rate_signal_accuracy_and_information_ratio():
    # Flat cash earns rf_daily but is not an "active" day -> win_rate must be 0.0.
    dates = pd.bdate_range("2024-01-01", periods=70)
    flat = pd.DataFrame(
        {
            "close": 100.0,
            "position": 0,
            "signal": 0,
            "mtm_return": 0.0,
        },
        index=dates,
    )
    m_single = PerformanceEvaluator.compute_single_asset_metrics(flat)
    assert m_single["win_rate"] == 0.0
    assert m_single["active_days"] == 0.0
    m_port = PerformanceEvaluator.compute_portfolio_metrics(
        {"A.NS": flat.copy(), "B.NS": flat.copy()}
    )
    assert m_port["win_rate"] == 0.0
    assert m_port["active_days"] == 0.0

    # signal_accuracy: next-open execution uses open[t] -> close[t] for signal[t-1].
    acc_dates = pd.date_range("2024-01-01", periods=5, freq="D")
    close = [90.0, 95.0, 97.0, 100.0, 99.0]
    open_px = [np.nan, 100.0, 96.0, 101.0, 98.0]
    signal = [1, -1, 1, -1, 0]
    df_with_open = pd.DataFrame(
        {
            "close": close,
            "open": open_px,
            "signal": signal,
            "position": signal,
        },
        index=acc_dates,
    )
    df_no_open = df_with_open.drop(columns=["open"])
    # With open returns: all 4 signals disagree with open->close direction -> 0.0.
    assert PerformanceEvaluator._single_signal_accuracy(df_with_open) == pytest.approx(0.0)
    # Close-to-close fallback: 3 of 4 signals agree -> 0.75.
    assert PerformanceEvaluator._single_signal_accuracy(df_no_open) == pytest.approx(0.75)

    multi_with_open = {"A.NS": df_with_open.copy(), "B.NS": df_with_open.copy()}
    multi_no_open = {"A.NS": df_no_open.copy(), "B.NS": df_no_open.copy()}
    metrics_open = PerformanceEvaluator.compute_portfolio_metrics(multi_with_open)
    metrics_close = PerformanceEvaluator.compute_portfolio_metrics(multi_no_open)
    assert metrics_open["signal_accuracy"] == pytest.approx(0.0)
    assert metrics_close["signal_accuracy"] == pytest.approx(0.75)

    # Information ratio = mean(r_strat - r_bnh) / std(r_strat - r_bnh) * sqrt(252)
    idx = pd.bdate_range("2024-01-01", periods=12)
    benchmark = pd.Series(np.linspace(0.001, 0.003, len(idx)), index=idx)
    active = pd.Series(
        [0.001, -0.0005, 0.002, 0.0001, -0.001, 0.0015, 0.0002, -0.0008, 0.0012, 0.0003, -0.0004, 0.001],
        index=idx,
    )
    strategy = benchmark + active
    expected_ir = active.mean() / active.std() * np.sqrt(252.0)
    assert _compute_information_ratio(strategy, benchmark) == pytest.approx(expected_ir)
    assert _compute_information_ratio(benchmark + 0.001, benchmark) == 0.0
    assert _compute_information_ratio(None, benchmark) is None
    assert _compute_information_ratio(pd.Series(dtype=float), benchmark) is None

    excess = _compute_excess_metrics(
        {"cumulative_return": 0.1, "annualized_return": 0.1, "sharpe_ratio": 1.0, "composite_risk_adjusted": 1.0},
        {"cumulative_return": 0.05, "annualized_return": 0.05, "sharpe_ratio": 0.5, "composite_risk_adjusted": 0.5},
        strategy_returns=strategy,
        benchmark_returns=benchmark,
    )
    assert excess["excess_sharpe_ratio"] == pytest.approx(0.5)
    assert excess["information_ratio"] == pytest.approx(expected_ir)
    assert "num_trades" in (PerformanceEvaluator.compute_portfolio_metrics.__doc__ or "")


# ---------------------------------------------------------------------------
# #76: GarchX cache keys include dates + CV uses frozen last-train exog
# ---------------------------------------------------------------------------
def test_issue_76_garchx_cache_keys_include_dates():
    gx = GarchXStrategyStrategy(
        params={"vol_window": 5, "forecast_lookback": 20, "forecast_horizon": 5},
        price_repo=MagicMock(),
    )
    gx.enable_feature_cache = True
    gx.enable_forecast_cache = True

    def _prepared(data: pd.DataFrame) -> pd.DataFrame:
        df = data.copy()
        for lag in range(1, 6):
            for feat in ("return", "vol", "hl", "tr"):
                df[f"lag{lag}_{feat}"] = 0.1
        return df

    gx._prepare_model_features_robust = _prepared
    gx._fit_forecast_robust = lambda train, horizon, ticker_name=None: (1.0, 1, 0.5, 1.0)

    def _raw(dates):
        n = len(dates)
        return pd.DataFrame(
            {
                "open": np.full(n, 100.0),
                "high": np.full(n, 101.0),
                "low": np.full(n, 99.0),
                "close": np.full(n, 100.0),
                "volume": np.full(n, 1000.0),
            },
            index=dates,
        )

    dates1 = pd.bdate_range("2024-01-01", periods=20)
    dates2 = pd.bdate_range("2024-06-03", periods=20)
    res1 = gx._calculate_signals_single_robust(_raw(dates1), True, "AAA.NS")
    res2 = gx._calculate_signals_single_robust(_raw(dates2), True, "AAA.NS")
    assert len(gx._forecast_cache) == 2
    assert len(gx._feature_cache) == 2
    assert res1.index.max() == dates1[-1]
    assert res2.index.max() == dates2[-1]


def test_issue_76_garchx_cv_uses_frozen_train_exog(monkeypatch):
    import src.strategies.advanced.garchx_strat as garchx_mod

    gx = GarchXStrategyStrategy(
        params={"vol_window": 5, "forecast_lookback": 50, "forecast_horizon": 5, "pca_components": 3},
        price_repo=MagicMock(),
    )
    exog_cols = [f"lag{l}_{feat}" for l in range(1, 6) for feat in ("return", "vol", "hl", "tr")]

    def _make_frame(dates, seed, exog_shift=0.0):
        rng = np.random.default_rng(seed)
        df = pd.DataFrame(index=dates)
        df["log_return"] = rng.normal(0.0, 1.0, len(dates))
        for i, col in enumerate(exog_cols):
            df[col] = rng.normal(0.0, 1.0, len(dates)) + i * 0.01 + exog_shift
        return df

    train_idx = pd.bdate_range("2023-01-02", periods=80)
    test_idx = pd.bdate_range("2023-05-01", periods=12)
    train = _make_frame(train_idx, 7)
    test_a = _make_frame(test_idx, 8)
    test_b = test_a.copy()
    test_b[exog_cols] = test_b[exog_cols] + 25.0  # perturb future exog values

    captured_x = []

    class _FakeForecast:
        def __init__(self, value, horizon):
            self.mean = pd.DataFrame(np.full((1, horizon), value))
            self.variance = pd.DataFrame(np.ones((1, horizon)))

    class _FakeResult:
        convergence_flag = 0
        aic = 1.0

        def forecast(self, horizon, x=None, method="analytic", simulations=0, reindex=False):
            if isinstance(x, pd.DataFrame):
                arr = x.to_numpy(dtype=float)
                assert np.allclose(arr, arr[0])
                captured_x.append(arr.copy())
                value = float(arr[0].sum())
            elif isinstance(x, dict):
                values = [np.asarray(v).reshape(-1) for v in x.values()]
                assert all(np.allclose(v, v[0]) for v in values)
                captured_x.append({k: np.asarray(v).copy() for k, v in x.items()})
                value = float(sum(v[0] for v in values))
            else:
                value = 0.0
            return _FakeForecast(value, horizon)

    class _FakeModel:
        def fit(self, **kwargs):
            return _FakeResult()

    monkeypatch.setattr(garchx_mod, "arch_model", lambda *args, **kwargs: _FakeModel())

    result_a = gx._train_model_on_fold_robust(train, test_a, 0, "AAA.NS")
    result_b = gx._train_model_on_fold_robust(train, test_b, 0, "AAA.NS")
    assert result_a is not None and result_b is not None
    assert np.isfinite(result_a["mse"])
    assert result_a["mse"] == pytest.approx(result_b["mse"])
    assert len(captured_x) >= 2
    # Forecast input was the frozen last training row (transformed), not test exog.
    first_train_row = train[exog_cols].iloc[-1].to_numpy(dtype=float)
    pca = result_a["pca"]
    if pca is not None:
        clipped = np.clip(
            first_train_row,
            [result_a["winsorize_params"][c][0] for c in exog_cols],
            [result_a["winsorize_params"][c][1] for c in exog_cols],
        )
        expected = pca.transform(clipped.reshape(1, -1))
        assert np.allclose(captured_x[0], expected)


# ---------------------------------------------------------------------------
# #77: GarchX warm-up fetch/slicing + Prophet horizon anchoring
# ---------------------------------------------------------------------------
def test_issue_77_garchx_warmup_fetch_and_signal_slicing():
    full_dates = pd.bdate_range("2023-01-02", periods=220)
    close = 100.0 * (1.0005 ** np.arange(len(full_dates)))
    panel = pd.concat(
        [
            pd.DataFrame(
                {
                    "ticker": "AAA.NS",
                    "date": full_dates,
                    "open": close * 0.999,
                    "high": close * 1.01,
                    "low": close * 0.99,
                    "close": close,
                    "volume": 100_000.0,
                }
            )
        ],
        ignore_index=True,
    ).set_index(["ticker", "date"])
    repo = _MemPriceRepo(panel)
    gx = GarchXStrategyStrategy(
        params={"mode": "train", "forecast_lookback": 50, "forecast_horizon": 5, "vol_window": 5},
        price_repo=repo,
    )
    start_date = str(full_dates[150].date())
    end_date = str(full_dates[210].date())

    def _fake_signals(data, latest_only, ticker_name=None):
        idx = data.index
        n = len(idx)
        return pd.DataFrame(
            {
                "open": np.full(n, 100.0),
                "high": np.full(n, 101.0),
                "low": np.full(n, 99.0),
                "close": np.full(n, 100.0),
                "signal": np.ones(n, dtype=int),
                "signal_strength": np.ones(n),
            },
            index=idx,
        )

    gx._calculate_signals_single_robust = _fake_signals
    out = gx.generate_signals(["AAA.NS"], start_date=start_date, end_date=end_date)
    assert not out.empty
    dates_out = pd.to_datetime(out.index.get_level_values("date"))
    assert dates_out.min() >= pd.Timestamp(start_date)
    assert dates_out.max() <= pd.Timestamp(end_date)
    assert repo.calls
    first_call = repo.calls[0]
    assert first_call["from_date"] is not None
    assert pd.Timestamp(first_call["from_date"]) < pd.Timestamp(start_date)

    # Training/prefetch also request pre-start warm-up history.
    repo.calls.clear()
    gx._prefetch_ticker_data(["AAA.NS"], start_date=start_date, end_date=end_date)
    assert repo.calls
    assert pd.Timestamp(repo.calls[-1]["from_date"]) < pd.Timestamp(start_date)

    repo.calls.clear()
    gx._prepare_model_features_robust = lambda data: pd.DataFrame()
    gx._train_single_ticker_model("AAA.NS", start_date=start_date, end_date=end_date)
    assert repo.calls
    assert pd.Timestamp(repo.calls[-1]["from_date"]) < pd.Timestamp(start_date)


def test_issue_77_prophet_future_dates_anchored_to_latest_current_date():
    strat = ProphetMomentumStrategy(
        params={
            "use_regressors": False,
            "regime_override": False,
            "horizon_short": 7,
            "horizon_mid": 14,
            "horizon_long": 30,
        },
        price_repo=MagicMock(),
    )
    dates = pd.date_range("2023-11-01", periods=120, freq="D")
    df_hist = pd.DataFrame({"ds": dates, "y": 100.0 + np.arange(len(dates)) * 0.2})
    current_date = dates[-1]

    class _FakeProphet:
        def __init__(self):
            # History ends ~100 days BEFORE the current df_hist date.
            self.history = pd.DataFrame(
                {"ds": pd.date_range("2023-01-01", periods=200, freq="D")}
            )
            self.regressors = {}
            self.future_seen = None

        def make_future_dataframe(self, periods=0, freq="D", include_history=True):
            return pd.DataFrame(
                {
                    "ds": pd.date_range(
                        self.history["ds"].min(),
                        periods=len(self.history) + int(periods),
                        freq=freq,
                    )
                }
            )

        def predict(self, future):
            self.future_seen = future.copy()
            n = len(future)
            base = 100.0 + np.arange(n) * 0.2
            return pd.DataFrame(
                {
                    "ds": future["ds"],
                    "yhat": base,
                    "yhat_lower": base - 1.0,
                    "yhat_upper": base + 1.0,
                }
            )

    model = _FakeProphet()
    result = strat._generate_signal_for_date(
        "AAA.NS", current_date, df_hist, model=model
    )
    assert model.future_seen is not None
    assert model.future_seen["ds"].max() >= current_date + pd.Timedelta(days=30)
    assert isinstance(result, dict)


# ---------------------------------------------------------------------------
# #58: real data snapshot and data_as_of provenance
# ---------------------------------------------------------------------------
def test_issue_58_data_snapshot_helper_and_optimize_provenance(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'snapshot.db'}")
    engine = create_db_engine(db_config)
    try:
        # Missing table => unknown snapshot, never split dates.
        snap_empty = get_data_snapshot(engine)
        assert snap_empty["data_as_of"] is None
        assert snap_empty["row_count"] == 0
        assert snap_empty["ticker_count"] == 0
        assert snap_empty["fingerprint"] is None

        dates = pd.bdate_range("2024-01-01", "2024-12-31")
        row_count = _to_sql_prices(engine, tickers=("AAA.NS", "BBB.NS"), dates=dates)
        snap = get_data_snapshot(engine)
        assert snap["data_as_of"] == "2024-12-31"
        assert snap["row_count"] == row_count
        assert snap["ticker_count"] == 2
        assert isinstance(snap["fingerprint"], str) and len(snap["fingerprint"]) == 16
    finally:
        engine.dispose()

    summary = optimize_strategy_for_scope(
        strategy_name="always_long",
        strategy_class=_AlwaysLongStrat,
        search_space={"step": 1},
        db_config=db_config,
        tickers=["AAA.NS"],
        scope_type="global",
        scope_value="*",
        train_start="2023-01-01",
        train_end="2023-12-31",
        val_start="2024-01-01",
        val_end="2024-06-30",
        oos_start="2024-07-01",
        oos_end="2025-06-30",
        cv_folds=1,
        max_evals=1,
        min_trades=0,
        n_jobs=1,
        save_to_db=True,
        require_positive_excess=False,
    )
    assert summary["data_as_of"] == "2024-12-31"
    snapshot = summary["metrics"]["data_snapshot"]
    assert snapshot["data_as_of"] == "2024-12-31"
    assert snapshot["row_count"] == row_count
    assert snapshot["ticker_count"] == 2
    assert len(snapshot["fingerprint"]) == 16
    assert "information_ratio" in summary["metrics"]["validation_excess"]

    engine2 = create_db_engine(db_config)
    try:
        active = StrategyParamsRepository(engine2).list_active_params("always_long")
        assert len(active) == 1
        # Persisted data_as_of comes from real MAX(daily_prices.date), NOT oos_end.
        assert active["data_as_of"].iloc[0] == "2024-12-31"
    finally:
        engine2.dispose()
