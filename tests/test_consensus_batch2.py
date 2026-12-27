# trading_system/tests/test_consensus_batch2.py

"""Regression tests for Batch 2 consensus fixes (#87, #55, #91, #92, #69, #84, #85, #86)."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import event, text

import main as root_main
import src.collectors.data_collector as data_collector_mod
import src.pipelines.daily_signals as daily_signals_mod
import src.pipelines.validate_ensemble as validate_ensemble_mod
from src.collectors.universe_collector import UniverseCollector
from src.data.cache import TTLCache
from src.database.config import DatabaseConfig
from src.optimizer.hypothesis_testing import evaluate_ensemble_significance
from src.optimizer.performance_evaluator import PerformanceEvaluator
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.pipelines.daily_signals import (
    _PrefetchedPricePanel,
    _load_ticker_metadata,
    _parse_args as parse_daily_args,
    generate_daily_signals,
)
from src.pipelines.optimize import resolve_scope_tickers
from src.pipelines.validate_ensemble import (
    _daily_excess_sharpe,
    _empirical_trial_sr_std,
)
from src.strategies.base_strat import BaseStrategy


# ---------------------------------------------------------------------------
# #87: refresh_state ordinal cycle + overdue catch-up
# ---------------------------------------------------------------------------
def test_issue_87_refresh_cycle_and_overdue_catchup(monkeypatch):
    engine = __import__("sqlalchemy").create_engine("sqlite:///:memory:")
    real_datetime = datetime
    fixed = real_datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    while ((fixed.toordinal() % 30) + 1) == fixed.day:
        fixed = fixed + timedelta(days=1)

    class _FixedDatetime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed if tz is None else fixed.astimezone(tz)

    monkeypatch.setattr(data_collector_mod, "datetime", _FixedDatetime)
    try:
        with patch("src.collectors.data_collector.create_db_engine", return_value=engine):
            orchestrator = data_collector_mod.DataCollectionOrchestrator(
                max_workers=1, request_delay=0.0, batch_delay=0.0
            )

        orchestrator.price_collector = MagicMock()
        orchestrator.info_collector = MagicMock()
        orchestrator.statements_collector = MagicMock()
        orchestrator.statements_collector.financial_statements = []
        orchestrator.price_collector.get_tickers_for_refresh_cycle.return_value = [
            "FRESH.NS"
        ]
        recent = (fixed.date() - timedelta(days=5)).isoformat()
        old = (fixed.date() - timedelta(days=35)).isoformat()
        states = {
            "FRESH.NS": {"last_full_refresh": recent},
            "OLD.NS": {"last_full_refresh": old},
            "NEVER.NS": None,
            "STALE.NS": {"last_full_refresh": recent},
        }
        orchestrator.price_collector.get_refresh_state.side_effect = (
            lambda ticker: states[ticker]
        )
        orchestrator.price_collector.refresh_data_batch.side_effect = (
            lambda tickers, **kw: (list(tickers), {})
        )
        orchestrator.price_collector.fetch_and_save_batch.side_effect = (
            lambda tickers, **kw: (list(tickers), {})
        )

        results = orchestrator.run_collection_cycle(
            ["FRESH.NS", "OLD.NS", "NEVER.NS", "STALE.NS"]
        )

        expected_cycle = (fixed.toordinal() % 30) + 1
        assert results["status"] == "ok"
        assert results["cycle_day"] == expected_cycle
        assert expected_cycle != fixed.day

        refresh_tickers = orchestrator.price_collector.refresh_data_batch.call_args.args[0]
        assert set(refresh_tickers) == {"FRESH.NS", "OLD.NS", "NEVER.NS"}
        incremental = orchestrator.price_collector.fetch_and_save_batch.call_args.args[0]
        assert incremental == ["STALE.NS"]

        update_calls = orchestrator.price_collector.update_refresh_state.call_args_list
        assert update_calls
        assert all(call.args[2] == expected_cycle for call in update_calls)
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #55: empty-signal fold status
# ---------------------------------------------------------------------------
class _EmptyStrategy(BaseStrategy):
    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        return pd.DataFrame(columns=["ticker", "date", "close", "signal", "position"])


def test_issue_55_empty_signals_fold_returns_empty_status():
    with StrategyOptimizer(
        strategy_class=_EmptyStrategy,
        db_config=None,
        search_space={},
        tickers=["AAA.NS"],
        start_date="2023-01-01",
        end_date="2024-12-31",
        cv_folds=1,
        n_jobs=1,
    ) as opt:
        res = opt._evaluate_fold({}, 0)
        assert res["status"] == "empty"

        agg, ticker_metrics = opt.walk_forward_cv({})
        assert agg is None
        assert ticker_metrics is None

        opt._generate_signals_batch = lambda *args, **kwargs: {
            "AAA.NS": pd.DataFrame()
        }
        opt._evaluation_cache.clear()
        res_all_empty = opt._evaluate_fold({}, 0)
        assert res_all_empty["status"] == "empty"


# ---------------------------------------------------------------------------
# #91: TTLCache over-eviction clamp
# ---------------------------------------------------------------------------
def test_issue_91_ttl_cache_clamps_eviction_batches():
    cache = TTLCache(max_size=10, evict_count=20)
    for i in range(11):
        cache.set(f"k{i}", i)
    assert len(cache) == 10

    # Existing semantics preserved for evict_count < max_size.
    cache2 = TTLCache(max_size=3, evict_count=2)
    for i in range(4):
        cache2.set(f"k{i}", i)
    assert len(cache2) == 2
    assert cache2.get("k0") is None
    assert cache2.get("k1") is None


# ---------------------------------------------------------------------------
# #92: short/full-window Sortino consistency
# ---------------------------------------------------------------------------
def test_issue_92_ensemble_sortino_matches_daily_excess_formula():
    pattern = [0.012, -0.006, 0.004, -0.009, 0.002, 0.008, -0.003, -0.001]
    for n in (20, 84):
        dates = pd.bdate_range("2024-01-01", periods=n)
        returns = pd.Series(
            (pattern * ((n // len(pattern)) + 1))[:n], index=dates, dtype=float
        )
        benchmark = pd.Series(np.tile([0.002, -0.001], n)[:n], index=dates)
        res = evaluate_ensemble_significance(returns, benchmark, n_bootstrap=50)
        expected_sortino = PerformanceEvaluator._calculate_metrics_from_returns(
            returns
        )["sortino_ratio"]
        assert res["sortino"] == pytest.approx(expected_sortino, rel=1e-6, abs=1e-9)
        if n < 60:
            assert res["ann_return"] == pytest.approx(
                float((1.0 + returns).prod() - 1.0), abs=1e-12
            )


# ---------------------------------------------------------------------------
# #69: empirical daily trial_sr_std
# ---------------------------------------------------------------------------
def test_issue_69_empirical_trial_sr_std_and_dsr_forwarding():
    dates = pd.bdate_range("2024-01-01", periods=80)
    streams = [
        pd.Series(0.001 * np.arange(80) * (i + 1) / 80 + 0.002 * i, index=dates)
        for i in range(3)
    ]
    expected_srs = [_daily_excess_sharpe(s) for s in streams]
    expected_std = float(np.std(expected_srs, ddof=1))
    assert _empirical_trial_sr_std(streams) == pytest.approx(expected_std)
    assert _empirical_trial_sr_std(streams[:1]) is None

    rng = np.random.default_rng(42)
    idx = pd.bdate_range("2024-01-01", periods=120)
    strategy_returns = pd.Series(rng.normal(0.002, 0.01, 120), index=idx)
    benchmark_returns = pd.Series(np.zeros(120), index=idx)
    low_dispersion = evaluate_ensemble_significance(
        strategy_returns,
        benchmark_returns,
        n_trials=5,
        trial_sr_std=0.01,
        n_bootstrap=50,
    )
    high_dispersion = evaluate_ensemble_significance(
        strategy_returns,
        benchmark_returns,
        n_trials=5,
        trial_sr_std=0.5,
        n_bootstrap=50,
    )
    assert high_dispersion["dsr"] < low_dispersion["dsr"]


def test_issue_69_audit_technical_ensemble_passes_empirical_std(monkeypatch):
    dates = pd.bdate_range("2024-01-01", periods=40)
    active = pd.DataFrame(
        [
            {
                "strategy_name": "sma_crossover",
                "scope_type": "market_cap",
                "scope_value": "large_cap",
                "params_json": "{}",
                "train_score": 1.0,
            },
            {
                "strategy_name": "rsi",
                "scope_type": "market_cap",
                "scope_value": "large_cap",
                "params_json": "{}",
                "train_score": 1.0,
            },
        ]
    )

    class _FakeRepo:
        def __init__(self, engine):
            pass

        def list_active_params(self):
            return active.copy()

    class _FakePriceRepo:
        def __init__(self, *args, **kwargs):
            pass

        def get_historical_prices(self, *args, **kwargs):
            return pd.DataFrame()

    class _FakeStrategy:
        def __init__(self, *args, **kwargs):
            pass

        def generate_signals(self, *args, **kwargs):
            return pd.DataFrame()

    monkeypatch.setattr(validate_ensemble_mod, "create_db_engine", lambda *a: MagicMock())
    monkeypatch.setattr(validate_ensemble_mod, "StrategyParamsRepository", _FakeRepo)
    monkeypatch.setattr(validate_ensemble_mod, "PriceRepository", _FakePriceRepo)
    monkeypatch.setattr(validate_ensemble_mod, "resolve_scope_tickers", lambda *a, **k: ["T.NS"])
    monkeypatch.setattr(
        validate_ensemble_mod.CrossSectionalFactorEngine,
        "_pivot_ohlcv",
        staticmethod(lambda prices: {"close": pd.DataFrame()}),
    )
    monkeypatch.setattr(
        validate_ensemble_mod,
        "compute_buy_and_hold_returns",
        lambda close_wide: pd.Series(0.0, index=dates),
    )
    monkeypatch.setattr(
        validate_ensemble_mod,
        "FAST_STRATEGY_REGISTRY",
        {
            "sma_crossover": SimpleNamespace(load=lambda: (_FakeStrategy, {})),
            "rsi": SimpleNamespace(load=lambda: (_FakeStrategy, {})),
        },
    )
    monkeypatch.setattr(
        validate_ensemble_mod,
        "instantiate_strategy",
        lambda *a, **k: _FakeStrategy(),
    )
    monkeypatch.setattr(validate_ensemble_mod, "_extract_signals_dict", lambda raw: {})

    stream_iter = iter(
        [
            pd.Series(np.linspace(0.001, 0.003, 40), index=dates),
            pd.Series(np.linspace(-0.001, 0.002, 40), index=dates),
        ]
    )
    monkeypatch.setattr(
        validate_ensemble_mod,
        "build_portfolio_weights_and_returns",
        lambda signals: (None, None, next(stream_iter)),
    )

    captured_kwargs = []

    def _fake_eval(*args, **kwargs):
        captured_kwargs.append(kwargs)
        return {}

    monkeypatch.setattr(
        validate_ensemble_mod, "evaluate_ensemble_significance", _fake_eval
    )

    _, ensembles, ret_matrix = validate_ensemble_mod.audit_technical_ensemble_and_neff(
        DatabaseConfig(url="sqlite:///:memory:")
    )
    assert set(ensembles.keys()) == {"TECH_TRAIN_WEIGHTED_OOS", "TECH_EQUAL_WEIGHT_OOS"}
    expected_std = _empirical_trial_sr_std(
        [ret_matrix[col] for col in ret_matrix.columns]
    )
    assert len(captured_kwargs) == 2
    for kwargs in captured_kwargs:
        assert kwargs["n_trials"] == 2
        assert kwargs["trial_sr_std"] == pytest.approx(expected_std)


# ---------------------------------------------------------------------------
# #84: shared price panel + indexed scope resolution
# ---------------------------------------------------------------------------
def test_issue_84_prefetched_panel_slices_and_delegates():
    dates = pd.bdate_range("2024-01-01", periods=5)
    rows = []
    for ticker, offset in (("A.NS", 0.0), ("B.NS", 10.0)):
        for i, dt in enumerate(dates):
            close = 100.0 + offset + i
            rows.append(
                {
                    "ticker": ticker,
                    "date": dt,
                    "open": close - 0.5,
                    "high": close + 1.0,
                    "low": close - 1.0,
                    "close": close,
                    "volume": 1000.0 + i,
                }
            )
    panel = pd.DataFrame(rows).set_index(["ticker", "date"]).sort_index()
    fallback = MagicMock()
    fallback.get_historical_prices.return_value = pd.DataFrame({"sentinel": [1]})
    view = _PrefetchedPricePanel(
        panel,
        fallback,
        start_date=str(dates[0].date()),
        end_date=str(dates[-1].date()),
    )

    multi = view.get_historical_prices(
        ["A.NS", "B.NS"],
        from_date=str(dates[1].date()),
        to_date=str(dates[3].date()),
        columns=["close"],
    )
    assert isinstance(multi.index, pd.MultiIndex)
    assert list(multi.columns) == ["close"]
    assert multi.index.get_level_values("date").min() == dates[1]
    assert multi.index.get_level_values("date").max() == dates[3]
    assert fallback.get_historical_prices.call_count == 0

    single = view.get_historical_prices(
        "A.NS",
        from_date=str(dates[1].date()),
        to_date=str(dates[3].date()),
        columns=["close"],
    )
    assert isinstance(single.index, pd.DatetimeIndex)
    assert list(single["close"]) == [101.0, 102.0, 103.0]

    tail = view.get_historical_prices(["A.NS"], lookback=2, columns=["close"])
    assert list(tail["close"]) == [103.0, 104.0]

    # Returned frames are copies and cannot corrupt the shared panel.
    single.iloc[0, 0] = -999.0
    again = view.get_historical_prices(
        "A.NS", from_date=str(dates[1].date()), to_date=str(dates[1].date())
    )
    assert again["close"].iloc[0] == 101.0

    # Outside bounds/source/tickers fall back to the underlying repository.
    view.get_historical_prices(["A.NS"], from_date="2023-12-31")
    view.get_historical_prices(["A.NS"], to_date=str(dates[-1].date() + pd.Timedelta(days=1)))
    view.get_historical_prices(["A.NS"], data_source="other")
    view.get_historical_prices(["UNKNOWN.NS"])
    assert fallback.get_historical_prices.call_count == 4


def test_issue_84_generate_daily_signals_uses_one_prefetched_panel(tmp_path, monkeypatch):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'panel.db'}")
    engine = __import__("src.database.engine", fromlist=["create_db_engine"]).create_db_engine(db_config)
    dates = pd.bdate_range(end=pd.Timestamp.today().normalize(), periods=200)
    rows = []
    rng = np.random.default_rng(11)
    for i in range(4):
        tk = f"P{i}.NS"
        rets = rng.normal(0.0005, 0.012, len(dates))
        px = 100.0 * np.cumprod(1.0 + rets)
        rows.append(
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates.strftime("%Y-%m-%d"),
                    "open": px * 0.999,
                    "high": px * 1.01,
                    "low": px * 0.99,
                    "close": px,
                    "volume": 500_000.0,
                    "data_source": "yfinance",
                }
            )
        )
    try:
        with engine.begin() as conn:
            pd.concat(rows, ignore_index=True).to_sql("daily_prices", conn, index=False)
    finally:
        engine.dispose()

    from src.data import PriceRepository

    original = PriceRepository.get_historical_prices
    calls = []

    def _spy(self, *args, **kwargs):
        calls.append((args, kwargs))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(PriceRepository, "get_historical_prices", _spy)
    signals_df, _, _, _ = generate_daily_signals(
        db_config=db_config,
        strategy_names=["sma_crossover"],
        tickers=[f"P{i}.NS" for i in range(4)],
        include_factors=True,
        factor_names=["low_volatility_bab"],
        persist_signals=False,
    )
    assert not signals_df.empty
    assert len(calls) == 1


def test_issue_84_resolve_scope_tickers_uses_indexed_queries(tmp_path):
    engine = __import__("sqlalchemy").create_engine("sqlite://")
    try:
        prices = pd.DataFrame(
            {
                "ticker": ["AAA.NS", "BBB.BO", "CCC.NS"],
                "date": ["2024-01-02"] * 3,
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
                "volume": 1000,
                "data_source": "yfinance",
            }
        )
        universe = pd.DataFrame(
            {
                "as_of_date": ["2026-12-25"] * 3,
                "index_name": ["NIFTY 100"] * 2 + ["NIFTY MIDCAP 150"],
                "ticker": ["AAA.NS", "BBB.NS", "CCC.NS"],
                "symbol": ["AAA", "BBB", "CCC"],
                "company_name": ["A", "B", "C"],
                "industry": ["IT", "IT", "Energy"],
                "market_cap_tier": ["large_cap", "large_cap", "mid_cap"],
                "isin": ["I1", "I2", "I3"],
                "series": ["EQ", "EQ", "EQ"],
            }
        )
        with engine.begin() as conn:
            prices.to_sql("daily_prices", conn, index=False)
            universe.to_sql("universe_membership", conn, index=False)

        statements = []

        def _capture(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        event.listen(engine, "before_cursor_execute", _capture)
        try:
            assert resolve_scope_tickers(engine, "ticker", "AAA.NS") == ["AAA.NS"]
            ticker_sql = " ".join(statements).upper()
            assert "FROM DAILY_PRICES WHERE TICKER" in ticker_sql
            assert "LIMIT 1" in ticker_sql
            assert "SELECT DISTINCT TICKER FROM DAILY_PRICES ORDER BY TICKER" not in ticker_sql

            assert resolve_scope_tickers(engine, "ticker", "MISSING.NS") == []

            statements.clear()
            selected = resolve_scope_tickers(engine, "global", "*")
            assert selected == ["AAA.NS", "BBB.BO", "CCC.NS"]
            global_sql = " ".join(statements).upper()
            assert "FROM DAILY_PRICES WHERE TICKER IN" in global_sql
            assert "SELECT DISTINCT TICKER FROM DAILY_PRICES ORDER BY TICKER" not in global_sql

            statements.clear()
            tier_selected = resolve_scope_tickers(engine, "market_cap", "large_cap")
            assert tier_selected == ["AAA.NS", "BBB.BO"]
            tier_sql = " ".join(statements).upper()
            assert "FROM DAILY_PRICES WHERE TICKER IN" in tier_sql
        finally:
            event.remove(engine, "before_cursor_execute", _capture)
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #85: fail-closed metadata, allocation check, collector status/CLI guards
# ---------------------------------------------------------------------------
def test_issue_85_metadata_strict_and_degraded_cli_opt_out(tmp_path, monkeypatch):
    engine = __import__("sqlalchemy").create_engine("sqlite://")
    try:
        with patch.object(
            daily_signals_mod,
            "UniverseCollector",
            side_effect=RuntimeError("universe db down"),
        ):
            with pytest.raises(RuntimeError, match="universe db down"):
                _load_ticker_metadata(engine, ["AAA.NS"])
            assert _load_ticker_metadata(
                engine, ["AAA.NS"], strict_metadata=False
            ) == ({}, {})
    finally:
        engine.dispose()

    args = parse_daily_args(["--strategies", "sma_crossover", "--allocate"])
    assert args.allow_degraded_metadata is False
    args_allowed = parse_daily_args(
        ["--strategies", "sma_crossover", "--allocate", "--allow-degraded-metadata"]
    )
    assert args_allowed.allow_degraded_metadata is True

    # --allocate fails closed with empty metadata unless explicitly allowed.
    monkeypatch.setattr(
        daily_signals_mod.DatabaseConfig,
        "default",
        staticmethod(lambda *a, **k: DatabaseConfig(url=f"sqlite:///{tmp_path / 'cli.db'}")),
    )
    monkeypatch.setattr(
        daily_signals_mod, "resolve_scope_tickers", lambda *a, **k: ["AAA.NS"]
    )
    signal_frame = pd.DataFrame(
        {
            "ticker": ["AAA.NS"],
            "date": [pd.Timestamp.today().normalize()],
            "strategy_name": ["sma_crossover"],
            "signal": [1],
            "signal_strength": [0.5],
            "strategy_weight": [1.0],
            "position": [1],
        }
    )
    monkeypatch.setattr(
        daily_signals_mod,
        "generate_daily_signals",
        lambda **kwargs: (signal_frame, {"sma_crossover": 1.0}, {}, {"AAA.NS": 100.0}),
    )
    with pytest.raises(RuntimeError, match="universe_membership metadata"):
        daily_signals_mod.main(["--strategies", "sma_crossover", "--allocate"])

    # With the explicit opt-out, allocation proceeds.
    monkeypatch.setattr(
        daily_signals_mod,
        "compute_trailing_volatility_and_close",
        lambda *a, **k: ({}, {"AAA.NS": 100.0}),
    )
    monkeypatch.setattr(
        daily_signals_mod,
        "compute_latest_market_regime",
        lambda *a, **k: {
            "date": "2026-12-25",
            "regime": "BULL_CALM",
            "exposure_multiplier": 1.0,
            "breadth_50dma": 0.5,
            "breadth_200dma": 0.5,
            "vol_ratio": 1.0,
            "dispersion_20d": 0.01,
        },
    )
    monkeypatch.setattr(
        daily_signals_mod, "load_holdings_state", lambda *a, **k: {}
    )

    class _FakeAllocator:
        def __init__(self, config):
            self.config = config

        def allocate(self, *args, **kwargs):
            return pd.DataFrame(columns=["ticker", "target_weight"])

    monkeypatch.setattr(daily_signals_mod, "SignalStrengthAllocator", _FakeAllocator)
    out = daily_signals_mod.main(
        ["--strategies", "sma_crossover", "--allocate", "--allow-degraded-metadata"]
    )
    assert isinstance(out, pd.DataFrame)


def test_issue_85_collector_status_and_raise_on_critical():
    engine = __import__("sqlalchemy").create_engine("sqlite:///:memory:")
    try:
        with patch("src.collectors.data_collector.create_db_engine", return_value=engine):
            orchestrator = data_collector_mod.DataCollectionOrchestrator(
                max_workers=1, request_delay=0.0, batch_delay=0.0
            )
        orchestrator.price_collector = MagicMock()
        orchestrator.info_collector = MagicMock()
        orchestrator.statements_collector = MagicMock()
        orchestrator.statements_collector.financial_statements = []
        orchestrator.price_collector.get_tickers_for_refresh_cycle.return_value = [
            "AAA.NS"
        ]
        orchestrator.price_collector.get_refresh_state.return_value = None
        orchestrator.price_collector.refresh_data_batch.return_value = ([], {})
        orchestrator.price_collector.fetch_and_save_batch.return_value = ([], {})

        with patch.object(
            orchestrator,
            "_process_financial_statements",
            side_effect=RuntimeError("critical boom"),
        ):
            results = orchestrator.run_collection_cycle(["AAA.NS"])
        assert results["status"] == "error"
        assert any("critical boom" in err for err in results["errors"])

        with patch.object(
            orchestrator,
            "_process_financial_statements",
            side_effect=RuntimeError("critical boom"),
        ):
            with pytest.raises(RuntimeError, match="critical boom"):
                orchestrator.run_collection_cycle(["AAA.NS"], raise_on_critical=True)
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #86: universe completeness gate + nifty500 default
# ---------------------------------------------------------------------------
def _tier_csv_frame(n: int, prefix: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Symbol": [f"{prefix}{i}" for i in range(n)],
            "Company Name": [f"Company {prefix}{i}" for i in range(n)],
            "Industry": ["IT"] * n,
            "ISIN Code": [f"INE{i:09d}" for i in range(n)],
            "Series": ["EQ"] * n,
        }
    )


def test_issue_86_universe_completeness_gate_blocks_partial_snapshots():
    engine = __import__("sqlalchemy").create_engine("sqlite:///:memory:")
    try:
        collector = UniverseCollector(engine)
        full_responses = {
            "nifty100": _tier_csv_frame(100, "L"),
            "midcap150": _tier_csv_frame(150, "M"),
            "smallcap250": _tier_csv_frame(250, "S"),
        }

        def _fetch(url, **kwargs):
            for key, frame in _response_map.items():
                if key in url:
                    return frame.copy()
            raise AssertionError(f"Unexpected URL: {url}")

        _response_map = full_responses
        with patch.object(collector, "fetch_index_csv", side_effect=_fetch):
            combined = collector.sync_nifty500(as_of_date=date(2026, 12, 25))
        assert len(combined) == 500
        with engine.connect() as conn:
            count_before = conn.execute(
                text("SELECT COUNT(*) FROM universe_membership")
            ).scalar()
        assert count_before == 500

        partial_responses = dict(full_responses)
        partial_responses["smallcap250"] = _tier_csv_frame(10, "S")
        _response_map = partial_responses
        with patch.object(collector, "fetch_index_csv", side_effect=_fetch):
            with pytest.raises(ValueError, match="Incomplete universe snapshot"):
                collector.sync_nifty500(as_of_date=date(2026, 12, 26))

        with engine.connect() as conn:
            total_after = conn.execute(
                text("SELECT COUNT(*) FROM universe_membership")
            ).scalar()
            later_rows = conn.execute(
                text(
                    "SELECT COUNT(*) FROM universe_membership "
                    "WHERE as_of_date = '2026-12-26'"
                )
            ).scalar()
        assert total_after == 500
        assert later_rows == 0
    finally:
        engine.dispose()


def test_issue_86_main_defaults_to_nifty500_and_fails_loudly(monkeypatch):
    assert root_main._parse_args([]).universe_source == "nifty500"
    assert root_main._parse_args(["--universe-source", "excel"]).universe_source == "excel"

    monkeypatch.setattr(
        root_main,
        "load_universe_tickers",
        lambda sync_first=False: (_ for _ in ()).throw(RuntimeError("nifty sync failed")),
    )
    monkeypatch.setattr(
        root_main,
        "load_tickers",
        lambda *a, **k: (_ for _ in ()).throw(
            AssertionError("Excel fallback must not run when nifty500 fails")
        ),
    )
    with pytest.raises(RuntimeError, match="nifty sync failed"):
        root_main.main()
