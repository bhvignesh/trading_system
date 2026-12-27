# trading_system/tests/test_consensus_batch3.py

"""Regression tests for Batch 3 security & run provenance fixes (#89, #90)."""

from datetime import datetime, timezone
import hashlib
import hmac
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import mlflow
import numpy as np
import pandas as pd
import pytest
from hyperopt import hp
from sqlalchemy import create_engine, text

import src.pipelines.daily_signals as daily_signals_mod
import src.pipelines.optimize as optimize_mod
import src.pipelines.validate_ensemble as validate_ensemble_mod
import src.strategies.advanced.garchx_strat as garchx_mod
import src.strategies.advanced.prophet_momentum_strat as prophet_mod
from src.data import (
    PipelineRunTracker,
    QueryExecutor,
    SignalRepository,
    StrategyParamsRepository,
    configure_mlflow_tracking,
    record_pipeline_run,
)
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.optimizer.strategy_optimizer import StrategyOptimizer
from src.strategies.advanced.garchx_strat import GarchXStrategyStrategy
from src.strategies.advanced.prophet_momentum_strat import ProphetMomentumStrategy
from src.strategies.base_strat import BaseStrategy


# ---------------------------------------------------------------------------
# #89: Prophet JSON envelope + validation/retrain
# ---------------------------------------------------------------------------
def _prophet_frame() -> pd.DataFrame:
    dates = pd.date_range("2024-01-01", periods=45, freq="D")
    base = 100.0 + np.arange(len(dates)) * 0.2
    return pd.DataFrame(
        {
            "ds": dates,
            "y": base,
            "open": base * 0.999,
            "high": base * 1.01,
            "low": base * 0.99,
            "volume": 1000.0,
            "rsi": 50.0,
        }
    )


def test_issue_89_prophet_json_envelope_validation_and_retrain(tmp_path, monkeypatch):
    monkeypatch.setattr(prophet_mod, "MODEL_CACHE_DIR", str(tmp_path / "models"))
    monkeypatch.setattr(prophet_mod, "PARAMS_CACHE_DIR", str(tmp_path / "params"))
    assert not hasattr(prophet_mod, "joblib")

    fit_calls = []

    class _FakeProphet:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.regressors = []

        def add_seasonality(self, *args, **kwargs):
            return None

        def add_regressor(self, name):
            self.regressors.append(name)

        def fit(self, df):
            fit_calls.append(df)
            return self

    monkeypatch.setattr(prophet_mod, "Prophet", _FakeProphet)
    monkeypatch.setattr(
        prophet_mod, "model_to_json", lambda model: '{"fake_model": true}'
    )
    sentinel = object()
    from_json_calls = []

    def _fake_from_json(payload):
        from_json_calls.append(payload)
        return sentinel

    monkeypatch.setattr(prophet_mod, "model_from_json", _fake_from_json)

    df = _prophet_frame()
    strat = ProphetMomentumStrategy(
        params={"mode": "forecast"}, price_repo=MagicMock()
    )
    model_path = Path(prophet_mod._get_ticker_model_path("AAA.NS"))
    assert model_path.name == "AAA.NS_prophet_model.json"
    assert not model_path.exists()

    model = strat._train_prophet_model("AAA.NS", df)
    assert isinstance(model, _FakeProphet)
    assert len(fit_calls) == 1
    assert model_path.exists()

    envelope = json.loads(model_path.read_text())
    assert envelope["format"] == "prophet_json_v1"
    assert envelope["model_json"] == '{"fake_model": true}'
    trained_at = datetime.fromisoformat(envelope["trained_at"])
    assert trained_at.tzinfo is not None
    prophet_params = strat._load_prophet_params("AAA.NS")
    expected_regressors = ["open", "high", "low", "volume", "rsi"]
    assert envelope["params_hash"] == strat._compute_prophet_model_hash(
        prophet_params, expected_regressors
    )

    # Valid envelope loads without retraining.
    strat_loader = ProphetMomentumStrategy(
        params={"mode": "forecast"}, price_repo=MagicMock()
    )
    loaded = strat_loader._train_prophet_model("AAA.NS", df)
    assert loaded is sentinel
    assert len(fit_calls) == 1
    assert from_json_calls == ['{"fake_model": true}']

    # Corrupt JSON, wrong format, missing/invalid trained_at, bad params_hash
    # and missing model_json all reject cleanly and retrain/rewrite.
    base_envelope = json.loads(model_path.read_text())
    mutations = ["{not-json"]
    for fn in (
        lambda env: env.update({"format": "wrong_format"}),
        lambda env: env.pop("trained_at", None),
        lambda env: env.update({"trained_at": "not-a-date"}),
        lambda env: env.update({"params_hash": "deadbeef"}),
        lambda env: env.update({"model_json": ""}),
    ):
        env = json.loads(json.dumps(base_envelope))
        fn(env)
        mutations.append(json.dumps(env))

    for _ in mutations:
        model_path.write_text(_)
        loader = ProphetMomentumStrategy(
            params={"mode": "forecast"}, price_repo=MagicMock()
        )
        before = len(fit_calls)
        retrained = loader._train_prophet_model("AAA.NS", df)
        assert isinstance(retrained, _FakeProphet)
        assert len(fit_calls) == before + 1
        repaired = json.loads(model_path.read_text())
        assert repaired["format"] == "prophet_json_v1"
        assert repaired["trained_at"]
        assert repaired["params_hash"]
        assert repaired["model_json"]


# ---------------------------------------------------------------------------
# #89: GarchX manifest verification before pickle load + HMAC
# ---------------------------------------------------------------------------
def _garchx_model_info() -> dict:
    return {
        "model": {"coef": [1.0, 2.0]},
        "pca": None,
        "order": (1, 1),
        "aic": 12.3,
        "mse": 0.1,
        "mae": 0.2,
        "directional_accuracy": 0.55,
        "vol_ratio": 1.1,
        "winsorize_params": {"col": (0.0, 1.0)},
        "n_components": 0,
        "explained_variance_ratio": 0.0,
        "is_backup": False,
        "model_type": "EGARCH-X",
    }


def test_issue_89_garchx_manifest_verification_before_load(tmp_path, monkeypatch):
    monkeypatch.delenv("TRADING_SYSTEM_MODEL_HMAC_KEY", raising=False)
    model_base = tmp_path / "gx_models"
    params = {"model_base_folder": str(model_base)}
    gx = GarchXStrategyStrategy(params=params, price_repo=MagicMock())

    assert gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info()) is True
    safe = gx._safe_model_ticker("AAA.NS")
    model_file = Path(gx.model_cache_folder) / f"{safe}_model.pkl"
    manifest_file = Path(gx.model_cache_folder) / f"{safe}_model.manifest.json"
    assert model_file.exists() and manifest_file.exists()

    manifest = json.loads(manifest_file.read_text())
    model_bytes = model_file.read_bytes()
    assert manifest["sha256"] == hashlib.sha256(model_bytes).hexdigest()
    assert manifest["params_hash"] == gx._get_model_params_hash()
    assert pd.notna(pd.Timestamp(manifest["trained_at"]))
    assert "hmac_sha256" not in manifest

    loader = GarchXStrategyStrategy(params=params, price_repo=MagicMock())
    loaded = loader._load_ticker_model_optimized("AAA.NS")
    assert loaded is not None
    assert loaded["model"] == _garchx_model_info()["model"]
    assert loaded["trained_at"] == manifest["trained_at"]

    # In-memory cache with missing trained_at is rejected when checking as_of_date.
    assert (
        loader._load_ticker_model_optimized(
            "CACHE.NS",
            as_of_date=pd.Timestamp("2024-01-01"),
        )
        is None
    )
    loader._model_cache["MISSING_TS.NS"] = {
        "model": object(),
        "params_hash": loader._get_model_params_hash(),
    }
    assert (
        loader._load_ticker_model_optimized(
            "MISSING_TS.NS", as_of_date=pd.Timestamp("2024-01-01")
        )
        is None
    )

    # Integrity failures must reject before deserializing the pickle.
    mock_load = MagicMock(side_effect=AssertionError("must not deserialize"))
    monkeypatch.setattr(garchx_mod, "load", mock_load)

    def _fresh_loader():
        return GarchXStrategyStrategy(params=params, price_repo=MagicMock())

    # Missing manifest.
    manifest_file.unlink()
    assert _fresh_loader()._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Digest mismatch.
    gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info())
    model_file.write_bytes(model_file.read_bytes() + b"tampered")
    assert _fresh_loader()._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Manifest params_hash mismatch.
    gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info())
    manifest = json.loads(manifest_file.read_text())
    manifest["params_hash"] = "bad-hash"
    manifest_file.write_text(json.dumps(manifest))
    assert _fresh_loader()._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Manifest missing/invalid trained_at.
    gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info())
    manifest = json.loads(manifest_file.read_text())
    manifest.pop("trained_at", None)
    manifest_file.write_text(json.dumps(manifest))
    assert _fresh_loader()._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Malformed manifest JSON.
    gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info())
    manifest_file.write_text("{bad-json")
    assert _fresh_loader()._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Future-trained model rejected for an earlier as_of date before load.
    gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info())
    assert (
        _fresh_loader()._load_ticker_model_optimized(
            "AAA.NS", as_of_date=pd.Timestamp("2023-01-01")
        )
        is None
    )
    mock_load.assert_not_called()


def test_issue_89_garchx_hmac_manifest_verification(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADING_SYSTEM_MODEL_HMAC_KEY", "secret-key")
    params = {"model_base_folder": str(tmp_path / "gx_hmac")}
    gx = GarchXStrategyStrategy(params=params, price_repo=MagicMock())
    assert gx._save_ticker_model_optimized("AAA.NS", _garchx_model_info()) is True
    safe = gx._safe_model_ticker("AAA.NS")
    model_file = Path(gx.model_cache_folder) / f"{safe}_model.pkl"
    manifest_file = Path(gx.model_cache_folder) / f"{safe}_model.manifest.json"
    manifest = json.loads(manifest_file.read_text())
    expected_hmac = hmac.new(
        b"secret-key", model_file.read_bytes(), hashlib.sha256
    ).hexdigest()
    assert manifest["hmac_sha256"] == expected_hmac

    loader = GarchXStrategyStrategy(params=params, price_repo=MagicMock())
    assert loader._load_ticker_model_optimized("AAA.NS") is not None

    # Tampered HMAC rejected before deserialization.
    mock_load = MagicMock(side_effect=AssertionError("must not deserialize"))
    monkeypatch.setattr(garchx_mod, "load", mock_load)
    manifest["hmac_sha256"] = "bad-hmac"
    manifest_file.write_text(json.dumps(manifest))
    fresh = GarchXStrategyStrategy(params=params, price_repo=MagicMock())
    assert fresh._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()

    # Wrong configured key rejected before deserialization.
    monkeypatch.setenv("TRADING_SYSTEM_MODEL_HMAC_KEY", "wrong-key")
    manifest["hmac_sha256"] = expected_hmac
    manifest_file.write_text(json.dumps(manifest))
    fresh2 = GarchXStrategyStrategy(params=params, price_repo=MagicMock())
    assert fresh2._load_ticker_model_optimized("AAA.NS") is None
    mock_load.assert_not_called()


# ---------------------------------------------------------------------------
# #90: PipelineRunTracker + MLflow helper + repository run_id linkage
# ---------------------------------------------------------------------------
def test_issue_90_pipeline_run_tracker_and_mlflow_helper(monkeypatch):
    engine = create_engine("sqlite://")
    try:
        with PipelineRunTracker(
            engine,
            "unit_pipe",
            code_sha="abc123",
            data_as_of="2026-12-25",
        ) as run:
            run.summary.update({"count": 3})
        other = record_pipeline_run(engine, "other_pipe", code_sha="def456")
        assert isinstance(other, PipelineRunTracker)

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT run_id, pipeline_name, started_at, finished_at, "
                    "code_sha, data_as_of, status, summary_json "
                    "FROM pipeline_runs WHERE run_id = :rid"
                ),
                {"rid": run.run_id},
            ).fetchone()
        assert row is not None
        assert row[1] == "unit_pipe"
        assert row[2] is not None and row[3] is not None
        assert row[4] == "abc123"
        assert row[5] == "2026-12-25"
        assert row[6] == "success"
        assert json.loads(row[7])["count"] == 3

        with pytest.raises(RuntimeError, match="boom"):
            with PipelineRunTracker(engine, "fail_pipe", code_sha="xyz") as failed:
                raise RuntimeError("boom")
        with engine.connect() as conn:
            failed_row = conn.execute(
                text(
                    "SELECT status, finished_at, summary_json FROM pipeline_runs "
                    "WHERE run_id = :rid"
                ),
                {"rid": failed.run_id},
            ).fetchone()
        assert failed_row[0] == "failed"
        assert failed_row[1] is not None
        assert "boom" in json.loads(failed_row[2])["error"]
    finally:
        engine.dispose()

    calls = []
    with patch.object(
        mlflow, "set_tracking_uri", side_effect=lambda uri: calls.append(uri)
    ):
        with patch.object(mlflow, "get_tracking_uri", return_value=""):
            assert configure_mlflow_tracking("file:///default") == "file:///default"
            assert calls == ["file:///default"]
        calls.clear()
        with patch.object(
            mlflow, "get_tracking_uri", return_value="sqlite:///keep.db"
        ):
            assert configure_mlflow_tracking("file:///default") == "sqlite:///keep.db"
            assert calls == []
        with patch.object(
            mlflow, "get_tracking_uri", return_value="file:./mlruns"
        ):
            assert configure_mlflow_tracking("file:///default") == "file:///default"
            assert calls == ["file:///default"]


def test_issue_90_params_and_signals_run_id_linkage():
    engine = create_engine("sqlite://")
    try:
        repo = StrategyParamsRepository(engine)
        repo.save_params(
            strategy_name="s",
            scope_type="global",
            scope_value="*",
            params={"step": 5},
            train_start="2020-01-01",
            train_end="2023-12-31",
            run_id="run-123",
        )
        active = repo.list_active_params("s")
        assert active["run_id"].iloc[0] == "run-123"
        assert repo.resolve_record("s")["run_id"] == "run-123"

        repo.save_params(
            strategy_name="s2",
            scope_type="global",
            scope_value="*",
            params={"step": 6},
            train_start="2020-01-01",
            train_end="2023-12-31",
        )
        no_run = repo.list_active_params("s2")
        assert no_run["run_id"].iloc[0] is None

        signal_repo = SignalRepository(QueryExecutor(engine))
        df = pd.DataFrame(
            [
                {
                    "ticker": "AAA.NS",
                    "date": "2024-01-02",
                    "signal": 1,
                    "signal_strength": 0.8,
                }
            ]
        )
        signal_repo.save_signals(
            df,
            strategy_name="linked",
            confidence=0.8,
            metadata={"source": "unit"},
            run_id="run-123",
        )
        signal_repo.save_signals(
            df.assign(signal=-1), strategy_name="plain", confidence=0.9
        )
        with engine.connect() as conn:
            linked_meta = conn.execute(
                text("SELECT metadata FROM signals WHERE strategy_name='linked'")
            ).scalar()
            plain_meta = conn.execute(
                text("SELECT metadata FROM signals WHERE strategy_name='plain'")
            ).scalar()
        assert json.loads(linked_meta) == {
            "run_id": "run-123",
            "source": "unit",
        }
        assert plain_meta is None
    finally:
        engine.dispose()


def test_issue_90_optimize_run_id_and_pipeline_run(tmp_path, monkeypatch):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'opt3.db'}")

    class _FakeOptimizer:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def run_optimization(self):
            params = {"step": 5}
            train_report = pd.DataFrame([{"composite_risk_adjusted": 1.0}])
            history = pd.DataFrame(
                [{"portfolio_sharpe_ratio": 1.0}, {"portfolio_sharpe_ratio": 2.0}]
            )
            return params, train_report, history

        def evaluate_period_with_returns(self, params, start_date, end_date):
            return {"composite_risk_adjusted": 1.0}, None

        def _get_repos(self):
            return None, None, None

    monkeypatch.setattr(optimize_mod, "StrategyOptimizer", _FakeOptimizer)
    summary = optimize_mod.optimize_strategy_for_scope(
        strategy_name="fake_strat",
        strategy_class=object,
        search_space={},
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
        save_to_db=True,
        require_positive_excess=False,
        run_id="run-opt-1",
    )
    assert summary["run_id"] == "run-opt-1"
    engine = create_db_engine(db_config)
    try:
        active = StrategyParamsRepository(engine).list_active_params("fake_strat")
        assert len(active) == 1
        assert active["run_id"].iloc[0] == "run-opt-1"
    finally:
        engine.dispose()

    # optimize.main writes one pipeline_runs row and forwards its run_id.
    captured = {}

    def _fake_scope(**kwargs):
        captured.update(kwargs)
        return {
            "train_score": 1.0,
            "val_score": 0.9,
            "val_excess_ann_return": 0.1,
            "oos_score": None,
            "status": "ok",
        }

    monkeypatch.setattr(
        optimize_mod.DatabaseConfig,
        "default",
        staticmethod(lambda *a, **k: db_config),
    )
    monkeypatch.setattr(
        optimize_mod, "resolve_scope_tickers", lambda *a, **k: ["AAA.NS"]
    )
    monkeypatch.setattr(
        optimize_mod, "optimize_strategy_for_scope", _fake_scope
    )
    summary_df = optimize_mod.main(["--strategies", "sma_crossover"])
    assert not summary_df.empty
    assert captured["run_id"] is not None
    engine2 = create_db_engine(db_config)
    try:
        with engine2.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT run_id, status, finished_at, summary_json "
                    "FROM pipeline_runs WHERE pipeline_name='optimize'"
                )
            ).fetchone()
        assert row is not None
        assert row[0] == captured["run_id"]
        assert row[1] == "success"
        assert row[2] is not None
        assert json.loads(row[3])["completed_rows"] == 1
    finally:
        engine2.dispose()


def test_issue_90_daily_signals_tracker_run_id_and_utc(tmp_path, monkeypatch):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'daily3.db'}")
    engine = create_db_engine(db_config)
    try:
        dates = pd.bdate_range(end=pd.Timestamp.today().normalize(), periods=200)
        close = 100.0 + 8.0 * np.sin(np.linspace(0.0, 12.0 * np.pi, len(dates)))
        with engine.begin() as conn:
            pd.DataFrame(
                {
                    "ticker": "AAA.NS",
                    "date": dates.strftime("%Y-%m-%d"),
                    "open": close * 0.999,
                    "high": close * 1.01,
                    "low": close * 0.99,
                    "close": close,
                    "volume": 1_000_000.0,
                    "data_source": "yfinance",
                }
            ).to_sql("daily_prices", conn, index=False)
        StrategyParamsRepository(engine).save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={
                "short_window": 5,
                "long_window": 10,
                "long_only": True,
                "take_profit_pct": None,
            },
            train_start="2020-01-01",
            train_end="2023-12-31",
            val_score=1.0,
            val_excess_composite=0.5,
        )

        tz_calls = []
        real_datetime = datetime

        class _TrackingDatetime(real_datetime):
            @classmethod
            def now(cls, tz=None):
                tz_calls.append(tz)
                return real_datetime.now(tz) if tz is not None else real_datetime.now()

        monkeypatch.setattr(daily_signals_mod, "datetime", _TrackingDatetime)
        signals_df, _, _, _ = daily_signals_mod.generate_daily_signals(
            db_config=db_config,
            strategy_names=["sma_crossover"],
            tickers=["AAA.NS"],
            persist_signals=True,
            engine=engine,
        )
        assert not signals_df.empty
        assert tz_calls
        assert all(tz == timezone.utc for tz in tz_calls)

        with engine.connect() as conn:
            run_row = conn.execute(
                text(
                    "SELECT run_id, status, finished_at, data_as_of, summary_json "
                    "FROM pipeline_runs WHERE pipeline_name='daily_signals'"
                )
            ).fetchone()
            signal_metas = [
                r[0]
                for r in conn.execute(
                    text(
                        "SELECT metadata FROM signals "
                        "WHERE strategy_name='sma_crossover'"
                    )
                ).fetchall()
            ]
        assert run_row is not None
        run_id, status, finished_at, data_as_of, summary_json = run_row
        assert status == "success"
        assert finished_at is not None
        assert data_as_of == dates[-1].strftime("%Y-%m-%d")
        assert json.loads(summary_json)["signals"] == len(signals_df)
        assert signal_metas
        assert all(
            json.loads(meta)["run_id"] == run_id
            for meta in signal_metas
            if meta is not None
        )

        # save_holdings_state uses UTC timestamps too.
        fixed = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        holdings_tz = []

        class _FixedDatetime(real_datetime):
            @classmethod
            def now(cls, tz=None):
                holdings_tz.append(tz)
                return fixed

        monkeypatch.setattr(daily_signals_mod, "datetime", _FixedDatetime)
        daily_signals_mod.save_holdings_state(
            engine, pd.DataFrame([{"ticker": "AAA.NS", "target_weight": 0.1}])
        )
        with engine.connect() as conn:
            updated_at = conn.execute(
                text("SELECT updated_at FROM portfolio_holdings")
            ).scalar()
        assert updated_at == "2026-01-02 03:04:05"
        assert holdings_tz == [timezone.utc]
    finally:
        engine.dispose()


def test_issue_90_validate_ensemble_tracker_and_run_artifacts(tmp_path, monkeypatch):
    db_config = DatabaseConfig(url=f"sqlite:///{tmp_path / 'val3.db'}")
    artifacts = tmp_path / "validation_artifacts"
    monkeypatch.setattr(
        validate_ensemble_mod, "DEFAULT_ARTIFACTS_DIR", artifacts
    )
    monkeypatch.setattr(
        validate_ensemble_mod.DatabaseConfig,
        "default",
        staticmethod(lambda *a, **k: db_config),
    )
    summary_df = pd.DataFrame(
        [
            {
                "factor": "residual_momentum",
                "start": "2024-01-01",
                "end": "2024-06-30",
                "n_days": 120,
                "ann_return": 0.10,
                "bnh_ann": 0.05,
                "sharpe": 1.2,
                "sortino": 1.5,
                "calmar": 1.1,
                "max_dd": -0.10,
                "bnh_max_dd": -0.15,
                "alpha_ann": 0.02,
                "beta": 0.8,
                "t_alpha_hac": 2.1,
                "p_alpha_hac": 0.04,
                "q_alpha_fdr": 0.10,
                "p_timing": 0.20,
            }
        ]
    )
    regime_df = pd.DataFrame({"regime": ["BULL_CALM"]})
    monkeypatch.setattr(
        validate_ensemble_mod,
        "evaluate_cross_sectional_factors",
        lambda *a, **k: (summary_df, {}, None, regime_df, None),
    )
    monkeypatch.setattr(
        validate_ensemble_mod,
        "effective_number_of_bets",
        lambda df: {"n_eff": 1.0, "n_strategies": 0.0, "avg_pairwise_corr": 0.0},
    )
    validate_ensemble_mod.main(["--skip-tech-neff"])

    stable = artifacts / "factor_validation_2016_2025.csv"
    assert stable.exists()
    engine = create_db_engine(db_config)
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT run_id, status, finished_at, summary_json "
                    "FROM pipeline_runs WHERE pipeline_name='validate_ensemble'"
                )
            ).fetchone()
    finally:
        engine.dispose()
    assert row is not None
    run_id, status, finished_at, summary_json = row
    assert status == "success"
    assert finished_at is not None
    run_copy = artifacts / "runs" / run_id / "factor_validation_2016_2025.csv"
    assert run_copy.exists()
    assert run_copy.read_text() == stable.read_text()
    summary = json.loads(summary_json)
    assert summary["factor_rows"] == 1
    assert str(stable) in summary["artifacts"]
    assert str(run_copy) in summary["artifacts"]


def test_issue_90_optimization_artifacts_keep_latest_and_run_scoped_copies(tmp_path):
    artifacts = tmp_path / "opt_artifacts"

    class _ArtifactStrat(BaseStrategy):
        def generate_signals(
            self,
            ticker,
            start_date=None,
            end_date=None,
            initial_position=0,
            latest_only=False,
        ) -> pd.DataFrame:
            tickers = [ticker] if isinstance(ticker, str) else list(ticker)
            dates = pd.date_range(
                start_date or "2024-01-01",
                end_date or "2024-06-30",
                freq="D",
            )
            positions = ((np.arange(len(dates)) // 5) % 2).astype(int)
            closes = 100.0 * np.cumprod(
                1.0 + np.where(np.arange(len(dates)) % 3 == 0, -0.002, 0.004)
            )
            frames = [
                pd.DataFrame(
                    {
                        "ticker": tk,
                        "date": dates,
                        "close": closes,
                        "signal": positions,
                        "position": positions,
                    }
                )
                for tk in tickers
            ]
            return pd.concat(frames, ignore_index=True).set_index(
                ["ticker", "date"]
            )

    for _ in range(2):
        with StrategyOptimizer(
            strategy_class=_ArtifactStrat,
            db_config=None,
            search_space={"step": hp.choice("step", [5])},
            tickers=["AAA.NS"],
            start_date="2024-01-01",
            end_date="2024-06-30",
            cv_folds=1,
            max_evals=1,
            min_trades=0,
            n_jobs=1,
            artifacts_dir=artifacts,
        ) as opt:
            best_params, portfolio_df, history_df = opt.run_optimization()
        assert best_params == {"step": 5}
        assert not portfolio_df.empty and not history_df.empty

    stable = artifacts / "optimization_artifact__ArtifactStrat_bestparams.json"
    assert stable.exists()
    run_dirs = [p for p in (artifacts / "runs").iterdir() if p.is_dir()]
    assert len(run_dirs) >= 2
    for run_dir in run_dirs:
        assert (
            run_dir / "optimization_artifact__ArtifactStrat_bestparams.json"
        ).exists()
