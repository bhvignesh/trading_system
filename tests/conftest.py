# trading_system/tests/conftest.py

"""Pytest session/test isolation fixtures (#37).

Ensures test runs NEVER pollute the repository's ``optimization_artifacts/``
directory or leak global MLflow tracking URI / active runs across tests.
"""

import mlflow
import pytest

import src.config.settings as settings_mod
import src.optimizer.sensitivity_analyzer as sens_mod
import src.optimizer.strategy_optimizer as opt_mod
import src.pipelines.validate_ensemble as ensemble_mod
import src.pipelines.validate_significance as significance_mod


@pytest.fixture(autouse=True)
def _isolate_artifacts_and_mlflow(tmp_path, monkeypatch):
    """Redirect default optimization artifacts & MLflow tracking into ``tmp_path``."""
    isolated_artifacts = tmp_path / "optimization_artifacts"
    monkeypatch.setattr(settings_mod, "DEFAULT_ARTIFACTS_DIR", isolated_artifacts)
    monkeypatch.setattr(opt_mod, "DEFAULT_ARTIFACTS_DIR", isolated_artifacts)
    monkeypatch.setattr(sens_mod, "DEFAULT_ARTIFACTS_DIR", isolated_artifacts)
    monkeypatch.setattr(ensemble_mod, "DEFAULT_ARTIFACTS_DIR", isolated_artifacts)
    monkeypatch.setattr(significance_mod, "DEFAULT_ARTIFACTS_DIR", isolated_artifacts)

    prev_uri = mlflow.get_tracking_uri()
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path / 'pytest_mlflow.db'}")
    try:
        yield
    finally:
        while mlflow.active_run() is not None:
            mlflow.end_run()
        mlflow.set_tracking_uri(prev_uri)
