"""Centralized system-wide configuration, paths, and canonical date splits.

Single source of truth for database location, artifact output directories,
MLflow tracking URI, Indian risk-free rate benchmark, and walk-forward
Train / Validation / Holdout date splits shared across pipelines and tests.
"""

import os
from pathlib import Path

# Repository root (<repo>/src/config/settings.py -> parents[2] == <repo>)
PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]

# Storage & Tracking
DEFAULT_DATA_DIR: Path = PROJECT_ROOT / "data"
DEFAULT_DB_PATH: Path = Path(
    os.environ.get("TRADING_SYSTEM_DB_PATH", str(DEFAULT_DATA_DIR / "trading_system.db"))
)
DEFAULT_DB_URL: str = os.environ.get(
    "TRADING_SYSTEM_DB_URL", f"sqlite:///{DEFAULT_DB_PATH}"
)
DEFAULT_ARTIFACTS_DIR: Path = Path(
    os.environ.get(
        "TRADING_SYSTEM_ARTIFACTS_DIR",
        str(PROJECT_ROOT / "optimization_artifacts"),
    )
)
DEFAULT_MLFLOW_URI: str = os.environ.get(
    "MLFLOW_TRACKING_URI", f"file://{PROJECT_ROOT / 'mlruns'}"
)

# Canonical Walk-Forward Research Splits (Nifty 500 Indian Equities)
TRAIN_START: str = "2016-01-01"
TRAIN_END: str = "2023-12-31"
VAL_START: str = "2024-01-01"
VAL_END: str = "2025-06-30"
OOS_START: str = "2025-07-01"
OOS_END: str = "2026-12-31"

# India 91-day T-bill / MIBOR annualized risk-free benchmark (~6.5%)
INDIA_RISK_FREE_RATE_ANNUAL: float = 0.065
TRADING_DAYS_PER_YEAR: int = 252
