"""Data-access layer for the trading system.

Separates caching, SQL execution, and domain queries (prices, fundamentals,
signals) from trading strategy logic.
"""

from src.data.cache import TTLCache
from src.data.exceptions import DataRetrievalError
from src.data.executor import QueryExecutor
from src.data.fundamentals_repository import FundamentalsRepository
from src.data.params_repository import StrategyParamsRepository
from src.data.price_repository import PriceRepository
from src.data.run_provenance import (
    PipelineRunTracker,
    configure_mlflow_tracking,
    record_pipeline_run,
    utc_now_naive,
)
from src.data.signal_repository import SignalRepository

__all__ = [
    "DataRetrievalError",
    "FundamentalsRepository",
    "PipelineRunTracker",
    "PriceRepository",
    "QueryExecutor",
    "SignalRepository",
    "StrategyParamsRepository",
    "TTLCache",
    "configure_mlflow_tracking",
    "record_pipeline_run",
    "utc_now_naive",
]
