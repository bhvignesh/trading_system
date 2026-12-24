"""Helpers for creating shared data repositories and strategy instances.

Keeps both optimizers (portfolio-level and ticker-level) from duplicating
repository wiring or spinning up a fresh SQLAlchemy Engine per Hyperopt trial.
"""

import inspect
from typing import Any, Dict, Optional, Tuple, Type

from sqlalchemy.engine import Engine

from src.data import (
    FundamentalsRepository,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    TTLCache,
)
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine


def create_data_repositories(
    db_config: DatabaseConfig,
    cache_ttl: float = 300.0,
) -> Tuple[Engine, PriceRepository, FundamentalsRepository, SignalRepository]:
    """Create one shared Engine, QueryExecutor, TTLCache, and all 3 repositories."""
    engine = create_db_engine(db_config)
    executor = QueryExecutor(engine)
    cache = TTLCache(ttl_seconds=cache_ttl) if cache_ttl > 0 else None

    price_repo = PriceRepository(executor, cache=cache)
    fundamentals_repo = FundamentalsRepository(executor, cache=cache)
    signal_repo = SignalRepository(executor, cache=cache)
    return engine, price_repo, fundamentals_repo, signal_repo


def instantiate_strategy(
    strategy_class: Type,
    params: Dict[str, Any],
    *,
    db_config: Optional[DatabaseConfig] = None,
    price_repo: Optional[PriceRepository] = None,
    fundamentals_repo: Optional[FundamentalsRepository] = None,
    signal_repo: Optional[SignalRepository] = None,
):
    """Instantiate a migrated strategy with injected repos, or fall back for legacy ones.

    Inspects ``strategy_class.__init__`` so the optimizers work seamlessly during
    the gradual migration from ``(db_config, params)`` to repository injection.
    """
    sig_params = inspect.signature(strategy_class.__init__).parameters
    repo_kwargs: Dict[str, Any] = {}

    if "price_repo" in sig_params and price_repo is not None:
        repo_kwargs["price_repo"] = price_repo
    if "fundamentals_repo" in sig_params and fundamentals_repo is not None:
        repo_kwargs["fundamentals_repo"] = fundamentals_repo
    if "signal_repo" in sig_params and signal_repo is not None:
        repo_kwargs["signal_repo"] = signal_repo

    if repo_kwargs:
        return strategy_class(params=params, **repo_kwargs)

    # Legacy strategy not yet migrated in Step 8
    return strategy_class(db_config, params)
