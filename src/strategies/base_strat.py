# trading_system/src/strategies/base_strat.py

"""Base strategy class for implementing trading strategies.

TEMPORARY MIGRATION SHIM (Step 4 of BaseStrategy refactor):
All database execution, caching, and domain query logic now live in ``src/data/``.
This class temporarily keeps the legacy data-access methods and delegates them to
``PriceRepository``, ``FundamentalsRepository``, and ``SignalRepository`` so all
existing subclasses continue working while we migrate them category by category.

Step 9 will remove the legacy compatibility methods and leave only the slim
strategy interface (``params``, ``logger``, ``generate_signals``).
"""

from abc import ABC, abstractmethod
import logging
from typing import Any, Dict, List, Optional, Union

import pandas as pd

from src.data import (
    DataRetrievalError,
    FundamentalsRepository,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    TTLCache,
)
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine

# Re-exported for backwards compatibility with existing strategy imports.
__all__ = ["BaseStrategy", "DataRetrievalError"]


class BaseStrategy(ABC):
    """Abstract base class for trading strategies.

    Subclasses must implement ``generate_signals``.
    """

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict[str, Any]] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
        fundamentals_repo: Optional[FundamentalsRepository] = None,
        signal_repo: Optional[SignalRepository] = None,
    ):
        """Initialize the strategy.

        Legacy path: pass ``db_config`` (creates a local Engine + repositories).
        Migrated path: inject repositories directly and omit ``db_config``.
        """
        self.db_config = db_config
        self.params = params or {}
        self.logger = logging.getLogger(self.__class__.__name__)

        # Temporary compatibility layer: spin up a local engine + repositories
        # only when a legacy subclass passes db_config instead of repositories.
        self._owns_engine = False
        self._cache: Optional[TTLCache] = None
        self._executor: Optional[QueryExecutor] = None

        if db_config is not None and (
            price_repo is None or fundamentals_repo is None or signal_repo is None
        ):
            self.db_engine = create_db_engine(db_config)
            self._owns_engine = True
            self._cache = TTLCache(ttl_seconds=300)
            self._executor = QueryExecutor(self.db_engine, logger=self.logger)

            price_repo = price_repo or PriceRepository(
                self._executor, cache=self._cache, logger=self.logger
            )
            fundamentals_repo = fundamentals_repo or FundamentalsRepository(
                self._executor, cache=self._cache, logger=self.logger
            )
            signal_repo = signal_repo or SignalRepository(
                self._executor, cache=self._cache, logger=self.logger
            )

        self.price_repo = price_repo
        self.fundamentals_repo = fundamentals_repo
        self.signal_repo = signal_repo

    # ------------------------------------------------------------------
    # Temporary compatibility delegators (removed in Step 9)
    # ------------------------------------------------------------------

    def get_historical_prices(
        self,
        tickers: Union[str, List[str]],
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        columns: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        if self.price_repo is None:
            raise RuntimeError("No PriceRepository configured for this strategy.")
        return self.price_repo.get_historical_prices(
            tickers=tickers,
            lookback=lookback,
            data_source=data_source,
            from_date=from_date,
            to_date=to_date,
            columns=columns,
        )

    def get_company_info(
        self,
        tickers: Union[str, List[str]],
        data_source: str = "yfinance",
        columns: Optional[List[str]] = None,
    ) -> Union[pd.Series, pd.DataFrame]:
        if self.fundamentals_repo is None:
            raise RuntimeError(
                "No FundamentalsRepository configured for this strategy."
            )
        return self.fundamentals_repo.get_company_info(
            tickers=tickers,
            data_source=data_source,
            columns=columns,
        )

    def get_financials(
        self,
        tickers: Union[str, List[str]],
        statement_type: str,
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        columns: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        if self.fundamentals_repo is None:
            raise RuntimeError(
                "No FundamentalsRepository configured for this strategy."
            )
        return self.fundamentals_repo.get_financials(
            tickers=tickers,
            statement_type=statement_type,
            lookback=lookback,
            data_source=data_source,
            columns=columns,
        )

    def get_signals_history(
        self,
        strategy_name: str,
        tickers: Union[str, List[str]] = None,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        min_confidence: float = 0.0,
    ) -> pd.DataFrame:
        if self.signal_repo is None:
            raise RuntimeError("No SignalRepository configured for this strategy.")
        return self.signal_repo.get_signals_history(
            strategy_name=strategy_name,
            tickers=tickers,
            from_date=from_date,
            to_date=to_date,
            min_confidence=min_confidence,
        )

    def save_signals(
        self,
        signals_df: pd.DataFrame,
        strategy_name: str,
        confidence: float = 1.0,
        metadata: Optional[Dict] = None,
    ) -> None:
        if self.signal_repo is None:
            raise RuntimeError("No SignalRepository configured for this strategy.")
        self.signal_repo.save_signals(
            signals_df=signals_df,
            strategy_name=strategy_name,
            confidence=confidence,
            metadata=metadata,
        )

    def _execute_query(
        self, query: Any, params: dict, index_col: Optional[str] = None
    ) -> pd.DataFrame:
        if self._executor is None:
            raise RuntimeError("No QueryExecutor configured for this strategy.")
        return self._executor.execute(query, params, index_col=index_col)

    def _validate_data(self, df: pd.DataFrame, min_records: int = 1) -> bool:
        """Validate that the DataFrame has sufficient records for analysis."""
        if df.empty or len(df) < min_records:
            self.logger.warning("Insufficient data for analysis")
            return False
        return True

    # ------------------------------------------------------------------
    # Core strategy contract
    # ------------------------------------------------------------------

    @abstractmethod
    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate trading signals based on historical data."""
        pass

    def __del__(self):
        """Dispose the DB engine only if this strategy instance created it."""
        if getattr(self, "_owns_engine", False) and hasattr(self, "db_engine"):
            try:
                if self._executor and self._executor.stats["count"] > 0:
                    stats = self._executor.stats
                    avg_time = stats["total_time"] / stats["count"]
                    self.logger.info(
                        f"Strategy session stats: {stats['count']} queries, "
                        f"avg time: {avg_time:.3f}s"
                    )
                self.db_engine.dispose()
                self.logger.debug("Database engine disposed successfully")
            except Exception as e:
                self.logger.error(f"Error during cleanup: {e}")
