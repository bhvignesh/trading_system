"""SQL query executor that runs parameterized queries on a shared Engine.

Extracted from BaseStrategy._execute_query (and removes the need for
copy-pasted static helpers like garch_strat._execute_query_static).

Notice what this class intentionally does NOT do:
- It does NOT create or dispose the SQLAlchemy Engine (the caller owns the
  engine lifecycle, so many repositories and strategies can share one engine).
- It does NOT implement __del__ cleanup.
"""

import logging
from time import perf_counter
from typing import Any, Dict, Optional

import pandas as pd
from sqlalchemy.engine import Engine

from src.data.exceptions import DataRetrievalError


class QueryExecutor:
    """Executes SQLAlchemy queries and returns results as pandas DataFrames.

    Args:
        engine: An existing SQLAlchemy ``Engine`` managed by the caller.
        slow_query_threshold: Log a warning when a query exceeds this duration (seconds).
        logger: Optional logger; defaults to a logger named after this module.
    """

    def __init__(
        self,
        engine: Engine,
        slow_query_threshold: float = 2.0,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.engine = engine
        self.slow_query_threshold = slow_query_threshold
        self.logger = logger or logging.getLogger(__name__)
        self._query_stats: Dict[str, Any] = {"count": 0, "total_time": 0.0}

    @property
    def stats(self) -> Dict[str, Any]:
        """Return a snapshot copy of query count and cumulative execution time."""
        return dict(self._query_stats)

    def execute(
        self,
        query: Any,
        params: Optional[Dict[str, Any]] = None,
        index_col: Optional[str] = None,
    ) -> pd.DataFrame:
        """Execute ``query`` with ``params`` and return the result as a DataFrame.

        Args:
            query: A SQLAlchemy executable statement (e.g., ``text(...)``).
            params: Bound parameter dictionary for the query.
            index_col: Optional column name to parse as datetime and set as index.

        Raises:
            DataRetrievalError: If database execution fails.
        """
        t0 = perf_counter()
        try:
            with self.engine.connect() as connection:
                result = connection.execute(query, params or {})
                data = result.fetchall()
                df = pd.DataFrame(data, columns=result.keys())

                if index_col and index_col in df.columns:
                    df[index_col] = pd.to_datetime(df[index_col])
                    df = df.set_index(index_col).sort_index()
        except Exception as e:
            self.logger.error(f"Database query failed: {e}")
            raise DataRetrievalError(f"Query execution failed: {e}") from e

        elapsed = perf_counter() - t0
        self._record_stats(elapsed, query, len(df))
        return df

    def _record_stats(self, elapsed: float, query: Any, row_count: int) -> None:
        self._query_stats["count"] += 1
        self._query_stats["total_time"] += elapsed

        if elapsed > self.slow_query_threshold:
            self.logger.warning(
                f"Slow query detected ({elapsed:.2f}s): {str(query)[:100]}..."
            )
        if self._query_stats["count"] % 100 == 0:
            avg_time = self._query_stats["total_time"] / self._query_stats["count"]
            self.logger.info(
                f"Query performance: {self._query_stats['count']} queries, "
                f"avg time: {avg_time:.3f}s"
            )
        self.logger.debug(f"Query executed in {elapsed:.4f}s, returned {row_count} rows")
