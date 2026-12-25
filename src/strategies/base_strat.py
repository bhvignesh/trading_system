# trading_system/src/strategies/base_strat.py

"""Minimal abstract base class for trading strategies.

All database connections, SQL execution, TTL caching, and domain queries now live
in ``src/data/`` (``PriceRepository``, ``FundamentalsRepository``, ``SignalRepository``).
This class defines only the shared strategy contract: parameters, logger,
optional injected repository attributes, basic record validation, and
``generate_signals``.
"""

from abc import ABC, abstractmethod
import logging
from typing import Any, Dict, List, Optional, Union

import pandas as pd


def normalize_tickers(tickers: Union[str, List[str]]) -> List[str]:
    """Normalize a single ticker string or sequence into a list of tickers.

    Lets every strategy use one uniform ``MultiIndex(['ticker', 'date'])`` code
    path instead of duplicating ``if isinstance(ticker, list): ... else: ...``.
    """
    if isinstance(tickers, str):
        return [tickers]
    return list(tickers)


class BaseStrategy(ABC):
    """Abstract base class defining the interface for all trading strategies.

    Subclasses receive data repositories via constructor injection and must
    implement ``generate_signals``.
    """

    def __init__(
        self,
        db_config: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        *,
        price_repo: Optional[Any] = None,
        fundamentals_repo: Optional[Any] = None,
        signal_repo: Optional[Any] = None,
    ) -> None:
        self.db_config = db_config
        self.params = params or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.price_repo = price_repo
        self.fundamentals_repo = fundamentals_repo
        self.signal_repo = signal_repo

    def _validate_data(self, df: pd.DataFrame, min_records: int = 1) -> bool:
        """Return True when ``df`` is non-empty and has at least ``min_records`` rows."""
        if df.empty or len(df) < min_records:
            self.logger.warning("Insufficient data for analysis")
            return False
        return True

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
