"""Repository for persisting and reading generated trading signals.

Uses idempotent SQLite ``INSERT OR REPLACE`` keyed on
``UNIQUE(ticker, date, strategy_name)`` so daily signal generation can be
re-run safely without raising duplicate-key errors.
"""

from datetime import datetime
import logging
from typing import Dict, List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, text

from src.data.cache import TTLCache
from src.data.executor import QueryExecutor

REQUIRED_SIGNAL_COLUMNS = ["ticker", "date", "signal", "signal_strength"]

SIGNALS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ticker VARCHAR(20) NOT NULL,
    date DATE NOT NULL,
    strategy_name VARCHAR(100) NOT NULL,
    signal INTEGER,
    signal_strength FLOAT,
    confidence FLOAT,
    metadata TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(ticker, date, strategy_name)
)
"""


class SignalRepository:
    """Reads and writes strategy signals stored in the ``signals`` table."""

    def __init__(
        self,
        executor: QueryExecutor,
        cache: Optional[TTLCache] = None,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.executor = executor
        self.cache = cache
        self.logger = logger or logging.getLogger(__name__)

    def get_signals_history(
        self,
        strategy_name: str,
        tickers: Union[str, List[str], None] = None,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        min_confidence: float = 0.0,
    ) -> pd.DataFrame:
        """Retrieve historical signals for a strategy, optionally filtered."""
        cache_key = (
            f"signals_{strategy_name}_{tickers}_{from_date}_{to_date}_{min_confidence}"
        )
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        params = {
            "strategy_name": strategy_name,
            "min_confidence": min_confidence,
        }
        query = """
            SELECT ticker, date, signal, signal_strength, confidence, metadata
            FROM signals
            WHERE strategy_name = :strategy_name
            AND confidence >= :min_confidence
        """

        if tickers:
            if isinstance(tickers, str):
                query += " AND ticker = :ticker"
                params["ticker"] = tickers
            else:
                query += " AND ticker IN :tickers"
                params["tickers"] = tickers

        if from_date:
            query += " AND date >= :from_date"
            params["from_date"] = from_date
        if to_date:
            query += " AND date <= :to_date"
            params["to_date"] = to_date

        query += " ORDER BY ticker, date"

        query_obj = (
            text(query).bindparams(bindparam("tickers", expanding=True))
            if isinstance(tickers, list)
            else text(query)
        )

        df = self.executor.execute(query_obj, params)
        if not df.empty:
            df["date"] = pd.to_datetime(df["date"])
            if isinstance(tickers, list) or tickers is None:
                df = df.set_index(["ticker", "date"])
            else:
                df = df.set_index("date")

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df

    def save_signals(
        self,
        signals_df: pd.DataFrame,
        strategy_name: str,
        confidence: Optional[float] = 1.0,
        metadata: Optional[Dict] = None,
    ) -> None:
        """Persist generated signals to the ``signals`` table via idempotent upsert."""
        if signals_df.empty:
            return

        missing_cols = [
            col for col in REQUIRED_SIGNAL_COLUMNS if col not in signals_df.columns
        ]
        if missing_cols:
            raise ValueError(f"Missing required columns: {missing_cols}")

        signals_to_save = signals_df[REQUIRED_SIGNAL_COLUMNS].copy()
        signals_to_save["date"] = pd.to_datetime(signals_to_save["date"]).dt.strftime(
            "%Y-%m-%d"
        )
        now_ts = datetime.now().isoformat(sep=" ")
        meta_str = str(metadata) if metadata else None

        records = [
            {
                "ticker": str(row["ticker"]),
                "date": row["date"],
                "strategy_name": strategy_name,
                "signal": int(row["signal"]) if pd.notna(row["signal"]) else None,
                "signal_strength": (
                    float(row["signal_strength"])
                    if pd.notna(row["signal_strength"])
                    else None
                ),
                "confidence": float(confidence) if confidence is not None else None,
                "metadata": meta_str,
                "created_at": now_ts,
            }
            for _, row in signals_to_save.iterrows()
        ]

        upsert_sql = text("""
            INSERT OR REPLACE INTO signals
            (ticker, date, strategy_name, signal, signal_strength, confidence, metadata, created_at)
            VALUES
            (:ticker, :date, :strategy_name, :signal, :signal_strength, :confidence, :metadata, :created_at)
        """)

        try:
            with self.executor.engine.begin() as conn:
                conn.execute(text(SIGNALS_TABLE_SQL))
                conn.execute(upsert_sql, records)
            self.logger.info(
                f"Saved {len(records)} signals for strategy {strategy_name}"
            )
        except Exception as e:
            self.logger.error(f"Error saving signals: {e}")
            raise
