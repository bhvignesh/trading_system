"""Repository for persisting and reading generated trading signals.

Uses idempotent SQLite ``INSERT OR REPLACE`` keyed on
``UNIQUE(ticker, date, strategy_name)`` so daily signal generation can be
re-run safely without raising duplicate-key errors.
"""

from collections.abc import Iterable
from datetime import datetime, timezone
import json
import logging
from typing import Dict, List, Optional, Union

import pandas as pd
from sqlalchemy import bindparam, text

from src.data._sql_utils import (
    normalize_date_bounds,
    normalize_tickers,
    to_jsonable,
)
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
        tickers: Union[str, Iterable[str], None] = None,
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        min_confidence: Optional[float] = 0.0,
    ) -> pd.DataFrame:
        """Retrieve historical signals for a strategy, optionally filtered."""
        is_multi = False
        ticker_list: Optional[List[str]] = None
        if tickers is not None:
            is_multi, ticker_list = normalize_tickers(tickers)
            if not ticker_list:
                return pd.DataFrame()

        norm_from, norm_to = normalize_date_bounds(from_date, to_date)
        ticker_key = (
            None
            if ticker_list is None
            else (tuple(sorted(set(ticker_list))) if is_multi else ticker_list[0])
        )
        cache_key = (
            "signals",
            strategy_name,
            is_multi,
            ticker_key,
            norm_from,
            norm_to,
            min_confidence,
        )
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached.copy()

        base_params: Dict[str, object] = {"strategy_name": strategy_name}
        base_where = "WHERE strategy_name = :strategy_name"

        if min_confidence is not None:
            base_params["min_confidence"] = float(min_confidence)
            if float(min_confidence) > 0.0:
                base_where += " AND confidence >= :min_confidence"
            else:
                # Rows persisted with confidence=None remain readable when caller
                # asks for the default min_confidence=0.0 threshold.
                base_where += " AND (confidence IS NULL OR confidence >= :min_confidence)"

        if norm_from is not None:
            base_where += " AND date >= :from_date"
            base_params["from_date"] = norm_from
        if norm_to is not None:
            to_op, to_val = norm_to
            base_where += f" AND date {to_op} :to_date"
            base_params["to_date"] = to_val

        all_dfs: List[pd.DataFrame] = []
        if ticker_list is None:
            query = f"""
                SELECT ticker, date, signal, signal_strength, confidence, metadata
                FROM signals
                {base_where}
                ORDER BY ticker, date
            """
            df_part = self.executor.execute(text(query), base_params)
            if not df_part.empty:
                all_dfs.append(df_part)
        elif not is_multi:
            params = dict(base_params, ticker=ticker_list[0])
            query = f"""
                SELECT ticker, date, signal, signal_strength, confidence, metadata
                FROM signals
                {base_where} AND ticker = :ticker
                ORDER BY ticker, date
            """
            df_part = self.executor.execute(text(query), params)
            if not df_part.empty:
                all_dfs.append(df_part)
        else:
            unique_tickers = list(dict.fromkeys(ticker_list))
            batch_size = 100
            for i in range(0, len(unique_tickers), batch_size):
                batch = unique_tickers[i : i + batch_size]
                params = dict(base_params, tickers=batch)
                batch_query = text(f"""
                    SELECT ticker, date, signal, signal_strength, confidence, metadata
                    FROM signals
                    {base_where} AND ticker IN :tickers
                    ORDER BY ticker, date
                """).bindparams(bindparam("tickers", expanding=True))
                df_part = self.executor.execute(batch_query, params)
                if not df_part.empty:
                    all_dfs.append(df_part)

        df = pd.concat(all_dfs, ignore_index=True) if all_dfs else pd.DataFrame()
        if not df.empty:
            df["date"] = pd.to_datetime(df["date"])
            if is_multi or ticker_list is None:
                df = df.set_index(["ticker", "date"]).sort_index()
            else:
                df = df.set_index("date").sort_index()

        if self.cache is not None:
            self.cache.set(cache_key, df.copy())

        return df

    def save_signals(
        self,
        signals_df: pd.DataFrame,
        strategy_name: str,
        confidence: Optional[float] = 1.0,
        metadata: Optional[Dict] = None,
        run_id: Optional[str] = None,
    ) -> None:
        """Persist generated signals to the ``signals`` table via idempotent upsert."""
        if signals_df.empty:
            return

        missing_cols = [
            col for col in REQUIRED_SIGNAL_COLUMNS if col not in signals_df.columns
        ]
        if missing_cols:
            raise ValueError(f"Missing required columns: {missing_cols}")

        tickers_col = signals_df["ticker"].astype(str).tolist()
        dates_col = pd.to_datetime(signals_df["date"]).dt.strftime("%Y-%m-%d").tolist()
        signals_col = signals_df["signal"].tolist()
        strengths_col = signals_df["signal_strength"].tolist()

        now_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        if metadata is not None or run_id is not None:
            metadata_payload = dict(metadata) if metadata else {}
            if run_id is not None:
                metadata_payload["run_id"] = str(run_id)
            meta_str = json.dumps(to_jsonable(metadata_payload), sort_keys=True)
        else:
            meta_str = None
        conf_val = float(confidence) if confidence is not None else None

        records = [
            {
                "ticker": t,
                "date": d,
                "strategy_name": strategy_name,
                "signal": int(s) if pd.notna(s) else None,
                "signal_strength": float(st) if pd.notna(st) else None,
                "confidence": conf_val,
                "metadata": meta_str,
                "created_at": now_ts,
            }
            for t, d, s, st in zip(tickers_col, dates_col, signals_col, strengths_col)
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

            if self.cache is not None:
                self.cache.delete_matching(
                    lambda k: isinstance(k, tuple)
                    and len(k) >= 2
                    and k[0] == "signals"
                    and k[1] == strategy_name
                )

            self.logger.info(
                f"Saved {len(records)} signals for strategy {strategy_name}"
            )
        except Exception as e:
            self.logger.error(f"Error saving signals: {e}")
            raise
