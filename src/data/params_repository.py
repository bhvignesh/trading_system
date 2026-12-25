"""Repository for hierarchical optimized strategy parameter persistence.

Stores validated strategy parameters in SQLite scoped at any granularity:
``global``, ``market_cap``, ``sector``, ``market_cap_sector``, or ``ticker``.
At daily inference time, ``resolve_params`` walks from most specific to most
general and returns the best active validated parameter set.
"""

import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

VALID_SCOPE_TYPES = frozenset(
    {"global", "market_cap", "sector", "market_cap_sector", "ticker"}
)

STRATEGY_PARAMS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS strategy_params (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_name VARCHAR(100) NOT NULL,
    scope_type VARCHAR(30) NOT NULL,
    scope_value VARCHAR(100) NOT NULL,
    params_json TEXT NOT NULL,
    train_start DATE NOT NULL,
    train_end DATE NOT NULL,
    val_start DATE,
    val_end DATE,
    train_score FLOAT,
    val_score FLOAT,
    oos_score FLOAT,
    metrics_json TEXT,
    is_active INTEGER DEFAULT 1,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(strategy_name, scope_type, scope_value, train_end)
)
"""

STRATEGY_PARAMS_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_strategy_params_lookup
ON strategy_params(strategy_name, scope_type, scope_value, is_active)
"""


def _to_jsonable(obj: Any) -> Any:
    """Recursively convert numpy scalars/arrays into JSON-serializable Python types."""
    if isinstance(obj, dict):
        return {str(k): _to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(v) for v in obj]
    if isinstance(obj, np.ndarray):
        return obj.tolist()
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        val = float(obj)
        return None if (np.isnan(val) or np.isinf(val)) else val
    return obj


class StrategyParamsRepository:
    """CRUD and hierarchical lookup for validated strategy hyperparameters."""

    def __init__(
        self,
        db_engine: Engine,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.engine = db_engine
        self.logger = logger or logging.getLogger(__name__)
        self._ensure_table()

    def _ensure_table(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(text(STRATEGY_PARAMS_TABLE_SQL))
            conn.execute(text(STRATEGY_PARAMS_INDEX_SQL))

    def save_params(
        self,
        *,
        strategy_name: str,
        scope_type: str,
        scope_value: str,
        params: Dict[str, Any],
        train_start: str,
        train_end: str,
        val_start: Optional[str] = None,
        val_end: Optional[str] = None,
        train_score: Optional[float] = None,
        val_score: Optional[float] = None,
        oos_score: Optional[float] = None,
        metrics: Optional[Dict[str, Any]] = None,
        is_active: bool = True,
    ) -> None:
        """Upsert a validated parameter set into ``strategy_params``."""
        if scope_type not in VALID_SCOPE_TYPES:
            raise ValueError(
                f"Invalid scope_type '{scope_type}'. Expected one of {sorted(VALID_SCOPE_TYPES)}"
            )

        sql = text("""
            INSERT OR REPLACE INTO strategy_params
            (strategy_name, scope_type, scope_value, params_json,
             train_start, train_end, val_start, val_end,
             train_score, val_score, oos_score, metrics_json, is_active, created_at)
            VALUES
            (:strategy_name, :scope_type, :scope_value, :params_json,
             :train_start, :train_end, :val_start, :val_end,
             :train_score, :val_score, :oos_score, :metrics_json, :is_active, :created_at)
        """)

        payload = {
            "strategy_name": strategy_name,
            "scope_type": scope_type,
            "scope_value": scope_value,
            "params_json": json.dumps(_to_jsonable(params), sort_keys=True),
            "train_start": train_start,
            "train_end": train_end,
            "val_start": val_start,
            "val_end": val_end,
            "train_score": float(train_score) if train_score is not None else None,
            "val_score": float(val_score) if val_score is not None else None,
            "oos_score": float(oos_score) if oos_score is not None else None,
            "metrics_json": json.dumps(_to_jsonable(metrics), sort_keys=True)
            if metrics is not None
            else None,
            "is_active": 1 if is_active else 0,
            "created_at": datetime.now().isoformat(sep=" "),
        }

        with self.engine.begin() as conn:
            conn.execute(sql, payload)

    def resolve_record(
        self,
        strategy_name: str,
        *,
        ticker: Optional[str] = None,
        market_cap_tier: Optional[str] = None,
        sector: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return the full winning active parameter record following fallback hierarchy.

        Lookup order:
            1. ``('ticker', ticker)``
            2. ``('market_cap_sector', f'{market_cap_tier}:{sector}')``
            3. ``('sector', sector)``
            4. ``('market_cap', market_cap_tier)``
            5. ``('global', '*')``
        """
        candidates = []
        if ticker:
            candidates.append(("ticker", ticker))
        if market_cap_tier and sector:
            candidates.append(("market_cap_sector", f"{market_cap_tier}:{sector}"))
        if sector:
            candidates.append(("sector", sector))
        if market_cap_tier:
            candidates.append(("market_cap", market_cap_tier))
        candidates.append(("global", "*"))

        query = text("""
            SELECT scope_type, scope_value, params_json, train_score, val_score, oos_score
            FROM strategy_params
            WHERE strategy_name = :strategy_name
              AND scope_type = :scope_type
              AND scope_value = :scope_value
              AND is_active = 1
            ORDER BY train_end DESC, created_at DESC
            LIMIT 1
        """)

        with self.engine.connect() as conn:
            for scope_type, scope_value in candidates:
                row = conn.execute(
                    query,
                    {
                        "strategy_name": strategy_name,
                        "scope_type": scope_type,
                        "scope_value": scope_value,
                    },
                ).fetchone()
                if row and row[2]:
                    return {
                        "scope_type": row[0],
                        "scope_value": row[1],
                        "params": json.loads(row[2]),
                        "train_score": row[3],
                        "val_score": row[4],
                        "oos_score": row[5],
                    }
        return None

    def resolve_params(
        self,
        strategy_name: str,
        *,
        ticker: Optional[str] = None,
        market_cap_tier: Optional[str] = None,
        sector: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Return the most specific active parameter dict following fallback hierarchy."""
        rec = self.resolve_record(
            strategy_name,
            ticker=ticker,
            market_cap_tier=market_cap_tier,
            sector=sector,
        )
        return rec["params"] if rec else None

    def list_active_params(
        self, strategy_name: Optional[str] = None
    ) -> pd.DataFrame:
        """Return all active parameter rows as a DataFrame."""
        if strategy_name:
            query = text("""
                SELECT strategy_name, scope_type, scope_value, params_json,
                       train_start, train_end, val_start, val_end,
                       train_score, val_score, oos_score, created_at
                FROM strategy_params
                WHERE is_active = 1 AND strategy_name = :strategy_name
                ORDER BY strategy_name, scope_type, scope_value, train_end DESC
            """)
            params = {"strategy_name": strategy_name}
        else:
            query = text("""
                SELECT strategy_name, scope_type, scope_value, params_json,
                       train_start, train_end, val_start, val_end,
                       train_score, val_score, oos_score, created_at
                FROM strategy_params
                WHERE is_active = 1
                ORDER BY strategy_name, scope_type, scope_value, train_end DESC
            """)
            params = {}

        with self.engine.connect() as conn:
            result = conn.execute(query, params)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))
