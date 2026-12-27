"""Repository for hierarchical optimized strategy parameter persistence.

Stores validated strategy parameters in SQLite scoped at any granularity:
``global``, ``market_cap``, ``sector``, ``market_cap_sector``, or ``ticker``.
At daily inference time, ``resolve_params`` walks from most specific to most
general and returns the best active validated parameter set.
"""

import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.data._sql_utils import to_jsonable as _to_jsonable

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
    val_excess_composite FLOAT,
    oos_score FLOAT,
    metrics_json TEXT,
    code_sha VARCHAR(40),
    data_as_of DATE,
    run_id TEXT,
    seed INTEGER,
    max_evals INTEGER,
    n_trials INTEGER,
    trial_sr_std FLOAT,
    is_active INTEGER DEFAULT 1,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(strategy_name, scope_type, scope_value, train_end)
)
"""

_EXTRA_COLUMNS = (
    ("val_excess_composite", "FLOAT"),
    ("code_sha", "VARCHAR(40)"),
    ("data_as_of", "DATE"),
    ("run_id", "TEXT"),
    ("seed", "INTEGER"),
    ("max_evals", "INTEGER"),
    ("n_trials", "INTEGER"),
    ("trial_sr_std", "FLOAT"),
)

STRATEGY_PARAMS_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_strategy_params_lookup
ON strategy_params(strategy_name, scope_type, scope_value, is_active)
"""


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
            existing_cols = {
                row[1]
                for row in conn.execute(text("PRAGMA table_info(strategy_params)")).fetchall()
            }
            for col_name, col_type in _EXTRA_COLUMNS:
                if col_name not in existing_cols:
                    conn.execute(
                        text(f"ALTER TABLE strategy_params ADD COLUMN {col_name} {col_type}")
                    )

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
        val_excess_composite: Optional[float] = None,
        oos_score: Optional[float] = None,
        metrics: Optional[Dict[str, Any]] = None,
        code_sha: Optional[str] = None,
        data_as_of: Optional[str] = None,
        run_id: Optional[str] = None,
        seed: Optional[int] = None,
        max_evals: Optional[int] = None,
        n_trials: Optional[int] = None,
        trial_sr_std: Optional[float] = None,
        is_active: bool = True,
    ) -> None:
        """Atomically upsert a parameter set and deactivate prior active rows for the same scope (#58)."""
        if scope_type not in VALID_SCOPE_TYPES:
            raise ValueError(
                f"Invalid scope_type '{scope_type}'. Expected one of {sorted(VALID_SCOPE_TYPES)}"
            )

        deactivate_sql = text("""
            UPDATE strategy_params
            SET is_active = 0
            WHERE strategy_name = :strategy_name
              AND scope_type = :scope_type
              AND scope_value = :scope_value
              AND is_active = 1
        """)

        sql = text("""
            INSERT OR REPLACE INTO strategy_params
            (strategy_name, scope_type, scope_value, params_json,
             train_start, train_end, val_start, val_end,
             train_score, val_score, val_excess_composite, oos_score,
             metrics_json, code_sha, data_as_of, run_id, seed, max_evals,
             n_trials, trial_sr_std, is_active, created_at)
            VALUES
            (:strategy_name, :scope_type, :scope_value, :params_json,
             :train_start, :train_end, :val_start, :val_end,
             :train_score, :val_score, :val_excess_composite, :oos_score,
             :metrics_json, :code_sha, :data_as_of, :run_id, :seed, :max_evals,
             :n_trials, :trial_sr_std, :is_active, :created_at)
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
            "val_excess_composite": (
                float(val_excess_composite) if val_excess_composite is not None else None
            ),
            "oos_score": float(oos_score) if oos_score is not None else None,
            "metrics_json": json.dumps(_to_jsonable(metrics), sort_keys=True)
            if metrics is not None
            else None,
            "code_sha": str(code_sha)[:40] if code_sha else None,
            "data_as_of": str(data_as_of) if data_as_of else None,
            "run_id": str(run_id) if run_id else None,
            "seed": int(seed) if seed is not None else None,
            "max_evals": int(max_evals) if max_evals is not None else None,
            "n_trials": int(n_trials) if n_trials is not None else None,
            "trial_sr_std": float(trial_sr_std) if trial_sr_std is not None else None,
            "is_active": 1 if is_active else 0,
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        }

        with self.engine.begin() as conn:
            conn.execute(
                deactivate_sql,
                {
                    "strategy_name": strategy_name,
                    "scope_type": scope_type,
                    "scope_value": scope_value,
                },
            )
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
            SELECT scope_type, scope_value, params_json, train_score, val_score,
                   val_excess_composite, oos_score, code_sha, n_trials, trial_sr_std,
                   run_id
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
                        "val_excess_composite": row[5],
                        "oos_score": row[6],
                        "code_sha": row[7],
                        "n_trials": row[8],
                        "trial_sr_std": row[9],
                        "run_id": row[10],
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
                       train_score, val_score, val_excess_composite, oos_score,
                       code_sha, data_as_of, run_id, seed, max_evals, n_trials, trial_sr_std,
                       created_at
                FROM strategy_params
                WHERE is_active = 1 AND strategy_name = :strategy_name
                ORDER BY strategy_name, scope_type, scope_value, train_end DESC
            """)
            params = {"strategy_name": strategy_name}
        else:
            query = text("""
                SELECT strategy_name, scope_type, scope_value, params_json,
                       train_start, train_end, val_start, val_end,
                       train_score, val_score, val_excess_composite, oos_score,
                       code_sha, data_as_of, run_id, seed, max_evals, n_trials, trial_sr_std,
                       created_at
                FROM strategy_params
                WHERE is_active = 1
                ORDER BY strategy_name, scope_type, scope_value, train_end DESC
            """)
            params = {}

        with self.engine.connect() as conn:
            result = conn.execute(query, params)
            return pd.DataFrame(result.fetchall(), columns=list(result.keys()))

    @staticmethod
    def build_lookup_index(
        active_df: pd.DataFrame,
    ) -> Dict[tuple, Dict[str, Any]]:
        """Build an O(1) in-memory lookup table from ``list_active_params()`` (#84).

        Avoids tens of thousands of per-ticker SQLite queries in ``daily_signals``.
        """
        index: Dict[tuple, Dict[str, Any]] = {}
        if active_df is None or active_df.empty:
            return index
        # active_df is ordered by train_end DESC so first seen per key is latest
        for _, row in active_df.iterrows():
            key = (
                str(row["strategy_name"]),
                str(row["scope_type"]),
                str(row["scope_value"]),
            )
            if key in index or not row.get("params_json"):
                continue
            index[key] = {
                "scope_type": key[1],
                "scope_value": key[2],
                "params": json.loads(row["params_json"]),
                "train_score": row.get("train_score"),
                "val_score": row.get("val_score"),
                "val_excess_composite": row.get("val_excess_composite"),
                "oos_score": row.get("oos_score"),
                "code_sha": row.get("code_sha"),
                "n_trials": row.get("n_trials"),
                "trial_sr_std": row.get("trial_sr_std"),
                "run_id": row.get("run_id"),
            }
        return index

    @staticmethod
    def resolve_from_index(
        lookup_index: Dict[tuple, Dict[str, Any]],
        strategy_name: str,
        *,
        ticker: Optional[str] = None,
        market_cap_tier: Optional[str] = None,
        sector: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Resolve hierarchical params from an in-memory index built by ``build_lookup_index``."""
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
        for sc_type, sc_val in candidates:
            rec = lookup_index.get((strategy_name, sc_type, sc_val))
            if rec is not None:
                return rec
        return None
