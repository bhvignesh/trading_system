"""Unit tests for hierarchical StrategyParamsRepository."""

import numpy as np
import pytest
from sqlalchemy import create_engine

from src.data import StrategyParamsRepository


def test_strategy_params_hierarchical_resolution_and_numpy_serialization():
    engine = create_engine("sqlite:///:memory:")
    try:
        repo = StrategyParamsRepository(engine)

        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="global",
            scope_value="*",
            params={"short_window": np.int64(10), "long_window": np.int64(50)},
            train_start="2016-01-01",
            train_end="2023-12-31",
            val_start="2024-01-01",
            val_end="2025-06-30",
            train_score=np.float64(1.2),
            val_score=np.float64(0.95),
            metrics={"val_sharpe": np.float64(1.1), "bad_inf": np.inf},
        )
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="market_cap",
            scope_value="large_cap",
            params={"short_window": 15, "long_window": 60},
            train_start="2016-01-01",
            train_end="2023-12-31",
            val_score=1.3,
        )
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="sector",
            scope_value="Financial Services",
            params={"short_window": 20, "long_window": 80},
            train_start="2016-01-01",
            train_end="2023-12-31",
            val_score=1.4,
        )
        # Inactive ticker-level override must be ignored in favor of sector/cap/global
        repo.save_params(
            strategy_name="sma_crossover",
            scope_type="ticker",
            scope_value="HDFCBANK.NS",
            params={"short_window": 3, "long_window": 5},
            train_start="2016-01-01",
            train_end="2023-12-31",
            is_active=False,
        )

        # Fallback to global when no specific tier/sector matches
        assert repo.resolve_params("sma_crossover", market_cap_tier="small_cap") == {
            "short_window": 10,
            "long_window": 50,
        }
        # Matches large_cap when sector doesn't match
        assert repo.resolve_params(
            "sma_crossover", market_cap_tier="large_cap", sector="Textiles"
        ) == {"short_window": 15, "long_window": 60}
        # Sector beats market_cap, and inactive ticker override is skipped
        assert repo.resolve_params(
            "sma_crossover",
            ticker="HDFCBANK.NS",
            market_cap_tier="large_cap",
            sector="Financial Services",
        ) == {"short_window": 20, "long_window": 80}

        active_df = repo.list_active_params("sma_crossover")
        assert len(active_df) == 3

        with pytest.raises(ValueError, match="Invalid scope_type"):
            repo.save_params(
                strategy_name="sma_crossover",
                scope_type="invalid_scope",
                scope_value="x",
                params={},
                train_start="2016-01-01",
                train_end="2023-12-31",
            )
    finally:
        engine.dispose()
