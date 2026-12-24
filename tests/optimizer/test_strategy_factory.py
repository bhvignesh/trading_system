"""Unit tests for shared repository creation and strategy instantiation."""

import pandas as pd
from sqlalchemy import text

from src.database.config import DatabaseConfig
from src.optimizer.strategy_factory import (
    create_data_repositories,
    instantiate_strategy,
)
from src.strategies.base_strat import BaseStrategy
from src.strategies.buy_and_hold_baseline import BuyAndHoldStrategy


class _LegacyStrategy(BaseStrategy):
    """Simulates a strategy that has not yet been migrated to repo injection."""

    def __init__(self, db_config, params=None):
        super().__init__(db_config, params)

    def generate_signals(
        self, ticker, start_date=None, end_date=None, initial_position=0, latest_only=False
    ) -> pd.DataFrame:
        return pd.DataFrame()


def test_shared_repositories_share_one_engine_and_cache(tmp_path):
    db_file = tmp_path / "opt_test.db"
    db_config = DatabaseConfig(url=f"sqlite:///{db_file}")

    engine, price_repo, fundamentals_repo, signal_repo = create_data_repositories(
        db_config
    )
    try:
        with engine.connect() as conn:
            conn.execute(text("""
                CREATE TABLE daily_prices (
                    ticker TEXT, date TEXT, open REAL, high REAL,
                    low REAL, close REAL, volume INTEGER, data_source TEXT
                )
            """))
            conn.execute(text("""
                INSERT INTO daily_prices VALUES
                ('AAA.NS', '2024-01-01', 100, 105, 99, 102, 1000, 'yfinance'),
                ('AAA.NS', '2024-01-02', 102, 106, 101, 104, 1100, 'yfinance')
            """))

        # Two separate strategy instances sharing the same PriceRepository
        s1 = instantiate_strategy(
            BuyAndHoldStrategy, {"data_lookback": 2}, price_repo=price_repo
        )
        s2 = instantiate_strategy(
            BuyAndHoldStrategy, {"data_lookback": 2}, price_repo=price_repo
        )

        assert s1._owns_engine is False
        assert s2._owns_engine is False

        r1 = s1.generate_signals("AAA.NS")
        r2 = s2.generate_signals("AAA.NS")

        assert len(r1) == 2
        assert len(r2) == 2
        # Both strategy trials shared the cached price query -> only 1 SQL read!
        assert price_repo.executor.stats["count"] == 1
        assert fundamentals_repo.executor is price_repo.executor
        assert signal_repo.executor is price_repo.executor
    finally:
        engine.dispose()


def test_instantiate_strategy_falls_back_for_legacy_subclass(tmp_path):
    db_file = tmp_path / "legacy_test.db"
    db_config = DatabaseConfig(url=f"sqlite:///{db_file}")

    strat = instantiate_strategy(
        _LegacyStrategy, {"k": 1}, db_config=db_config
    )
    try:
        assert isinstance(strat, _LegacyStrategy)
        assert strat._owns_engine is True
        assert strat.params == {"k": 1}
    finally:
        strat.db_engine.dispose()
