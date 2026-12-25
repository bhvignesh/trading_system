# trading_system/tests/collectors/test_base_collector.py

from datetime import datetime

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect

from src.collectors.base_collector import BaseCollector


class _ConcreteCollector(BaseCollector):
    def refresh_data(self, ticker: str) -> None:
        pass

    def fetch_and_save(self, ticker: str) -> None:
        pass


@pytest.fixture
def test_engine():
    engine = create_engine("sqlite:///:memory:")
    yield engine
    engine.dispose()


def test_validate_dataframe(test_engine):
    """Test DataFrame validation logic."""
    collector = _ConcreteCollector(test_engine)
    valid_df = pd.DataFrame({"date": [datetime.now()], "value": [100]})
    assert collector._validate_dataframe(valid_df, ["date"]) is True

    invalid_df = pd.DataFrame({"wrong_col": [1]})
    assert collector._validate_dataframe(invalid_df, ["date"]) is False


def test_ensure_table_schema(test_engine):
    """Test schema creation and evolution from DataFrame."""
    collector = _ConcreteCollector(test_engine)
    test_df = pd.DataFrame(
        {
            "date": [datetime.now()],
            "new_col": [1.23],
            "ticker": ["TEST"],
        }
    )

    collector._ensure_table_schema("test_table", test_df)
    inspector = inspect(test_engine)
    assert "test_table" in inspector.get_table_names()
    assert "new_col" in [col["name"] for col in inspector.get_columns("test_table")]
