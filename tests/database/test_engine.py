# trading_system/tests/database/test_engine.py

import pytest
from sqlalchemy import text
from sqlalchemy.pool import StaticPool

from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine


def test_engine_creation_success():
    """In-memory SQLite engine initializes cleanly with StaticPool."""
    config = DatabaseConfig(url="sqlite:///:memory:")
    engine = create_db_engine(config)
    try:
        assert isinstance(engine.pool, StaticPool)
    finally:
        engine.dispose()


def test_engine_connection_executes_query():
    """Engine executes parameterized SQLAlchemy 2.0 text() queries."""
    config = DatabaseConfig(url="sqlite:///:memory:")
    engine = create_db_engine(config)
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SELECT 1")).scalar() == 1
    finally:
        engine.dispose()


def test_invalid_engine_creation():
    """Invalid database URL raises an error."""
    config = DatabaseConfig(url="invalid://user:pass@host/db")
    with pytest.raises(Exception):
        create_db_engine(config)
