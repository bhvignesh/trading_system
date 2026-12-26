# trading_system/tests/database/test_config.py

import pytest
from src.database.config import DatabaseConfig


def test_default_sqlite_config():
    """Default SQLite configuration points to data/trading_system.db with SQLite settings."""
    config = DatabaseConfig.default("sqlite")
    assert config.url.startswith("sqlite:///")
    assert "trading_system.db" in config.url
    assert config.max_retries == 3
    assert config.pool_size == 1
    assert config.max_overflow == 0


def test_default_postgresql_config(monkeypatch):
    """Default PostgreSQL configuration reads URL from env and uses standard pool sizing."""
    monkeypatch.setenv("TRADING_SYSTEM_DB_URL", "postgresql://testuser@localhost:5432/trading_system")
    config = DatabaseConfig.default("postgresql")
    assert config.url == "postgresql://testuser@localhost:5432/trading_system"
    assert config.pool_size == 10
    assert config.max_overflow == 20


def test_unsupported_db_type_raises():
    """Unsupported db_type raises ValueError."""
    with pytest.raises(ValueError, match="Unsupported database type"):
        DatabaseConfig.default("mysql")
