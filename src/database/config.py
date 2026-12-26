# trading_system/src/database/config.py

import os
from dataclasses import dataclass, field

from src.config.settings import DEFAULT_DATA_DIR, DEFAULT_DB_PATH


@dataclass
class DatabaseConfig:
    """
    Database configuration with enhanced settings for trading system.

    Supports both SQLite and PostgreSQL with optimized connection parameters
    for high-frequency data operations and concurrent access patterns.
    """
    url: str
    max_retries: int = field(default=3)
    pool_size: int = field(default=10)
    max_overflow: int = field(default=20)
    pool_timeout: int = field(default=30)
    pool_recycle: int = field(default=3600)
    echo: bool = field(default=False)

    @staticmethod
    def default(db_type: str = "sqlite") -> "DatabaseConfig":
        """Create a DatabaseConfig honoring ``TRADING_SYSTEM_DB_URL`` when set (#90)."""
        env_url = os.environ.get("TRADING_SYSTEM_DB_URL")
        if db_type.lower() == "sqlite":
            if env_url and env_url.startswith("sqlite"):
                return DatabaseConfig(url=env_url, pool_size=1, max_overflow=0)
            DEFAULT_DATA_DIR.mkdir(exist_ok=True)
            database_path = DEFAULT_DB_PATH
            return DatabaseConfig(
                url=f"sqlite:///{database_path}",
                pool_size=1,
                max_overflow=0,
            )
        elif db_type.lower() == "postgresql":
            pg_url = env_url or os.environ.get("DATABASE_URL")
            if not pg_url:
                raise ValueError(
                    "PostgreSQL selected without TRADING_SYSTEM_DB_URL or DATABASE_URL env var."
                )
            return DatabaseConfig(url=pg_url, pool_size=10, max_overflow=20)
        else:
            raise ValueError(f"Unsupported database type: {db_type}")