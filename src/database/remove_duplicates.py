# trading_system/src/database/remove_duplicates.py

import logging
from sqlalchemy import inspect, text

from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine

logger = logging.getLogger(__name__)


def clean_duplicate_dates(db_config: DatabaseConfig) -> int:
    """Remove duplicate (ticker, date) rows from daily_prices using SQLite rowid.

    Returns:
        Number of duplicate rows deleted.
    """
    engine = create_db_engine(db_config)
    try:
        with engine.begin() as conn:
            if not inspect(conn).has_table("daily_prices"):
                logger.info("Table daily_prices does not exist; nothing to clean")
                return 0

            delete_query = text("""
                DELETE FROM daily_prices
                WHERE rowid NOT IN (
                    SELECT MIN(rowid)
                    FROM daily_prices
                    GROUP BY ticker, date
                )
            """)
            result = conn.execute(delete_query)
            deleted_rows = int(result.rowcount or 0)
            logger.info(f"Removed {deleted_rows} duplicate records")
            return deleted_rows
    except Exception as e:
        logger.error(f"Cleaning failed: {str(e)}")
        raise
    finally:
        engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    clean_duplicate_dates(DatabaseConfig.default())
