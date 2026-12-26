# trading_system/src/database/remove_duplicates.py

import logging
from sqlalchemy import inspect, text

from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine

logger = logging.getLogger(__name__)


def clean_duplicate_dates(db_config: DatabaseConfig) -> int:
    """Remove duplicate ``(ticker, date, data_source)`` rows from ``daily_prices``.

    Retains the newest row (``MAX(rowid)``) per ``(ticker, date, data_source)``
    so the most recent split-adjusted refresh wins.
    """
    engine = create_db_engine(db_config)
    try:
        with engine.begin() as conn:
            inspector = inspect(conn)
            if not inspector.has_table("daily_prices"):
                logger.info("Table daily_prices does not exist; nothing to clean")
                return 0

            cols = {c["name"] for c in inspector.get_columns("daily_prices")}
            group_cols = (
                "ticker, date, data_source"
                if "data_source" in cols
                else "ticker, date"
            )

            delete_query = text(f"""
                DELETE FROM daily_prices
                WHERE rowid NOT IN (
                    SELECT MAX(rowid)
                    FROM daily_prices
                    GROUP BY {group_cols}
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
