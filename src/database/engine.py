# trading_system/src/database/engine.py

import logging
from sqlalchemy import create_engine, exc, event, inspect, text
from sqlalchemy.pool import NullPool, StaticPool, QueuePool
from .config import DatabaseConfig

logger = logging.getLogger(__name__)


def create_db_engine(config: DatabaseConfig):
    """Create and configure a SQLAlchemy engine for the trading system database.

    Configures pooling and SQLite optimizations (WAL set once on startup,
    per-connection pragmas on connect) and ensures optimal indexes exist.
    Slow-query monitoring is handled centrally by ``QueryExecutor``.
    """
    is_sqlite = config.url.startswith("sqlite")

    engine_kwargs = {
        "echo": config.echo,
    }

    if is_sqlite:
        is_in_memory = ":memory:" in config.url or config.url.rstrip("/") == "sqlite://"
        engine_kwargs.update({
            # StaticPool is required for :memory: DBs so all connections share one DB;
            # file-backed SQLite uses NullPool so concurrent threads get separate connections
            # and WAL + busy_timeout work without cross-thread transaction collisions.
            "poolclass": StaticPool if is_in_memory else NullPool,
            "connect_args": {
                "check_same_thread": False,
                "timeout": 60,
                # Disable pysqlite implicit BEGIN so SQLAlchemy controls transactions
                # explicitly via the 'begin' event listener below.
                "isolation_level": None,
            },
        })
    else:
        engine_kwargs.update({
            "poolclass": QueuePool,
            "pool_size": config.pool_size,
            "max_overflow": config.max_overflow,
            "pool_timeout": config.pool_timeout,
            "pool_recycle": config.pool_recycle,
        })

    try:
        engine = create_engine(config.url, **engine_kwargs)

        if is_sqlite:
            _configure_sqlite_optimizations(engine)

        _create_indexes(engine)

        logger.info("Database engine created with optimizations")
        return engine

    except exc.SQLAlchemyError as e:
        logger.error(f"Failed to create database engine: {e}")
        raise


def _configure_sqlite_optimizations(engine):
    """Apply SQLite performance/concurrency PRAGMAs cleanly.

    Database-persistent settings (``journal_mode=WAL``) and ``PRAGMA optimize``
    are executed once on engine initialization instead of on every NullPool
    connect, avoiding repeated write-lock contention across concurrent queries.
    """

    @event.listens_for(engine, "connect")
    def set_sqlite_pragma(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        # Fast connection-scoped pragmas only (no WAL/optimize per NullPool open).
        cursor.execute("PRAGMA synchronous=NORMAL")
        cursor.execute("PRAGMA cache_size=10000")
        cursor.execute("PRAGMA temp_store=MEMORY")
        cursor.execute("PRAGMA mmap_size=268435456")  # 256MB
        cursor.execute("PRAGMA busy_timeout=60000")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    @event.listens_for(engine, "begin")
    def do_begin(conn):
        # Emit explicit BEGIN so commit() and rollback() work with isolation_level=None.
        conn.exec_driver_sql("BEGIN")

    # Apply database-wide WAL mode once during engine setup using a raw DBAPI
    # connection (pysqlite isolation_level=None avoids starting a transaction,
    # since SQLite forbids changing journal_mode inside BEGIN...COMMIT).
    raw_conn = None
    try:
        raw_conn = engine.raw_connection()
        cursor = raw_conn.cursor()
        try:
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA optimize")
        finally:
            cursor.close()
    except Exception as e:
        logger.warning(f"Could not initialize SQLite WAL/optimize pragmas: {e}")
    finally:
        if raw_conn is not None:
            raw_conn.close()


def _create_indexes(engine):
    """Create optimal non-redundant indexes and prune obsolete redundant ones."""
    obsolete_indexes = [
        # Redundant prefix of idx_daily_prices_ticker_date(ticker, date)
        "DROP INDEX IF EXISTS idx_daily_prices_ticker",
        # Redundant duplicate of refresh_state PRIMARY KEY(ticker)
        "DROP INDEX IF EXISTS idx_refresh_state_ticker",
        # Replaced by composite idx_signals_strategy_ticker_date
        "DROP INDEX IF EXISTS idx_signals_strategy",
    ]

    indexes = [
        # Price data indexes
        (
            "daily_prices",
            "CREATE INDEX IF NOT EXISTS idx_daily_prices_ticker_date ON daily_prices(ticker, date)",
        ),
        (
            "daily_prices",
            "CREATE INDEX IF NOT EXISTS idx_daily_prices_date ON daily_prices(date)",
        ),
        # Company info indexes
        (
            "company_info",
            "CREATE INDEX IF NOT EXISTS idx_company_info_ticker ON company_info(ticker)",
        ),
        (
            "company_info",
            "CREATE INDEX IF NOT EXISTS idx_company_info_updated_at ON company_info(updated_at)",
        ),
        # Financial statements indexes
        (
            "balance_sheet",
            "CREATE INDEX IF NOT EXISTS idx_balance_sheet_ticker_date ON balance_sheet(ticker, date)",
        ),
        (
            "income_statement",
            "CREATE INDEX IF NOT EXISTS idx_income_statement_ticker_date ON income_statement(ticker, date)",
        ),
        (
            "cash_flow",
            "CREATE INDEX IF NOT EXISTS idx_cash_flow_ticker_date ON cash_flow(ticker, date)",
        ),
        # Refresh state indexes
        (
            "refresh_state",
            "CREATE INDEX IF NOT EXISTS idx_refresh_state_last_full_refresh ON refresh_state(last_full_refresh)",
        ),
        # Signal storage indexes (composite prevents temp B-tree sort on history queries)
        (
            "signals",
            "CREATE INDEX IF NOT EXISTS idx_signals_ticker_date ON signals(ticker, date)",
        ),
        (
            "signals",
            "CREATE INDEX IF NOT EXISTS idx_signals_strategy_ticker_date ON signals(strategy_name, ticker, date)",
        ),
    ]

    with engine.begin() as conn:
        for drop_sql in obsolete_indexes:
            try:
                conn.execute(text(drop_sql))
            except exc.OperationalError:
                pass

        existing_tables = set(inspect(conn).get_table_names())
        for table_name, index_sql in indexes:
            if table_name not in existing_tables:
                continue
            try:
                conn.execute(text(index_sql))
            except exc.OperationalError as e:
                if "already exists" not in str(e).lower() and "duplicate" not in str(e).lower():
                    logger.warning(f"Failed to create index: {e}")
