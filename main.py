# trading_system/main.py

import argparse
import logging
from pathlib import Path
import sys
from typing import List, Optional

import pandas as pd

import src.collectors.data_collector as data_collector
from src.collectors.universe_collector import UniverseCollector
from src.config.logging_config import configure_logging
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine

logger = logging.getLogger(__name__)

DEFAULT_TICKERS_PATH = Path(__file__).resolve().parent / "data" / "ticker.xlsx"


def add_ticker_suffix(row: pd.Series) -> str:
    """Append exchange suffix (.BO for BSE, .NS otherwise) to a security symbol."""
    if row["Exchange"] == "BSE":
        return f"{row['Security Name']}.BO"
    return f"{row['Security Name']}.NS"


def load_tickers(excel_path: Path = DEFAULT_TICKERS_PATH) -> List[str]:
    """Load deduplicated exchange-suffixed tickers, preferring NSE (.NS) over BSE (.BO) (#86)."""
    tickers = pd.read_excel(excel_path).copy()
    if tickers.empty:
        return []
    tickers["_ticker"] = tickers.apply(add_ticker_suffix, axis=1)
    # Sort NSE (.NS) ahead of BSE (.BO) before deduplicating by Security Name
    tickers["_is_bse"] = (tickers["Exchange"].astype(str).str.upper() == "BSE").astype(int)
    tickers = (
        tickers.sort_values(["_is_bse"], kind="mergesort")
        .drop_duplicates(subset=["Security Name"], keep="first")
        .reset_index(drop=True)
    )
    return tickers["_ticker"].tolist()


def load_universe_tickers(sync_first: bool = False) -> List[str]:
    """Load tickers from the NSE Nifty 500 universe_membership table (syncing first if requested)."""
    engine = create_db_engine(DatabaseConfig.default())
    try:
        collector = UniverseCollector(engine)
        if sync_first:
            collector.sync_nifty500()
        tickers = collector.get_latest_tickers()
        if not tickers:
            collector.sync_nifty500()
            tickers = collector.get_latest_tickers()
        return tickers
    finally:
        engine.dispose()


def main(
    excel_path: Path = DEFAULT_TICKERS_PATH,
    full_refresh: bool = False,
    batch_size: int = 25,
    max_workers: int = 5,
    universe_source: str = "nifty500",
    sync_universe: bool = False,
):
    """Run a data collection cycle (daily incremental by default, or full refresh)."""
    configure_logging()
    if universe_source == "nifty500" or sync_universe:
        all_tickers = load_universe_tickers(sync_first=sync_universe)
        logger.info(
            f"Loaded {len(all_tickers)} Nifty 500 tickers from universe_membership "
            f"(sync_universe={sync_universe}, full_refresh={full_refresh})"
        )
    else:
        all_tickers = load_tickers(excel_path)
        logger.info(
            f"Loaded {len(all_tickers)} unique tickers from {excel_path} "
            f"(full_refresh={full_refresh})"
        )
    return data_collector.main(
        all_tickers,
        full_refresh=full_refresh,
        batch_size=batch_size,
        max_workers=max_workers,
        raise_on_critical=True,
    )


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Update market data in SQLite.")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Run a batched full historical price refresh for all tickers.",
    )
    parser.add_argument(
        "--universe-source",
        choices=["excel", "nifty500"],
        default="nifty500",
        help="Source of tickers: official NSE Nifty 500 table (default) or legacy Excel workbook.",
    )
    parser.add_argument(
        "--sync-universe",
        action="store_true",
        help="Fetch latest NSE Nifty 100/Midcap 150/Smallcap 250 CSVs into universe_membership first.",
    )
    parser.add_argument(
        "--tickers-file",
        type=Path,
        default=DEFAULT_TICKERS_PATH,
        help="Path to Excel file containing Security Name and Exchange columns.",
    )
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--max-workers", type=int, default=5)
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        args = _parse_args()
        main(
            excel_path=args.tickers_file,
            full_refresh=args.full_refresh,
            batch_size=args.batch_size,
            max_workers=args.max_workers,
            universe_source=args.universe_source,
            sync_universe=args.sync_universe,
        )
    except Exception:
        logger.exception("Data collection failed")
        sys.exit(1)
