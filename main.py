# trading_system/main.py

import argparse
import logging
from pathlib import Path
from typing import List, Optional

import pandas as pd

import src.collectors.data_collector as data_collector
from src.config.logging_config import configure_logging

logger = logging.getLogger(__name__)

DEFAULT_TICKERS_PATH = Path(__file__).resolve().parent / "data" / "ticker.xlsx"


def add_ticker_suffix(row: pd.Series) -> str:
    """Append exchange suffix (.BO for BSE, .NS otherwise) to a security symbol."""
    if row["Exchange"] == "BSE":
        return f"{row['Security Name']}.BO"
    return f"{row['Security Name']}.NS"


def load_tickers(excel_path: Path = DEFAULT_TICKERS_PATH) -> List[str]:
    """Load deduplicated exchange-suffixed ticker symbols from an Excel workbook."""
    tickers = pd.read_excel(excel_path)
    tickers = tickers[~tickers["Security Name"].duplicated()].reset_index(drop=True)
    return tickers.apply(add_ticker_suffix, axis=1).tolist()


def main(
    excel_path: Path = DEFAULT_TICKERS_PATH,
    full_refresh: bool = False,
    batch_size: int = 25,
    max_workers: int = 5,
):
    """Run a data collection cycle (daily incremental by default, or full refresh)."""
    configure_logging()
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
    )


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Update market data in SQLite.")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Run a batched full historical price refresh for all tickers.",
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
    args = _parse_args()
    main(
        excel_path=args.tickers_file,
        full_refresh=args.full_refresh,
        batch_size=args.batch_size,
        max_workers=args.max_workers,
    )
