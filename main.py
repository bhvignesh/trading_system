# trading_system/main.py

import logging
from pathlib import Path
from typing import List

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


def main(excel_path: Path = DEFAULT_TICKERS_PATH):
    """Run a full data collection cycle for tickers loaded from ``excel_path``."""
    configure_logging()
    all_tickers = load_tickers(excel_path)
    logger.info(f"Loaded {len(all_tickers)} unique tickers from {excel_path}")
    return data_collector.main(all_tickers)


if __name__ == "__main__":
    main()
