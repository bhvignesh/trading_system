# trading_system/src/collectors/data_collector.py

import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Any
import time

from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.collectors.price_collector import PriceCollector
from src.collectors.info_collector import InfoCollector
from src.collectors.statements_collector import StatementsCollector

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataCollectionOrchestrator:
    """
    Orchestrates systematic data collection with state tracking and performance optimization.
    
    Features:
    - Deterministic 30-day refresh cycles with state persistence
    - Concurrent processing with rate limiting
    - Error resilience and retry mechanisms
    - Performance monitoring and logging
    """
    
    def __init__(
        self,
        db_config: DatabaseConfig = None,
        max_workers: int = 5,
        batch_size: int = 25,
        batch_delay: float = 1.0,
        request_delay: float = 0.2,
    ):
        self.db_config = db_config or DatabaseConfig.default()
        self.db_engine = create_db_engine(self.db_config)
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.batch_delay = batch_delay
        self.request_delay = request_delay
        
        # Initialize collectors
        self.price_collector = PriceCollector(self.db_engine)
        self.info_collector = InfoCollector(self.db_engine)
        self.statements_collector = StatementsCollector(self.db_engine)

    def _throttle(self) -> None:
        """Pause briefly between individual HTTP requests to reduce 429 risk."""
        if self.request_delay > 0:
            time.sleep(self.request_delay)

    def close(self) -> None:
        """Dispose of the database engine and release pooled connections."""
        if self.db_engine is not None:
            self.db_engine.dispose()

    def __enter__(self) -> "DataCollectionOrchestrator":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
        
    def run_collection_cycle(
        self,
        all_tickers: List[str],
        full_refresh: bool = False,
    ) -> Dict[str, Any]:
        """
        Execute a complete data collection cycle.
        
        Args:
            all_tickers: List of all tickers to process
            full_refresh: If True, run batched full historical price refresh for all
                tickers (recommended after long gaps to avoid split-adjustment seams).
                If False, run daily incremental mode with 30-day rotating full refresh
                and automatic corporate-action healing.
            
        Returns:
            Dictionary with collection statistics and results
        """
        start_time = time.time()
        today = datetime.now()
        cycle_day = today.day
        
        mode = "FULL REFRESH" if full_refresh else f"DAILY INCREMENTAL (cycle day {cycle_day})"
        logger.info(f"Starting data collection cycle: {mode}")
        
        # Get tickers for full refresh
        refresh_tickers = (
            list(all_tickers)
            if full_refresh
            else self.price_collector.get_tickers_for_refresh_cycle(all_tickers, cycle_day)
        )
        
        logger.info(f"Processing {len(all_tickers)} tickers: {len(refresh_tickers)} for refresh, "
                   f"{len(all_tickers) - len(refresh_tickers)} for incremental updates")
        
        results = {
            'start_time': today,
            'cycle_day': cycle_day,
            'total_tickers': len(all_tickers),
            'refresh_tickers': len(refresh_tickers),
            'incremental_tickers': len(all_tickers) - len(refresh_tickers),
            'success_counts': {'price': 0, 'info': 0, 'statements': 0},
            'error_counts': {'price': 0, 'info': 0, 'statements': 0},
            'errors': []
        }
        
        try:
            # Phase 1: Full refresh for selected tickers
            refreshed_prices = set()
            refreshed_info = set()
            if refresh_tickers:
                logger.info("Phase 1: Full refresh operations")
                refreshed_prices, refreshed_info = self._process_full_refresh(
                    refresh_tickers, results
                )
            
            # Phase 2: Incremental price updates (skip tickers refreshed in Phase 1)
            incremental_price_tickers = [
                ticker for ticker in all_tickers if ticker not in refreshed_prices
            ]
            if incremental_price_tickers:
                logger.info("Phase 2: Incremental price updates")
                self._process_incremental_prices(incremental_price_tickers, results)
            
            # Phase 3: Company info updates (skip tickers refreshed in Phase 1)
            info_tickers = [
                ticker for ticker in all_tickers if ticker not in refreshed_info
            ]
            if info_tickers:
                logger.info("Phase 3: Company info updates")
                self._process_company_info(info_tickers, results)
            
            # Phase 4: Financial statements (quarterly updates)
            logger.info("Phase 4: Financial statements updates")
            self._process_financial_statements(all_tickers, results)
            
        except Exception as e:
            logger.error(f"Critical error in collection cycle: {e}")
            results['errors'].append(f"Critical error: {str(e)}")
        
        # Calculate final statistics
        end_time = time.time()
        results['duration'] = end_time - start_time
        results['end_time'] = datetime.now()
        
        self._log_collection_summary(results)
        return results
    
    def _process_full_refresh(self, tickers: List[str], results: Dict):
        """Process full refresh for selected tickers using batched price downloads."""
        refreshed_prices = set()
        refreshed_info = set()

        # 1. Batched full price refresh (faster & friendlier to Yahoo Finance than 1-by-1 calls)
        try:
            succeeded_prices, price_errors = self.price_collector.refresh_data_batch(
                tickers,
                batch_size=self.batch_size,
                pause_seconds=self.batch_delay,
            )
            now = datetime.now()
            for ticker in succeeded_prices:
                refreshed_prices.add(ticker)
                results['success_counts']['price'] += 1
                try:
                    self.price_collector.update_refresh_state(ticker, now, now.day)
                except Exception as state_err:
                    logger.warning(f"Failed to update refresh_state for {ticker}: {state_err}")

            for ticker, err in price_errors.items():
                results['error_counts']['price'] += 1
                results['errors'].append(f"Price refresh failed for {ticker}: {err}")
        except Exception as e:
            error_msg = f"Unexpected error in batched full price refresh: {str(e)}"
            logger.error(error_msg)
            results['error_counts']['price'] += len(tickers)
            results['errors'].append(error_msg)

        # 2. Refresh company info for selected tickers
        def refresh_ticker_info(ticker):
            try:
                self.info_collector.refresh_data(ticker)
                return ticker, True, None
            except Exception as e:
                error_msg = f"Info refresh failed for {ticker}: {str(e)}"
                logger.error(error_msg)
                return ticker, False, error_msg
            finally:
                self._throttle()

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(refresh_ticker_info, ticker): ticker for ticker in tickers}
            for future in as_completed(futures):
                ticker = futures[future]
                try:
                    ticker, ok, err = future.result()
                    if ok:
                        refreshed_info.add(ticker)
                        results['success_counts']['info'] += 1
                    else:
                        results['error_counts']['info'] += 1
                        if err:
                            results['errors'].append(err)
                except Exception as e:
                    error_msg = f"Unexpected error refreshing info for {ticker}: {str(e)}"
                    logger.error(error_msg)
                    results['error_counts']['info'] += 1
                    results['errors'].append(error_msg)

        return refreshed_prices, refreshed_info
    
    def _process_incremental_prices(self, tickers: List[str], results: Dict):
        """Process incremental price updates in throttled batches."""
        try:
            succeeded, errors = self.price_collector.fetch_and_save_batch(
                tickers,
                batch_size=self.batch_size,
                pause_seconds=self.batch_delay,
            )
            results['success_counts']['price'] += len(succeeded)
            results['error_counts']['price'] += len(errors)
            for ticker, err in errors.items():
                results['errors'].append(f"Incremental price fetch failed for {ticker}: {err}")
        except Exception as e:
            error_msg = f"Unexpected error in batched incremental price fetch: {str(e)}"
            logger.error(error_msg)
            results['error_counts']['price'] += len(tickers)
            results['errors'].append(error_msg)
    
    def _process_company_info(self, tickers: List[str], results: Dict):
        """Process company info updates (less frequent than price data)."""
        
        def fetch_company_info(ticker):
            try:
                self.info_collector.fetch_and_save(ticker)
                return ticker, True, None
            except Exception as e:
                error_msg = f"Company info fetch failed for {ticker}: {str(e)}"
                logger.error(error_msg)
                return ticker, False, error_msg
            finally:
                self._throttle()
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(fetch_company_info, ticker): ticker 
                      for ticker in tickers}
            
            for future in as_completed(futures):
                try:
                    ticker, success, error = future.result()
                    if success:
                        results['success_counts']['info'] += 1
                    else:
                        results['error_counts']['info'] += 1
                        if error:
                            results['errors'].append(error)
                except Exception as e:
                    ticker = futures[future]
                    error_msg = f"Unexpected error in company info fetch for {ticker}: {str(e)}"
                    logger.error(error_msg)
                    results['errors'].append(error_msg)
    
    def _process_financial_statements(self, tickers: List[str], results: Dict):
        """Process financial statements updates."""
        
        def fetch_financial_statements(ticker):
            errors = []
            successes = 0
            
            for statement_type, fetch_func in self.statements_collector.financial_statements:
                try:
                    self.statements_collector.fetch_financial_statement(
                        ticker, statement_type, fetch_func
                    )
                    successes += 1
                except Exception as e:
                    error_msg = f"Financial statement {statement_type} failed for {ticker}: {str(e)}"
                    logger.error(error_msg)
                    errors.append(error_msg)
                finally:
                    self._throttle()
            
            return ticker, successes, errors
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = {executor.submit(fetch_financial_statements, ticker): ticker 
                      for ticker in tickers}
            
            for future in as_completed(futures):
                try:
                    ticker, successes, errors = future.result()
                    results['success_counts']['statements'] += successes
                    results['error_counts']['statements'] += len(errors)
                    results['errors'].extend(errors)
                except Exception as e:
                    ticker = futures[future]
                    error_msg = f"Unexpected error in financial statements for {ticker}: {str(e)}"
                    logger.error(error_msg)
                    results['errors'].append(error_msg)
    
    def _log_collection_summary(self, results: Dict):
        """Log comprehensive collection summary."""
        logger.info("="*80)
        logger.info("DATA COLLECTION CYCLE SUMMARY")
        logger.info("="*80)
        logger.info(f"Duration: {results['duration']:.2f} seconds")
        logger.info(f"Total tickers processed: {results['total_tickers']}")
        logger.info(f"Refresh operations: {results['refresh_tickers']}")
        logger.info(f"Incremental operations: {results['incremental_tickers']}")
        logger.info("")
        logger.info("SUCCESS COUNTS:")
        for operation, count in results['success_counts'].items():
            logger.info(f"  {operation.capitalize()}: {count}")
        logger.info("")
        logger.info("ERROR COUNTS:")
        for operation, count in results['error_counts'].items():
            logger.info(f"  {operation.capitalize()}: {count}")
        
        if results['errors']:
            logger.info(f"\nFirst 5 errors:")
            for error in results['errors'][:5]:
                logger.info(f"  - {error}")
        
        logger.info("="*80)

def main(
    all_tickers: List[str],
    full_refresh: bool = False,
    max_workers: int = 5,
    batch_size: int = 25,
    batch_delay: float = 1.0,
    request_delay: float = 0.2,
):
    """
    Main entry point for data collection.
    
    Args:
        all_tickers: List of all ticker symbols to process
        full_refresh: If True, run batched full price refresh for all tickers
    """
    with DataCollectionOrchestrator(
        max_workers=max_workers,
        batch_size=batch_size,
        batch_delay=batch_delay,
        request_delay=request_delay,
    ) as orchestrator:
        results = orchestrator.run_collection_cycle(all_tickers, full_refresh=full_refresh)
    
    # Return results for monitoring/alerting systems
    return results

# if __name__ == "__main__":
#     # Example usage
#     sample_tickers = ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"]  # Replace with your ticker list
#     main(sample_tickers)