# trading_system/src/strategies/volatality/garch_strat.py

import pandas as pd
import numpy as np
import warnings
from arch import arch_model
from typing import Dict, Optional, Union, List

from joblib import Parallel, delayed
import multiprocessing
import logging

from src.data import PriceRepository
from src.strategies.base_strat import BaseStrategy, normalize_signal_strength
from src.database.config import DatabaseConfig
from src.strategies.risk_management import RiskManager

# --- Helper functions for parallel processing ---

def _setup_worker_logger(name_prefix: str, ticker_symbol: str) -> logging.Logger:
    # (Same as before)
    logger_name = f"{name_prefix}_{ticker_symbol}_{multiprocessing.current_process().pid}"
    logger = logging.getLogger(logger_name)
    if not logger.hasHandlers(): 
        handler = logging.StreamHandler() 
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(process)d - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG) # Changed to DEBUG for more verbose worker logs initially
    logger.propagate = False 
    return logger

# Note: _execute_query_static and get_historical_prices_static were removed here.
# Prices are now fetched once in the main process via PriceRepository and passed
# to workers as plain DataFrames — eliminating copy-pasted SQL and per-worker DB engines.


# --- Worker Task and Signal Generation (modified) ---

def _validate_data_static(price_data: pd.DataFrame, min_records: int, ticker_symbol: str, logger: logging.Logger) -> bool:
    # (Same as before)
    if price_data is None or price_data.empty:
        logger.debug(f"[{ticker_symbol}] Price data is None or empty.")
        return False
    if len(price_data) < min_records:
        logger.debug(f"[{ticker_symbol}] Insufficient records: {len(price_data)} < {min_records}")
        return False
    
    required_cols = ['open', 'high', 'low', 'close', 'volume']
    if not all(col in price_data.columns for col in required_cols):
        logger.debug(f"[{ticker_symbol}] Missing one or more required columns: {required_cols}")
        return False
    return True


def _generate_signal_for_ticker_static(
    ticker_symbol: str, 
    price_data: pd.DataFrame, 
    initial_position: int,
    params: dict,
    logger: logging.Logger
) -> Optional[pd.DataFrame]:
    # (Largely same as before, ensure it uses passed logger)
    if 'close' not in price_data.columns or not pd.api.types.is_numeric_dtype(price_data['close']):
        logger.error(f"[{ticker_symbol}] 'close' column is missing or not numeric.")
        return None 

    close_prices = price_data['close']
    shifted_close = close_prices.shift(1)
    returns = pd.Series(np.nan, index=price_data.index, dtype=float) 

    if params['return_type'] == 'log':
        valid_mask = (close_prices > 0) & (shifted_close > 0) & shifted_close.notna()
        if valid_mask.any():
            returns.loc[valid_mask] = np.log(close_prices.loc[valid_mask] / shifted_close.loc[valid_mask]) * 100
    else: 
        valid_mask = (shifted_close.notna()) & (shifted_close != 0)
        if valid_mask.any():
            returns.loc[valid_mask] = (close_prices.loc[valid_mask] / shifted_close.loc[valid_mask] - 1) * 100
    
    result_df = price_data.copy()
    result_df['returns'] = returns
    result_df['forecast_volatility'] = np.nan
    result_df['volatility_change'] = np.nan
    result_df['signal'] = 0 
    
    if returns.dropna().empty:
        logger.warning(f"[{ticker_symbol}] No valid returns computed. Cannot proceed with GARCH modeling.")
        return price_data.iloc[0:0].assign(
            returns=pd.Series(dtype=float), 
            forecast_volatility=pd.Series(dtype=float),
            volatility_change=pd.Series(dtype=float),
            signal=pd.Series(dtype=int)
        )

    window_size = int(params['window_size'])
    p_garch, q_garch = int(params['p']), int(params['q'])
    forecast_horizon = int(params['forecast_horizon'])
    vol_threshold = params['vol_threshold']
    
    col_idx_forecast_vol = result_df.columns.get_loc('forecast_volatility')
    col_idx_vol_change = result_df.columns.get_loc('volatility_change')
    col_idx_signal = result_df.columns.get_loc('signal')
    
    fit_failures = 0
    refit_every = max(1, int(params.get('refit_every', 1)))
    use_warm_start = bool(params.get('use_warm_start', False))
    last_fit_result = None
    last_fitted_params = None

    if len(returns) < window_size:
        logger.warning(f"[{ticker_symbol}] Returns series length ({len(returns)}) is less than window size ({window_size}). No GARCH models will be fit.")
        result_df = result_df.dropna(subset=['forecast_volatility']) 
        return result_df if not result_df.empty else pd.DataFrame(columns=result_df.columns)

    for step_idx, i in enumerate(range(window_size, len(returns))):
        current_window_returns = returns.iloc[i - window_size : i]
        window_returns_values = current_window_returns.dropna().values 

        if len(window_returns_values) < window_size * 0.9: 
            continue
        
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore") 
                if last_fit_result is None or step_idx % refit_every == 0:
                    garch = arch_model(window_returns_values, vol='Garch', p=p_garch, q=q_garch, rescale=False)
                    if use_warm_start and last_fitted_params is not None:
                        garch_fit_result = garch.fit(
                            disp='off', show_warning=False, starting_values=last_fitted_params
                        )
                        if garch_fit_result.convergence_flag != 0:
                            garch_fit_result = garch.fit(disp='off', show_warning=False)
                    else:
                        garch_fit_result = garch.fit(disp='off', show_warning=False)
                    last_fit_result = garch_fit_result
                    last_fitted_params = garch_fit_result.params.values

            forecast = last_fit_result.forecast(horizon=forecast_horizon, reindex=False)
            # Average multi-step daily variance across the requested forecast_horizon
            horizon_vars = forecast.variance.values[-1, :max(1, forecast_horizon)]
            forecast_vol_h_step = float(np.sqrt(np.mean(horizon_vars)))
        
        except Exception as e: 
            fit_failures += 1
            if fit_failures <= 5: 
                logger.warning(f"[{ticker_symbol}] GARCH processing failed at {result_df.index[i]} (iter {i}): {str(e)}")
            elif fit_failures == 6:
                 logger.warning(f"[{ticker_symbol}] Further GARCH processing failures for this ticker will not be logged individually.")
            continue 
        
        result_df.iloc[i, col_idx_forecast_vol] = forecast_vol_h_step
        
        # Compare daily forecast volatility directly against DAILY historical volatility
        # (removing the erroneous * np.sqrt(252) annualization mismatch #23).
        hist_vol_val = np.nan
        if len(window_returns_values) > 1:
            hist_vol_val = float(np.std(window_returns_values, ddof=1))


        if pd.notna(hist_vol_val) and hist_vol_val != 0:
            vol_change = (forecast_vol_h_step - hist_vol_val) / hist_vol_val
        else:
            vol_change = np.nan 
        result_df.iloc[i, col_idx_vol_change] = vol_change
        
        if pd.notna(vol_change): 
            if vol_change > vol_threshold:
                result_df.iloc[i, col_idx_signal] = 1
            elif vol_change < -vol_threshold:
                result_df.iloc[i, col_idx_signal] = -1
    
    if fit_failures > 0:
        total_attempts = max(0, len(returns) - window_size)
        if total_attempts > 0:
            logger.info(f"[{ticker_symbol}] GARCH model fitting/forecasting failed {fit_failures} times out of {total_attempts} attempts.")
        else:
            logger.info(f"[{ticker_symbol}] GARCH model fitting/forecasting failed {fit_failures} times (no valid attempts were made).")


    min_periods_std = max(1, int(window_size * 0.25)) 
    rolling_std_vol_change = result_df['volatility_change'].rolling(window=window_size, min_periods=min_periods_std).std()
    raw_strength = result_df['volatility_change'].abs() / (rolling_std_vol_change + 1e-9)
    result_df['signal_strength'] = normalize_signal_strength(raw_strength)
    
    result_df = result_df.dropna(subset=['forecast_volatility'])

    if result_df.empty:
        logger.warning(f"[{ticker_symbol}] No valid GARCH forecasts after processing, DataFrame is empty.")
        # To ensure a DataFrame with correct columns is returned even if empty:
        # Reconstruct empty DF with expected columns if result_df is empty.
        # However, `RiskManager` might expect certain columns.
        # It's safer to return pd.DataFrame() and let downstream handle it if empty after this stage.
        return pd.DataFrame() 

    if params['long_only']:
        result_df['signal'] = result_df['signal'].clip(lower=0)
    
    risk_manager = RiskManager(
        stop_loss_pct=params.get('stop_loss_pct', 0.05),
        take_profit_pct=params.get('take_profit_pct', 0.10),
        trailing_stop_pct=params.get('trailing_stop_pct', 0.00),
        slippage_pct=params.get('slippage_pct', 0.001),
        transaction_cost_pct=params.get('transaction_cost_pct', 0.001)
    )
    result_with_rm = risk_manager.apply(result_df.copy(), initial_position=initial_position)
    
    result_with_rm = result_with_rm.rename(columns={
        'return': 'rm_strategy_return',
        'cumulative_return': 'rm_cumulative_return',
        'exit_type': 'rm_action'
    })
    
    return result_with_rm

def _garch_worker_task(
    ticker_symbol: str,
    price_data: pd.DataFrame,
    start_date_str: Optional[str],
    initial_position: int,
    latest_only: bool,
    strategy_params: dict,
) -> Optional[pd.DataFrame]:
    """Pure CPU worker for fitting GARCH signals on one ticker's DataFrame."""
    logger = _setup_worker_logger("garch_worker", ticker_symbol)
    window_size = int(strategy_params["window_size"])
    min_required_records = window_size + int(strategy_params.get("min_additional_records", 50))

    if not _validate_data_static(price_data, min_records=min_required_records, ticker_symbol=ticker_symbol, logger=logger):
        logger.warning(
            f"[{ticker_symbol}] Data validation failed. Need {min_required_records}, "
            f"got {len(price_data) if price_data is not None else 'None/Empty'}."
        )
        return None

    try:
        signal_df = _generate_signal_for_ticker_static(
            ticker_symbol, price_data, initial_position, strategy_params, logger
        )
    except Exception as e:
        logger.error(f"[{ticker_symbol}] Unhandled error in _generate_signal_for_ticker_static: {e}", exc_info=True)
        return None

    if signal_df is None or signal_df.empty:
        logger.info(f"[{ticker_symbol}] No signals generated or an error occurred in _generate_signal_for_ticker_static.")
        return None

    if start_date_str:
        signal_df = signal_df.loc[signal_df.index >= pd.to_datetime(start_date_str)]

    if signal_df.empty:
        logger.info(f"[{ticker_symbol}] No signals remaining after filtering for start_date {start_date_str}.")
        return None

    if latest_only:
        signal_df = signal_df.iloc[[-1]]

    signal_df["ticker"] = ticker_symbol
    return signal_df


# --- GARCHModel Class Definition ---
class GARCHModel(BaseStrategy): # GARCHModel still inherits from BaseStrategy
    """
    GARCH Model Strategy with Integrated Risk Management.
    (Full docstring from original code)
    """
    
    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict] = None,
        n_jobs: Optional[int] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        """Initialize the GARCH Model strategy.

        Preferred usage: ``GARCHModel(price_repo=repo, params=params, n_jobs=...)``
        Legacy usage (kept until Step 7): ``GARCHModel(db_config, params, n_jobs=...)``
        """
        default_params = {
            'window_size': 100, 'forecast_horizon': 1, 'vol_threshold': 0.1,
            'p': 1, 'q': 1, 'return_type': 'log', 'stop_loss_pct': 0.05,
            'take_profit_pct': 0.10, 'slippage_pct': 0.001, 'trailing_stop_pct': 0.00,
            'transaction_cost_pct': 0.001, 'long_only': True,
            'default_lookback_days': 500, 'min_additional_records': 50,
            'data_source': 'yfinance',
            'refit_every': 1,
            'use_warm_start': False,
        }
        if params:
            default_params.update(params)

        super().__init__(db_config=db_config, params=default_params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")
        
        if n_jobs is None or n_jobs == -1: 
            self.n_jobs = multiprocessing.cpu_count()
        elif n_jobs == 0: 
            self.logger.warning("n_jobs=0 interpreted as 1 (sequential processing).")
            self.n_jobs = 1
        elif n_jobs > 0 :
            self.n_jobs = n_jobs
        else: 
             self.logger.warning(f"Invalid n_jobs value {n_jobs}. Defaulting to 1 (sequential processing).")
             self.n_jobs = 1
        self.logger.info(f"GARCHModel initialized to use {self.n_jobs} parallel job(s).")
    
    # GARCHModel needs to implement generate_signals because BaseStrategy declares it abstract.
    # This implementation will now orchestrate the parallel calls.
    def generate_signals(self,
                         ticker: Union[str, List[str]],
                         start_date: Optional[str] = None,
                         end_date: Optional[str] = None,
                         initial_position: int = 0,
                         latest_only: bool = False) -> pd.DataFrame:
        """
        Generate trading signals based on GARCH volatility forecasts.
        This method orchestrates parallel processing of tickers.
        """
        tickers_list = [ticker] if isinstance(ticker, str) else list(ticker)
        if not tickers_list:
            return pd.DataFrame()

        # Fetch all price data ONCE in the main process via PriceRepository,
        # so parallel workers only do pure CPU GARCH fitting (no DB engines or SQL).
        window_size = int(self.params["window_size"])
        data_source = self.params.get("data_source", "yfinance")
        if start_date:
            fetch_from_date = (
                pd.to_datetime(start_date) - pd.Timedelta(days=window_size * 3)
            ).strftime("%Y-%m-%d")
            all_prices = self.price_repo.get_historical_prices(
                tickers_list,
                from_date=fetch_from_date,
                to_date=end_date,
                data_source=data_source,
            )
        else:
            default_lookback = int(
                self.params.get("default_lookback_days", max(500, window_size + 250))
            )
            all_prices = self.price_repo.get_historical_prices(
                tickers_list,
                lookback=default_lookback,
                data_source=data_source,
            )

        if all_prices.empty:
            self.logger.warning("No price data found for requested ticker(s).")
            return pd.DataFrame()

        tasks = []
        params_copy = self.params.copy()
        for tic in tickers_list:
            if isinstance(all_prices.index, pd.MultiIndex):
                if tic not in all_prices.index.get_level_values("ticker"):
                    continue
                price_data_tic = all_prices.xs(tic, level="ticker")
            else:
                price_data_tic = all_prices

            tasks.append(
                delayed(_garch_worker_task)(
                    tic,
                    price_data_tic,
                    start_date,
                    initial_position,
                    latest_only,
                    params_copy,
                )
            )

        if not tasks:
            self.logger.warning("No matching tickers found in fetched price data.")
            return pd.DataFrame()

        self.logger.info(
            f"Starting GARCH signal generation for {len(tasks)} ticker(s) "
            f"using {self.n_jobs} parallel job(s)."
        )
        
        processed_results = []
        try:
            parallel_kwargs = {"n_jobs": self.n_jobs, "prefer": "processes"}
            if self.n_jobs != 1:
                parallel_kwargs["timeout"] = 600
            processed_results = Parallel(**parallel_kwargs)(tasks)
        except Exception as e: 
            self.logger.error(f"Parallel GARCH signal generation failed: {e}", exc_info=True)
            # Depending on joblib version and specific error (e.g. TimeoutError),
            # processed_results might be partially filled or empty.
            # It's safer to re-raise or return empty if the whole batch fails.
            # For now, we'll try to process any results obtained before the error.
            if not processed_results: # if Parallel itself failed before returning anything
                 return pd.DataFrame()

        results_dfs = [res_df for res_df in processed_results if res_df is not None and not res_df.empty]
        
        if results_dfs:
            final_result = pd.concat(results_dfs)
            final_result = final_result.reset_index().set_index(['ticker', 'date']).sort_index() 
            self.logger.info(f"Successfully generated GARCH signals for {len(results_dfs)}/{len(tickers_list)} requested ticker(s).")
            return final_result
        else:
            self.logger.warning("No GARCH signals generated for any ticker after parallel processing.")
            return pd.DataFrame()