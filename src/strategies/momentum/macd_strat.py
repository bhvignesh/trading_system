# trading_system/src/strategies/momentum/macd_strat.py

import pandas as pd
import numpy as np
import logging
from typing import Dict, Optional, Union, List

# Assuming BaseStrategy and DatabaseConfig are correctly imported
from src.data import DataRetrievalError, PriceRepository
from src.strategies.base_strat import (
    BaseStrategy,
    normalize_signal_strength,
    normalize_tickers,
)
from src.database.config import DatabaseConfig # Assuming this exists

# Assuming RiskManager is correctly imported from its location
try:
    # Adjust import path based on your project structure
    from src.strategies.risk_management import RiskManager
except ImportError:
    # Fallback for local testing if needed
    # from risk_management import RiskManager # Comment out if not needed locally
    raise ImportError("Could not import RiskManager. Ensure it's in the correct path.")


class MACDStrategy(BaseStrategy):
    """
    MACD Trading Strategy with Integrated Risk Management.

    Generates trading signals based on MACD crossovers and applies risk management.

    Mathematical formulation:
        - Fast EMA:      EMA(close, span=fast_period)
        - Slow EMA:      EMA(close, span=slow_period)
        - MACD line:     fast_ema - slow_ema ('macd')
        - Signal line:   EMA(macd_line, span=smooth_period) ('signal_line')
        - Histogram:     macd_line - signal_line ('histogram')

    Trading signals ('signal'):
        - Bullish (+1): MACD crosses above the signal line.
        - Bearish (-1): MACD crosses below the signal line (ignored if 'long_only'=True).

    Signal strength ('signal_strength'):
        - Absolute value of the MACD histogram.

    Risk Management Integration (via RiskManager):
        - Uses 'signal', 'open', 'high', 'low', 'close' as input.
        - Adjusts for costs/slippage, calculates stops/targets/trailing stops.
        - Outputs final 'position', risk-managed realized return ('rm_strategy_return'),
          risk-managed cumulative return ('rm_cumulative_return'), and exit reason ('rm_action').

    Output Format (`generate_signals` method):
        - Returns a dictionary where keys are ticker symbols (str) and values are
          pandas DataFrames.
        - Each DataFrame corresponds to a single ticker and has a DatetimeIndex.
        - Columns include:
            - Price data: 'open', 'high', 'low', 'close', 'volume'
            - MACD indicators: 'macd', 'signal_line', 'histogram'
            - Core signal: 'signal' (the crossover signal: 1, -1, or 0)
            - Signal strength: 'signal_strength'
            - Risk-managed results: 'position', 'rm_strategy_return',
                                    'rm_cumulative_return', 'rm_action'
            - Auxiliary performance metrics: 'daily_return', 'strategy_return'

    Args:
        db_config (DatabaseConfig): Database configuration object.
        params (Optional[Dict]): Strategy hyperparameters (see __init__ defaults).
    """

    SIGNAL_SEMANTICS = "impulse"

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        """
        Initialize the MACD strategy.

        Args:
            db_config (DatabaseConfig): Database configuration.
            params (Optional[Dict]): Strategy hyperparameters. Keys include:
                'slow', 'fast', 'smooth', 'long_only', 'stop_loss_pct',
                'take_profit_pct', 'trailing_stop_pct', 'slippage_pct',
                'transaction_cost_pct'. Defaults are applied if keys are missing.

        Raises:
            ValueError: If slow period <= fast period, or periods are invalid/missing.
            ImportError: If RiskManager cannot be imported.
        """
        default_params = {
            'slow': 26, 'fast': 12, 'smooth': 9,
            'stop_loss_pct': 0.05, 'take_profit_pct': 0.10, 'trailing_stop_pct': 0.0,
            'slippage_pct': 0.001, 'transaction_cost_pct': 0.001, 'long_only': True
        }
        # Resolve parameters: start with defaults, update with provided params
        resolved_params = default_params.copy()
        if params:
            resolved_params.update(params)

        super().__init__(db_config=db_config, params=resolved_params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")
        self.logger = logging.getLogger(self.__class__.__name__)

        # Validate and store core strategy parameters, ensuring correct type
        try:
            # Use .get() with default=None to check presence before casting
            slow = self.params.get('slow')
            fast = self.params.get('fast')
            smooth = self.params.get('smooth')
            if slow is None or fast is None or smooth is None:
                 raise ValueError("MACD parameters 'slow', 'fast', and 'smooth' must be provided.")
            self.slow_period = int(slow)
            self.fast_period = int(fast)
            self.smooth_period = int(smooth)
        except (ValueError, TypeError) as e:
            # Catch explicit casting errors or initial ValueError
            raise ValueError(f"MACD periods (slow, fast, smooth) must be integer-convertible: {e}")

        if self.slow_period <= self.fast_period:
            raise ValueError(f"Slow period ({self.slow_period}) must be greater than fast period ({self.fast_period})")

        self.long_only = self.params.get('long_only', True) # Default handled by .get()

        # Initialize RiskManager using parameters stored in self.params
        risk_params = {
            'stop_loss_pct': self.params.get('stop_loss_pct'),
            'take_profit_pct': self.params.get('take_profit_pct'),
            'trailing_stop_pct': self.params.get('trailing_stop_pct'),
            'slippage_pct': self.params.get('slippage_pct'),
            'transaction_cost_pct': self.params.get('transaction_cost_pct')
        }
        try:
            # Filter out None values if RM constructor doesn't handle them gracefully
            # risk_params = {k: v for k, v in risk_params.items() if v is not None}
            self.risk_manager = self.build_risk_manager(**risk_params)
            self.logger.info(f"MACD Strategy initialized: Periods(F/S/Sm)=({self.fast_period}/{self.slow_period}/{self.smooth_period}), "
                             f"LongOnly={self.long_only}, RiskParams={risk_params}")
        except (ValueError, TypeError) as e:
            self.logger.error(f"Failed to initialize RiskManager with params {risk_params}: {e}")
            raise ValueError(f"Invalid risk management parameters: {e}") # Propagate as config error


    def _calculate_signals_single(self, data: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate MACD indicators and raw signals ('signal') for a single ticker.

        Args:
            data (pd.DataFrame): Price data (OHLCV) with DatetimeIndex.

        Returns:
            pd.DataFrame: Enhanced DataFrame with 'macd', 'signal_line', 'histogram',
                          'signal', 'signal_strength', plus original OHLCV.
                          Returns empty DataFrame on failure or insufficient data.
        """
        # Minimum data required for reliable calculation (EMA stabilization + smoothing)
        min_required_data = max(self.slow_period * 2, self.fast_period * 2) + self.smooth_period + 10 # Adjusted heuristic
        if not self._validate_data(data, min_records=min_required_data):
            # Logger warning handled by _validate_data
            return pd.DataFrame()

        # Ensure required columns are present before calculations
        required_input_cols = ['open', 'high', 'low', 'close', 'volume']
        if not all(col in data.columns for col in required_input_cols):
             missing = [col for col in required_input_cols if col not in data.columns]
             self.logger.error(f"Input data missing required columns for MACD calculation: {missing}")
             return pd.DataFrame()

        df = data.copy()

        # Calculate MACD indicators
        try:
            fast_ema = df['close'].ewm(span=self.fast_period, adjust=False).mean()
            slow_ema = df['close'].ewm(span=self.slow_period, adjust=False).mean()
            df['macd'] = fast_ema - slow_ema
            df['signal_line'] = df['macd'].ewm(span=self.smooth_period, adjust=False).mean()
            df['histogram'] = df['macd'] - df['signal_line']
        except Exception as e:
             self.logger.error(f"Error calculating MACD indicators: {e}")
             return pd.DataFrame() # Return empty on calculation error

        # Drop initial NaNs resulting from EMA calculations for cleaner signal logic
        df = df.dropna(subset=['macd', 'signal_line', 'histogram'])
        if df.empty:
             self.logger.warning("DataFrame became empty after dropping NaNs from MACD indicator calculation.")
             return pd.DataFrame()

        # Generate crossover signals
        above = df['macd'] > df['signal_line']
        below = df['macd'] < df['signal_line']
        # Use fillna(False) for the first comparison after shift
        # Adding explicit type casting to potentially mitigate FutureWarning if it persists
        above_shifted = above.shift(1, fill_value=False)
        below_shifted = below.shift(1, fill_value=False)
        cross_up = above & (~above_shifted)
        cross_down = below & (~below_shifted)

        # Core signal column named 'signal'
        df['signal'] = 0
        df.loc[cross_up, 'signal'] = 1
        # Preserve -1 bearish crossover exits; RiskManager(long_only=...) prevents shorting (#62)
        df.loc[cross_down, 'signal'] = -1

        # Scale-invariant [0, 1] signal strength (fixes rupee-scaled MACD histogram #30)
        df['signal_strength'] = normalize_signal_strength(df['histogram'].abs())

        # Select and return required columns for the next stage (Risk Manager)
        # plus the calculated indicators and strength
        required_output_cols = ['open', 'high', 'low', 'close', 'volume',
                                'macd', 'signal_line', 'histogram',
                                'signal', 'signal_strength']

        # Final check if all expected columns are present
        if not all(col in df.columns for col in required_output_cols):
             missing = [col for col in required_output_cols if col not in df.columns]
             self.logger.error(f"Internal error: Missing columns before returning from _calculate_signals_single: {missing}")
             return pd.DataFrame()

        return df[required_output_cols].copy() # Return a copy


    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False
    ) -> Dict[str, pd.DataFrame]:
        """
        Generate MACD trading signals with integrated risk management.

        Args:
            ticker (str or List[str]): Ticker symbol(s).
            start_date (str, optional): Start date (YYYY-MM-DD).
            end_date (str, optional): End date (YYYY-MM-DD).
            initial_position (int): Initial position per ticker (can be overridden
                                    by RiskManager if passed a dict).
            latest_only (bool): If True, return only the last row per ticker
                                in the dictionary values.

        Returns:
            Dict[str, pd.DataFrame]: Dictionary mapping ticker symbols to their
                                     results DataFrames. Each DataFrame has a
                                     DatetimeIndex. Returns empty dict on error.
                                     See class docstring for column details.
        """
        tickers_list = normalize_tickers(ticker)
        empty_index = pd.MultiIndex.from_tuples([], names=["ticker", "date"])
        if not tickers_list:
            return pd.DataFrame(index=empty_index)

        all_signals = []
        processed_keys = []
        try:
            lookback_buffer = max(self.slow_period * 3, 60) + self.smooth_period + 30
            data = self._fetch_prices_with_warmup(
                tickers_list,
                warmup_bars=lookback_buffer,
                start_date=start_date,
                end_date=end_date,
                default_lookback=max(252, lookback_buffer),
                latest_only=latest_only,
            )

            if data.empty:
                self.logger.warning(f"No historical data retrieved for ticker(s): {tickers_list}.")
                return pd.DataFrame(index=empty_index)

            if not data.index.is_monotonic_increasing:
                data = data.sort_index()

            ticker_level_name = data.index.names[0] if data.index.names[0] is not None else 0
            for ticker_name, group_data in data.groupby(level=ticker_level_name, sort=False):
                group_data_dt_idx = group_data.droplevel(ticker_level_name)
                rm_initial_pos = initial_position.get(ticker_name, 0) if isinstance(initial_position, dict) else initial_position
                processed_df = self._process_dataframe(group_data_dt_idx, rm_initial_pos, ticker_name)
                if processed_df is not None and not processed_df.empty:
                    all_signals.append(processed_df)
                    processed_keys.append(ticker_name)

            if not all_signals:
                return pd.DataFrame(index=empty_index)

            combined = pd.concat(all_signals, keys=processed_keys, names=['ticker', 'date']).sort_index()
            return self._slice_to_requested_dates(
                combined, start_date=start_date, end_date=end_date, latest_only=latest_only
            )

        except DataRetrievalError as e:
            self.logger.error(f"Data retrieval failed during signal generation: {e}")
            return pd.DataFrame(index=empty_index)
        except ValueError as e:
            self.logger.error(f"Configuration or parameter error: {e}")
            raise
        except Exception as e:
            self.logger.exception(f"Unexpected error generating signals for {ticker}: {e}")
            return pd.DataFrame(index=empty_index)


    def _process_dataframe(self, df_input: pd.DataFrame, initial_pos: int, ticker_id: str) -> Optional[pd.DataFrame]:
        """
        Internal helper to process a single ticker's DataFrame (calculate signals, apply RM, finalize).

        Args:
            df_input (pd.DataFrame): DataFrame for one ticker with DatetimeIndex.
            initial_pos (int): Initial position for this ticker.
            ticker_id (str): Identifier for logging.

        Returns:
            Optional[pd.DataFrame]: Processed DataFrame or None if processing fails.
        """
        # 1. Calculate indicators and raw signals ('signal' column)
        signals_indicators = self._calculate_signals_single(df_input)
        if signals_indicators.empty:
            self.logger.warning(f"Signal calculation failed or returned empty for {ticker_id}. Skipping.")
            return None

        # 2. Apply Risk Management
        try:
            # Ensure all required columns are present for RM
            required_rm_cols = ['signal', 'open', 'high', 'low', 'close']
            if not all(col in signals_indicators.columns for col in required_rm_cols):
                missing = [col for col in required_rm_cols if col not in signals_indicators.columns]
                self.logger.error(f"DataFrame for {ticker_id} missing columns required by RiskManager: {missing}. Skipping.")
                return None

            rm_results = self.risk_manager.apply(signals_indicators[required_rm_cols + ['volume']], initial_pos) # Pass volume if needed downstream
            if rm_results.empty: # Check if RM returned empty
                 self.logger.warning(f"RiskManager returned empty DataFrame for {ticker_id}. Skipping.")
                 return None
        except Exception as rm_err:
            self.logger.error(f"RiskManager failed for {ticker_id}: {rm_err}", exc_info=True)
            return None

        # 3. Combine results, rename RM columns, add back indicators/strength
        # Start with RM results, which should have the correct index
        final_df = rm_results.rename(columns={
            'return': 'rm_strategy_return',
            'cumulative_return': 'rm_cumulative_return',
            'exit_type': 'rm_action'
            # 'signal' column name is preserved correctly by RM and is the core signal
        })

        # Join back indicators and strength calculated earlier, aligning on index
        indicator_cols = ['macd', 'signal_line', 'histogram', 'signal_strength']
        final_df = final_df.join(signals_indicators[indicator_cols], how='left')

        # 4. Calculate auxiliary returns based on final RM position
        try:
             # Ensure 'close' and 'position' columns are present after RM and join
             if 'close' not in final_df.columns or 'position' not in final_df.columns:
                  raise KeyError("Missing 'close' or 'position' column after risk management.")

             final_df['daily_return'] = final_df['close'].pct_change().fillna(0)
             final_df['strategy_return'] = final_df['daily_return'] * final_df['position'].shift(1).fillna(0)
        except Exception as aux_calc_err:
             self.logger.error(f"Failed to calculate auxiliary returns for {ticker_id}: {aux_calc_err}")
             # Decide if this is critical - perhaps return df without these? For now, treat as failure.
             return None

        # 5. Ensure all expected columns are present in the final output
        expected_final_cols = [
            'open', 'high', 'low', 'close', 'volume', 'macd', 'signal_line',
            'histogram', 'signal', 'signal_strength', 'position', 'target_position',
            'daily_return', 'strategy_return', 'rm_strategy_return',
            'rm_cumulative_return', 'rm_action', 'mtm_return',
        ]
        missing_final = [col for col in expected_final_cols if col not in final_df.columns]
        if missing_final:
            self.logger.warning(f"Final DataFrame for {ticker_id} is missing expected columns: {missing_final}. Adding as NaN.")
            for col in missing_final:
                 final_df[col] = np.nan # Add missing columns

        return final_df[expected_final_cols].copy() # Return selected columns in standard order