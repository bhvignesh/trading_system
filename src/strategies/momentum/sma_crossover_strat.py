# trading_system/src/strategies/momentum/sma_crossover_strat.py

import pandas as pd
import numpy as np
import logging
from typing import Dict, Optional, Union, List

from src.database.config import DatabaseConfig
from src.data import DataRetrievalError, PriceRepository
from src.strategies.base_strat import (
    BaseStrategy,
    normalize_signal_strength,
    normalize_tickers,
)
from src.strategies.risk_management import RiskManager # Ensure correct import path

# Configure logger for this module
logger = logging.getLogger(__name__)

class SMAStrategy(BaseStrategy):
    """
    Implements an optimized Simple Moving Average (SMA) Crossover trading strategy
    with integrated risk management. Optimizes by calculating indicators vectorially
    before applying risk management per ticker.

    Signal Generation Logic: (Same as before)
    Risk Management: (Same as before)
    Output Columns: (Same as before)
    Compatibility: (Same as before)
    """

    SIGNAL_SEMANTICS = "impulse"

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        """ Initializes the SMA strategy. """
        default_params = {
            'short_window': 20, 'long_window': 50, 'stop_loss_pct': 0.05,
            'take_profit_pct': 0.10, 'trailing_stop_pct': 0.0, 'slippage_pct': 0.001,
            'transaction_cost_pct': 0.001, 'long_only': True
        }
        merged_params = {**default_params, **(params or {})}
        super().__init__(db_config=db_config, params=merged_params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")

        try:
            self.short_window = int(self.params.get('short_window'))
            self.long_window = int(self.params.get('long_window'))
        except (ValueError, TypeError) as e:
            logger.error(f"Invalid window parameters: {e}. short={self.params.get('short_window')}, long={self.params.get('long_window')}")
            raise ValueError("Window parameters must be convertible to integers.") from e

        self.long_only = self.params.get('long_only')

        if self.short_window >= self.long_window:
            raise ValueError(f"short_window ({self.short_window}) must be less than long_window ({self.long_window}).")

        risk_params = {
            'stop_loss_pct': self.params.get('stop_loss_pct'),
            'take_profit_pct': self.params.get('take_profit_pct'),
            'trailing_stop_pct': self.params.get('trailing_stop_pct'),
            'slippage_pct': self.params.get('slippage_pct'),
            'transaction_cost_pct': self.params.get('transaction_cost_pct')
        }
        self.risk_manager = self.build_risk_manager(**risk_params)
        logger.debug(f"Initialized SMA Strategy (Optimized): short={self.short_window}, long={self.long_window}, long_only={self.long_only}, Risk Params={risk_params}")


    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False
    ) -> pd.DataFrame:
        """
        Generate SMA crossover signals and apply risk management (Optimized).

        Handles single/multiple tickers and backtesting/latest signal modes.
        Calculates indicators vectorially before applying risk management.
        """
        tickers_list = normalize_tickers(ticker)
        empty_index = pd.MultiIndex.from_tuples([], names=["ticker", "date"])
        if not tickers_list:
            return pd.DataFrame(index=empty_index)

        lookback_required = self.long_window + 1

        try:
            # --- Mode 1: Latest Signal Only ---
            if latest_only:
                logger.debug(f"Generating latest signal only for {tickers_list} with lookback {lookback_required}")
                if start_date or end_date:
                    data = self._fetch_prices_with_warmup(
                        tickers_list,
                        warmup_bars=lookback_required,
                        start_date=start_date,
                        end_date=end_date,
                        default_lookback=max(252, lookback_required + 60),
                        latest_only=False,
                    )
                else:
                    data = self.price_repo.get_historical_prices(tickers_list, lookback=lookback_required)
                if data.empty:
                    return pd.DataFrame(index=empty_index)

                all_signals = self._calculate_smas_and_signals_vectorized(data)
                if all_signals.empty:
                    return pd.DataFrame(index=empty_index)

                if start_date or end_date:
                    all_signals = self._slice_to_requested_dates(
                        all_signals, start_date=start_date, end_date=end_date, latest_only=False
                    )
                    if all_signals.empty:
                        return pd.DataFrame(index=empty_index)

                latest_signal_cols = ['signal', 'signal_strength', 'strength', 'close', 'short_sma', 'long_sma']
                for col in latest_signal_cols:
                    if col not in all_signals.columns:
                        all_signals[col] = np.nan
                return all_signals.groupby(level='ticker', group_keys=False).tail(1)[latest_signal_cols]

            # --- Mode 2: Backtesting (Full Period - Vectorized + Uniform MultiIndex) ---
            logger.debug(f"Generating full backtest signals for {tickers_list} from {start_date} to {end_date}")
            data = self._fetch_prices_with_warmup(
                tickers_list,
                warmup_bars=lookback_required,
                start_date=start_date,
                end_date=end_date,
                default_lookback=max(252, lookback_required + 60),
                latest_only=False,
            )
            if data.empty:
                logger.warning(f"No data retrieved for backtest: {tickers_list} [{start_date}-{end_date}]")
                return pd.DataFrame(index=empty_index)

            required_cols = ['open', 'high', 'low', 'close']
            if not all(col in data.columns for col in required_cols):
                logger.error(f"Fetched data missing required columns: {required_cols}. Cannot proceed.")
                return pd.DataFrame(index=empty_index)

            signals_with_indicators = self._calculate_smas_and_signals_vectorized(data)
            if signals_with_indicators.empty:
                logger.warning("Vectorized signal calculation returned empty DataFrame.")
                return pd.DataFrame(index=empty_index)

            signals_list = []
            processed_keys = []
            for t, group_with_multi_index in signals_with_indicators.groupby(level='ticker', sort=False):
                group = group_with_multi_index.droplevel('ticker')
                if not isinstance(group.index, pd.DatetimeIndex):
                    logger.error(f"Ticker {t}: Group index is not DatetimeIndex. Skipping.")
                    continue
                if len(group) < lookback_required:
                    logger.warning(f"Insufficient data for {t} after buffer fetch: {len(group)} < {lookback_required}")
                    continue
                if not self._validate_ohlc(group):
                    logger.warning(f"Validation failed for {t} OHLC data. Skipping.")
                    continue

                try:
                    risk_managed = self.risk_manager.apply(group.copy(), initial_position)
                except Exception as rm_err:
                    logger.error(f"RiskManager failed for ticker {t}: {rm_err}", exc_info=True)
                    continue

                risk_managed['daily_return'] = risk_managed['close'].pct_change().fillna(0)
                risk_managed['strategy_return'] = risk_managed['daily_return'] * risk_managed['position'].shift(1).fillna(0)
                risk_managed.rename(
                    columns={
                        'return': 'rm_strategy_return',
                        'cumulative_return': 'rm_cumulative_return',
                        'exit_type': 'rm_action',
                    },
                    inplace=True,
                )
                signals_list.append(risk_managed)
                processed_keys.append(t)

            if not signals_list:
                logger.warning("No signals generated for any ticker after RM application.")
                return pd.DataFrame(index=empty_index)

            final_signals_unfiltered = pd.concat(
                signals_list, keys=processed_keys, names=['ticker', 'date']
            ).sort_index()

            final_signals = self._slice_to_requested_dates(
                final_signals_unfiltered, start_date=start_date, end_date=end_date, latest_only=False
            )

            if final_signals.empty:
                logger.warning(f"Final signals DataFrame is empty AFTER filtering for dates {start_date} to {end_date}.")
            return final_signals

        except DataRetrievalError as dre:
            logger.error(f"Data retrieval error for {ticker}: {dre}")
            return pd.DataFrame(index=empty_index)
        except ValueError as ve:
            logger.error(f"Configuration or calculation error for SMA strategy: {ve}", exc_info=True)
            return pd.DataFrame(index=empty_index)
        except Exception as e:
            logger.error(f"Unexpected error generating signals for {ticker}: {e}", exc_info=True)
            return pd.DataFrame(index=empty_index)


    def _calculate_smas_and_signals_vectorized(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate SMAs and generate raw crossover signals vectorially for single
        or multi-ticker DataFrames.

        Args:
            df (pd.DataFrame): Input DataFrame, indexed by DatetimeIndex (single ticker)
                               or MultiIndex ['ticker', 'date'] (multi-ticker).
                               Must contain 'open', 'high', 'low', 'close'.

        Returns:
            pd.DataFrame: Original DataFrame with added columns:
                          'short_sma', 'long_sma', 'signal', 'strength'.
                          Returns an empty DataFrame on failure.
        """
        if df.empty:
            return pd.DataFrame()

        required_cols = ['open', 'high', 'low', 'close']
        if not all(col in df.columns for col in required_cols):
             missing = [col for col in required_cols if col not in df.columns]
             logger.error(f"Input missing required columns for vectorized calculation: {missing}")
             return pd.DataFrame()

        df_calc = df.copy() # Work on a copy

        # Determine grouping for rolling calculations
        grouping_level = 'ticker' if isinstance(df_calc.index, pd.MultiIndex) else None

        try:
            # Calculate SMAs - Use groupby if multi-index, otherwise apply directly
            if grouping_level:
                close_prices = df_calc.groupby(level=grouping_level)['close']
                df_calc['short_sma'] = close_prices.rolling(window=self.short_window, min_periods=self.short_window).mean().reset_index(level=0, drop=True)
                df_calc['long_sma'] = close_prices.rolling(window=self.long_window, min_periods=self.long_window).mean().reset_index(level=0, drop=True)
            else: # Single ticker
                df_calc['short_sma'] = df_calc['close'].rolling(window=self.short_window, min_periods=self.short_window).mean()
                df_calc['long_sma'] = df_calc['close'].rolling(window=self.long_window, min_periods=self.long_window).mean()

            # Calculate previous SMAs (shift respects grouping in MultiIndex)
            df_calc['prev_short'] = df_calc.groupby(level=grouping_level)['short_sma'].shift(1) if grouping_level else df_calc['short_sma'].shift(1)
            df_calc['prev_long'] = df_calc.groupby(level=grouping_level)['long_sma'].shift(1) if grouping_level else df_calc['long_sma'].shift(1)

        except ValueError as e:
             logger.error(f"Error during vectorized rolling/shift calculation: {e}")
             return pd.DataFrame()
        except Exception as e: # Catch other potential errors like KeyError if 'close' is missing
             logger.error(f"Unexpected error during vectorized indicator calculation: {e}", exc_info=True)
             return pd.DataFrame()


        # Identify crossover conditions
        crossed_above = (df_calc['short_sma'] > df_calc['long_sma']) & (df_calc['prev_short'] <= df_calc['prev_long'])
        crossed_below = (df_calc['short_sma'] < df_calc['long_sma']) & (df_calc['prev_short'] >= df_calc['prev_long'])

        # Generate signals
        df_calc['signal'] = 0
        df_calc.loc[crossed_above, 'signal'] = 1
        df_calc.loc[crossed_below, 'signal'] = -1

        # Calculate normalized [0, 1] signal_strength (preserving 'strength' alias) (#30)
        raw_strength = pd.Series(
            np.where(
                np.abs(df_calc['close']) > 1e-9,
                (df_calc['short_sma'] - df_calc['long_sma']) / df_calc['close'],
                0.0,
            ),
            index=df_calc.index,
        ).fillna(0.0)
        df_calc['signal_strength'] = normalize_signal_strength(raw_strength)
        df_calc['strength'] = df_calc['signal_strength']

        # Preserve -1 bearish crossover exits; RiskManager(long_only=...) blocks short entries (#62)

        # Drop temporary columns before returning
        df_calc = df_calc.drop(columns=['prev_short', 'prev_long'], errors='ignore')

        return df_calc

    def _validate_ohlc(self, df: pd.DataFrame) -> bool:
        """ Basic check for required OHLC columns. """
        required = ['open', 'high', 'low', 'close']
        if not all(col in df.columns for col in required):
             missing = [col for col in required if col not in df.columns]
             logger.debug(f"Validation failed: Missing OHLC columns: {missing}")
             return False
        return True

    # Removed the _validate_data method as validation is now more integrated
    # into the generate_signals flow (checking length and OHLC within the loop/single ticker path)