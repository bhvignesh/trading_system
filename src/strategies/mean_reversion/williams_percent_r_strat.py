# trading_system/src/strategies/williams_percent_r.py

import pandas as pd
import numpy as np
import logging
from typing import Dict, Optional, Union, List

from src.data import DataRetrievalError, PriceRepository
from src.database.config import DatabaseConfig
from src.strategies.base_strat import (
    BaseStrategy,
    normalize_signal_strength,
    normalize_tickers,
)
from src.strategies.risk_management import RiskManager

class WilliamsRStrategy(BaseStrategy):
    """
    Williams %R Trading Strategy with Integrated Risk Management.

    The Williams %R indicator is computed as:
        WR = -100 * ((Highest High - Close) / (Highest High - Lowest Low))
    where Highest High and Lowest Low are computed over a lookback period (default 14 days).

    Trading signals are generated as follows:
        - A buy signal (signal = 1) is triggered when the previous WR value is above the
          oversold threshold (default -80) and the current WR value crosses below or equals -80.
        - A sell signal (signal = -1) is triggered when the previous WR value is below the
          overbought threshold (default -20) and the current WR value crosses above or equals -20.
        - In a long-only strategy, sell signals are neutralized (i.e. set to 0).
    
    Signal strength is computed as the absolute difference between the WR value and the 
    relevant threshold for active signals:
        - For a buy:    |WR - (oversold)|
        - For a sell:   |WR - (overbought)|
        - Otherwise:    0.0

    After signal generation, the RiskManager is applied. This component:
        - Adjusts the entry price for slippage and transaction cost.
        - Computes stop-loss and take-profit thresholds.
        - Determines exit events (for stop loss, take profit, or a signal reversal).
        - Computes the realized return and cumulative return.
    
    The strategy supports:
        - Backtesting with a specific date range.
        - End-of-day forecasting (using minimal lookback data).
        - Vectorized processing of a single ticker or a list of tickers.
    
    Output:
        A DataFrame containing for each date (and ticker if applicable):
          - 'open', 'high', 'low', 'close': Price data.
          - 'wr': Williams %R indicator.
          - 'signal': Trading signal (1 for buy, -1 for sell, 0 for hold).
          - 'signal_strength': Strength of the signal.
          - 'position': Trading position after risk management.
          - 'return': Realized trade return on exit events.
          - 'cumulative_return': Cumulative strategy return.
          - 'exit_type': Reason for exit (stop_loss, take_profit, signal_exit).

    Args:
        db_config: Database configuration details.
        params (dict, optional): Strategy-specific parameters including:
            - 'wr_period': Lookback period for WR calculation (default: 14).
            - 'oversold_threshold': Oversold level (default: -80).
            - 'overbought_threshold': Overbought level (default: -20).
            - 'data_lookback': Number of records to retrieve if no date range is given (default: 252).
            - 'long_only': Flag for long-only trading (default: True).
            - 'stop_loss_pct': Stop loss percentage (default: 0.05).
            - 'trailing_stop_pct': Trailing Stop percentage (default: 0.0).
            - 'take_profit_pct': Take profit percentage (default: 0.10).
            - 'slippage_pct': Slippage percentage (default: 0.001).
            - 'transaction_cost_pct': Transaction cost percentage (default: 0.001).

    Methods:
        generate_signals: Generates the Williams %R signals, applies risk management, and returns
                          a DataFrame for backtesting or EOD signal forecast.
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
        Initialize the Williams %R Strategy.

        Args:
            db_config: A database configuration object.
            params (dict, optional): Strategy-specific parameters.
        """
        super().__init__(db_config=db_config, params=params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")
        self.logger.info("WilliamsRStrategy initialized with parameters: %s", self.params)
        self.long_only = bool(self.params.get('long_only', True))
        # Epsilon for numerical stability in WR calculation (denominator + epsilon)
        self.epsilon = 1e-9 
    
    def _calculate_wr_signals(
        self,
        data: pd.DataFrame, # Expects a copy of the original data for modification
        wr_period: int,
        oversold: int,
        overbought: int
    ) -> pd.DataFrame:
        """
        Helper function to calculate Williams %R and signals for a single DataFrame.
        This function expects `data` to be for a single ticker and sorted by date.
        It returns a DataFrame that might be shorter than input if leading WR values are NaN,
        or an empty DataFrame if no valid WR values can be computed.
        """
        # Calculate Williams %R
        high_roll = data['high'].rolling(window=wr_period, min_periods=wr_period).max()
        low_roll = data['low'].rolling(window=wr_period, min_periods=wr_period).min()
        denominator = high_roll - low_roll
        
        data['wr'] = -100 * ((high_roll - data['close']) / (denominator + self.epsilon))
        data['wr'] = data['wr'].replace([np.inf, -np.inf], np.nan) # Handle potential infinities
        
        # Drop rows where WR could not be calculated (typically leading NaNs from rolling operation
        # or if input prices themselves were NaN causing WR to be NaN).
        # A .copy() is implicitly made by dropna if 'data' might be a view.
        # Explicit .copy() here on `processed_data` ensures it's a new object.
        processed_data = data.dropna(subset=['wr']).copy() 

        if processed_data.empty:
            # If all WR values were NaN or the input DataFrame was too short/problematic
            # to yield any valid WR after dropna.
            return processed_data # Return the empty DataFrame

        # Generate signals using .shift() for previous WR value
        processed_data['prev_wr'] = processed_data['wr'].shift(1)
        
        # Signal conditions (NaNs in prev_wr will result in False, correctly yielding no signal)
        buy_cond = (processed_data['prev_wr'] > oversold) & (processed_data['wr'] <= oversold)
        sell_cond = (processed_data['prev_wr'] < overbought) & (processed_data['wr'] >= overbought)
        
        processed_data['signal'] = 0 # Default to hold
        processed_data.loc[buy_cond, 'signal'] = 1
        processed_data.loc[sell_cond, 'signal'] = -1

        if self.long_only:
            processed_data['signal'] = processed_data['signal'].clip(lower=0)

        # Normalize Williams %R excursion onto [0, 1] (fixes 0..25 raw scale #30)
        processed_data['signal_strength'] = 0.0
        buy_signal_mask = processed_data['signal'] == 1
        if buy_signal_mask.any():
            denom_buy = max(1.0, abs(-100.0 - float(oversold)))
            processed_data.loc[buy_signal_mask, 'signal_strength'] = (
                np.abs(processed_data.loc[buy_signal_mask, 'wr'] - oversold) / denom_buy
            ).clip(0.0, 1.0)

        sell_signal_mask = processed_data['signal'] == -1
        if sell_signal_mask.any():
            denom_sell = max(1.0, abs(0.0 - float(overbought)))
            processed_data.loc[sell_signal_mask, 'signal_strength'] = (
                np.abs(processed_data.loc[sell_signal_mask, 'wr'] - overbought) / denom_sell
            ).clip(0.0, 1.0)
        processed_data['signal_strength'] = normalize_signal_strength(
            processed_data['signal_strength'], already_unit_scaled=True
        )
        
        processed_data = processed_data.drop(columns=['prev_wr']) # Clean up temporary column
        
        return processed_data

    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False
    ) -> pd.DataFrame:
        """
        Generate trading signals using the Williams %R indicator, then apply risk management rules.

        Args:
            ticker (str or List[str]): Single ticker symbol or list of ticker strings.
            start_date (str, optional): Backtest start in 'YYYY-MM-DD' format.
            end_date (str, optional): Backtest end in 'YYYY-MM-DD' format.
            initial_position (int): Starting position (default: 0).
            latest_only (bool): If True, returns only the final row (per ticker in multi-ticker mode).

        Returns:
            pd.DataFrame: A DataFrame containing price data, indicator values, raw signals, 
            risk-managed positions, realized returns, cumulative returns, and exit types.
            Returns an empty DataFrame if no data is retrieved or if signals cannot be generated.
        """
        wr_period = int(self.params.get("wr_period", 14))
        oversold = int(self.params.get("oversold_threshold", -80))
        overbought = int(self.params.get("overbought_threshold", -20))
        
        default_data_lookback = 252 
        data_lookback_param = self.params.get("data_lookback", default_data_lookback)
        try:
            data_lookback = int(data_lookback_param)
        except (ValueError, TypeError): # Added TypeError for None case
            self.logger.warning(f"Invalid data_lookback '{data_lookback_param}', using default {default_data_lookback}.")
            data_lookback = default_data_lookback

        if oversold >= overbought:
            self.logger.error("Configuration error: oversold_threshold must be less than overbought_threshold.")
            raise ValueError("oversold_threshold must be less than overbought_threshold")

        risk_manager = self.build_risk_manager(
            stop_loss_pct=self.params.get('stop_loss_pct', 0.05),
            take_profit_pct=self.params.get('take_profit_pct', 0.10),
            trailing_stop_pct=self.params.get('trailing_stop_pct', 0.0),
            slippage_pct=self.params.get('slippage_pct', 0.001),
            transaction_cost_pct=self.params.get('transaction_cost_pct', 0.001)
        )
        
        # Define expected columns for empty DataFrame returns for consistency
        # These are columns that this strategy *might* produce before RiskManager adds its own.
        # RiskManager itself adds 'position', 'return', 'cumulative_return', 'exit_type'.
        # So, the DataFrame passed to RiskManager should have at least 'open','high','low','close','signal'.
        # And this strategy calculates 'wr' and 'signal_strength'.
        empty_df_cols = ['open', 'high', 'low', 'close', 'volume', # from get_historical_prices
                         'wr', 'signal', 'signal_strength', # from this strategy
                         'position', 'return', 'cumulative_return', 'exit_type'] # from RiskManager
        # Deduplicate (though unlikely to have duplicates here)
        empty_df_cols = sorted(list(set(empty_df_cols)))


        tickers_list = normalize_tickers(ticker)
        empty_index = pd.MultiIndex.from_tuples([], names=["ticker", "date"])
        if not tickers_list:
            return pd.DataFrame(columns=empty_df_cols, index=empty_index)

        df_all = self._fetch_prices_with_warmup(
            tickers_list,
            warmup_bars=wr_period + 5,
            start_date=start_date,
            end_date=end_date,
            default_lookback=data_lookback,
            latest_only=latest_only,
        )

        if df_all.empty:
            self.logger.warning(f"No data retrieved for tickers: {tickers_list} with specified date range/lookback.")
            return pd.DataFrame(columns=empty_df_cols, index=empty_index)

        df_processed_parts = []
        processed_keys = []
        for tkr, group in df_all.groupby(level='ticker', sort=False):
            group_sorted = group.droplevel('ticker').sort_index()
            if len(group_sorted) < wr_period:
                self.logger.warning(
                    f"Ticker {tkr} has insufficient data ({len(group_sorted)} rows, "
                    f"need {wr_period}) for WR calculation. Skipping."
                )
                continue
            sig_df = self._calculate_wr_signals(group_sorted.copy(), wr_period, oversold, overbought)
            if not sig_df.empty:
                df_processed_parts.append(sig_df)
                processed_keys.append(tkr)

        if not df_processed_parts:
            self.logger.warning("No signals generated for any ticker after processing.")
            return pd.DataFrame(columns=empty_df_cols, index=empty_index)

        df_processed = pd.concat(df_processed_parts, keys=processed_keys, names=['ticker', 'date']).sort_index()
        df_risk = risk_manager.apply(df_processed, initial_position).sort_index()

        return self._slice_to_requested_dates(
            df_risk, start_date=start_date, end_date=end_date, latest_only=latest_only
        )