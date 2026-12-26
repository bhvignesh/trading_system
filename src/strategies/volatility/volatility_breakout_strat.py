# trading_system/src/strategies/volatality/volatility_breakout.py

import pandas as pd
import numpy as np
from typing import Dict, Optional, Union, List
from src.data import PriceRepository
from src.strategies.base_strat import (
    BaseStrategy,
    normalize_signal_strength,
    normalize_tickers,
)
from src.database.config import DatabaseConfig
from src.strategies.risk_management import RiskManager


class VolatilityBreakout(BaseStrategy):
    """
    Volatility Breakout Strategy with Integrated Risk Management.

    This strategy generates trading signals based on price breakouts above and below
    volatility-defined bands computed from historical price data. For a given price series Pₜ, 
    the following are calculated over a lookback period (L):

        Center Line (μₜ) = Moving average of close prices over L days.
        Volatility (σₜ) = Rolling standard deviation of close prices over L days, or the Average 
                         True Range (ATR) computed over an alternative period if 'use_atr' is True.
        Upper Band (Uₜ) = μₜ + (volatility_multiplier × σₜ)
        Lower Band (Lₜ) = μₜ - (volatility_multiplier × σₜ)

    Trading signals are defined as:
        • Buy Signal:  Generate signal = 1 if the close price exceeds the upper band (Pₜ > Uₜ).
        • Sell Signal: Generate signal = –1 if the close price falls below the lower band (Pₜ < Lₜ).
        • Otherwise, signal = 0.

    Signal Strength is computed to quantify the breakout magnitude. Specifically:
        • For a buy signal, signal_strength = (Pₜ – Uₜ) / (σₜ + ε)
        • For a sell signal, signal_strength = (Pₜ – Lₜ) / (σₜ + ε)
    where ε is a small constant (e.g. 1e-6) to avoid division by zero.

    Risk Management:
        Risk management is applied via the RiskManager component. After generating raw signals, 
        the RiskManager adjusts entry prices for slippage and transaction costs, determines stop-loss 
        and take-profit thresholds, and calculates the realized and cumulative returns.

    The strategy supports both backtesting (using start_date and end_date parameters) and forecasting 
    (by using latest_only to return only the most recent signal) and can handle a list of ticker symbols 
    with vectorized calculations.

    Args:
        db_config (DatabaseConfig): Database configuration instance.
        params (dict, optional): Strategy-specific parameters. Supported parameters include:
            - 'lookback_period' (int): Lookback period for volatility and center line calculation (default: 20).
            - 'volatility_multiplier' (float): Multiplier for the volatility to compute bands (default: 2.0).
            - 'use_atr' (bool): Use ATR as the volatility measure instead of standard deviation (default: False).
            - 'atr_period' (int): Lookback period for ATR calculation (default: 14).
            - 'stop_loss_pct' (float): Stop-loss percentage (default: 0.05).
            - 'take_profit_pct' (float): Take-profit percentage (default: 0.10).
            - 'trailing_stop_pct' (float): Trailing stop percentage (default: 0.0).
            - 'slippage_pct' (float): Slippage percentage (default: 0.001).
            - 'transaction_cost_pct' (float): Transaction cost percentage (default: 0.001).
            - 'long_only' (bool): If True, restricts trading to long positions only (default: True).

    Returns:
        pd.DataFrame: DataFrame containing the following columns:
            • 'open', 'high', 'low', 'close', 'volume'       : Price data for risk management.
            • 'center_line'                                   : Rolling mean of the close price.
            • 'volatility'                                    : Rolling standard deviation or ATR.
            • 'upper_band', 'lower_band'                      : Volatility bands.
            • 'signal'                                        : Raw trading signal (1, -1 or 0).
            • 'signal_strength'                               : Normalized breakout magnitude.
            • Additional risk management columns: 'position', 'return',
               'cumulative_return', 'exit_type', etc.
        The index is a datetime index for a single ticker or a MultiIndex (ticker, date) for multiple tickers.
    """

    SIGNAL_SEMANTICS = "impulse"

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        """Initialize the Volatility Breakout strategy with default and user-provided parameters."""
        default_params = {
            'lookback_period': 20,
            'volatility_multiplier': 2.0,
            'use_atr': False,
            'atr_period': 14,
            'stop_loss_pct': 0.05,
            'take_profit_pct': 0.10,
            'trailing_stop_pct': 0.0,
            'slippage_pct': 0.001,
            'transaction_cost_pct': 0.001,
            'long_only': True
        }
        if params:
            default_params.update(params)
        super().__init__(db_config=db_config, params=default_params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")

    def generate_signals(self,
                         ticker: Union[str, List[str]],
                         start_date: Optional[str] = None,
                         end_date: Optional[str] = None,
                         initial_position: int = 0,
                         latest_only: bool = False) -> pd.DataFrame:
        """
        Generate trading signals based on volatility breakout and apply risk management.

        Mathematically, for each price series Pₜ:
            • Center Line (μₜ) = rolling mean(Pₜ, L)
            • Volatility (σₜ) = rolling std(Pₜ, L)   [or ATR if 'use_atr' is True]
            • Upper Band (Uₜ) = μₜ + (volatility_multiplier × σₜ)
            • Lower Band (Lₜ) = μₜ – (volatility_multiplier × σₜ)

        Trading signals:
            • Signal = 1 (Buy)  if Pₜ > Uₜ.
            • Signal = –1 (Sell) if Pₜ < Lₜ.
            • Otherwise, signal = 0.

        Signal strength quantifies the relative breakout:
            • For a buy:  (Pₜ – Uₜ) / (σₜ + ε)
            • For a sell: (Pₜ – Lₜ) / (σₜ + ε)
        where ε is a small constant (1e-6).

        Risk management is then applied to adjust the raw signals using stop-loss, take-profit,
        slippage, and transaction cost adjustments via the RiskManager.

        Args:
            ticker (str or List[str]): Stock ticker symbol or list of ticker symbols.
            start_date (str, optional): Backtesting start date in 'YYYY-MM-DD' format.
            end_date (str, optional): Backtesting end date in 'YYYY-MM-DD' format.
            initial_position (int): Starting trading position (default: 0).
            latest_only (bool): If True, returns only the most recent row for each ticker.

        Returns:
            pd.DataFrame: DataFrame with price data, computed technical indicators, raw signals,
            normalized signal strength, and risk-managed trading performance metrics.
        """
        tickers_list = normalize_tickers(ticker)
        empty_index = pd.MultiIndex.from_tuples([], names=["ticker", "date"])
        if not tickers_list:
            return pd.DataFrame(index=empty_index)

        lb = int(self.params['lookback_period'])
        min_required = max(lb, int(self.params['atr_period']) if self.params['use_atr'] else lb) + 10

        price_data = self._fetch_prices_with_warmup(
            tickers_list,
            warmup_bars=min_required,
            start_date=start_date,
            end_date=end_date,
            default_lookback=252,
            latest_only=latest_only,
        )
        if price_data.empty:
            return pd.DataFrame(index=empty_index)

        # Filter out individually short tickers (e.g., recent IPOs) instead of aborting the whole batch.
        if "ticker" in price_data.index.names:
            counts = price_data.groupby(level='ticker').size()
            valid_tickers = counts[counts >= min_required].index.tolist()
            dropped = len(counts) - len(valid_tickers)
            if dropped > 0:
                self.logger.warning(
                    f"Skipping {dropped} ticker(s) with fewer than {min_required} bars for VolatilityBreakout."
                )
            if not valid_tickers:
                return pd.DataFrame(index=empty_index)
            price_data = price_data.loc[valid_tickers].sort_index()
        elif len(price_data) < min_required:
            self.logger.warning("Insufficient data to generate volatility breakout signals for provided ticker(s).")
            return pd.DataFrame(index=empty_index)

        vm = self.params['volatility_multiplier']
        eps = 1e-6  # To prevent division by zero

        # Calculate indicators in a vectorized fashion.
        if "ticker" in price_data.index.names:
            # Multi-ticker: use groupby transform to align indices.
            if self.params['use_atr']:
                atr_period = int(self.params['atr_period'])
                volatility = price_data.groupby(level='ticker', group_keys=False).apply(
                    lambda group: self._calculate_atr(group, period=atr_period)
                )
                # Ensure volatility has the same (ticker, date) index.
                volatility = volatility.sort_index()
            else:
                volatility = price_data.groupby(level='ticker')['close'].transform(
                    lambda x: x.rolling(lb, min_periods=lb).std()
                )
            center_line = price_data.groupby(level='ticker')['close'].transform(
                lambda x: x.rolling(lb, min_periods=lb).mean()
            )
        else:
            # Single ticker processing.
            if self.params['use_atr']:
                volatility = self._calculate_atr(price_data, period=int(self.params['atr_period']))
            else:
                volatility = price_data['close'].rolling(window=lb, min_periods=lb).std()
            center_line = price_data['close'].rolling(window=lb, min_periods=lb).mean()

        # Compute the upper and lower volatility bands.
        upper_band = center_line + (vm * volatility)
        lower_band = center_line - (vm * volatility)

        # Construct the result DataFrame with price and indicator data.
        result = price_data.copy()
        result['center_line'] = center_line
        result['volatility'] = volatility
        result['upper_band'] = upper_band
        result['lower_band'] = lower_band

        # Generate raw trading signals based on price breakouts.
        result['signal'] = 0
        result.loc[result['close'] > result['upper_band'], 'signal'] = 1
        result.loc[result['close'] < result['lower_band'], 'signal'] = -1

        # Apply long-only constraint before normalizing strength onto [0, 1] (#30)
        if self.params['long_only']:
            result.loc[result['signal'] == -1, 'signal'] = 0

        raw_str = pd.Series(0.0, index=result.index, dtype=float)
        raw_str.loc[result['signal'] == 1] = (
            (result['close'] - result['upper_band']) / (result['volatility'] + eps)
        ).loc[result['signal'] == 1].abs()
        raw_str.loc[result['signal'] == -1] = (
            (result['lower_band'] - result['close']) / (result['volatility'] + eps)
        ).loc[result['signal'] == -1].abs()
        result['signal_strength'] = normalize_signal_strength(raw_str)

        # Remove observations with NaN values due to the rolling calculations.
        result = result.dropna()

        risk_manager = self.build_risk_manager(
            stop_loss_pct=self.params.get('stop_loss_pct', 0.05),
            take_profit_pct=self.params.get('take_profit_pct', 0.10),
            trailing_stop_pct=self.params.get('trailing_stop_pct', 0.0),
            slippage_pct=self.params.get('slippage_pct', 0.001),
            transaction_cost_pct=self.params.get('transaction_cost_pct', 0.001)
        )
        result = risk_manager.apply(result, initial_position=initial_position)

        return self._slice_to_requested_dates(
            result, start_date=start_date, end_date=end_date, latest_only=latest_only
        )

    def _calculate_atr(self, price_data: pd.DataFrame, period: int = 14) -> pd.Series:
        """
        Calculate the Average True Range (ATR) as a measure of volatility.

        ATR is computed as the exponential moving average of the True Range (TR), where TR is defined as:
            TR = max[
                (current high - current low),
                abs(current high - previous close),
                abs(current low - previous close)
            ]

        Args:
            price_data (pd.DataFrame): DataFrame with columns 'high', 'low', and 'close'.
            period (int): Lookback period for the ATR calculation (default: 14).

        Returns:
            pd.Series: Series of ATR values computed using Wilder's smoothing method.
        """
        high = price_data['high']
        low = price_data['low']
        prev_close = price_data['close'].shift(1)

        tr1 = high - low
        tr2 = (high - prev_close).abs()
        tr3 = (low - prev_close).abs()

        true_range = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
        atr = true_range.ewm(alpha=1/period, min_periods=period).mean()
        return atr