# trading_system/src/strategies/base_strat.py

"""Minimal abstract base class for trading strategies.

All database connections, SQL execution, TTL caching, and domain queries live
in ``src/data/`` (``PriceRepository``, ``FundamentalsRepository``, ``SignalRepository``).
This class defines the shared strategy contract: parameters, logger, injected
repositories, ``SIGNAL_SEMANTICS``, ``build_risk_manager``, shared warmup
fetching/slicing, and causal ``[0, 1]`` ``signal_strength`` normalization.
"""

from abc import ABC, abstractmethod
import logging
from typing import Any, Dict, List, Optional, Union

import numpy as np
import pandas as pd


def normalize_tickers(tickers: Union[str, List[str]]) -> List[str]:
    """Normalize a single ticker string or sequence into a list of tickers."""
    if isinstance(tickers, str):
        return [tickers]
    return list(tickers)


def normalize_signal_strength(
    raw_strength: pd.Series,
    *,
    window: int = 60,
    already_unit_scaled: bool = False,
) -> pd.Series:
    """Map any strategy strength series causally onto non-negative ``[0.0, 1.0]``.

    Uses a strictly causal scale-invariant Hill / Michaelis-Menten transform
    ``|x| / (|x| + rolling_median(|x| > 0))`` so rupee-scaled indicators (MACD),
    unbounded oscillators (CCI, KST, Williams %R), and small fractional distances
    (Supertrend, VolumeBreakout) all live on a uniform, comparable ``[0, 1]``
    scale with zero lookahead.
    """
    s = pd.to_numeric(raw_strength, errors="coerce").replace([np.inf, -np.inf], np.nan)
    mag = s.abs()
    if already_unit_scaled:
        return mag.clip(lower=0.0, upper=1.0).fillna(0.0)

    def _scale_1d(vals: pd.Series) -> pd.Series:
        nz = vals.where(vals > 1e-12)
        rolling_med = nz.rolling(window=max(5, int(window)), min_periods=1).median().ffill()
        # Fallback to expanding median if leading bars had no nonzero strengths yet
        fallback = nz.expanding(min_periods=1).median().ffill()
        scale = rolling_med.combine_first(fallback)
        denom = vals + scale
        out = np.where(
            (vals > 1e-12) & np.isfinite(denom) & (denom > 0),
            vals / np.where(denom > 0, denom, 1.0),
            0.0,
        )
        return pd.Series(out, index=vals.index, dtype=float).clip(0.0, 1.0)

    if isinstance(mag.index, pd.MultiIndex) and "ticker" in mag.index.names:
        return mag.groupby(level="ticker", group_keys=False).apply(_scale_1d)
    return _scale_1d(mag)


class BaseStrategy(ABC):
    """Abstract base class defining the interface for all trading strategies."""

    SIGNAL_SEMANTICS: str = "state"

    def __init__(
        self,
        db_config: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        *,
        price_repo: Optional[Any] = None,
        fundamentals_repo: Optional[Any] = None,
        signal_repo: Optional[Any] = None,
    ) -> None:
        self.db_config = db_config
        self.params = params or {}
        self.logger = logging.getLogger(self.__class__.__name__)
        self.price_repo = price_repo
        self.fundamentals_repo = fundamentals_repo
        self.signal_repo = signal_repo

    @property
    def exit_on_zero_signal(self) -> bool:
        """Whether RiskManager should exit positions when ``signal == 0``."""
        if "exit_on_zero_signal" in self.params:
            return bool(self.params["exit_on_zero_signal"])
        return self.SIGNAL_SEMANTICS == "state"

    def build_risk_manager(self, **kwargs: Any) -> Any:
        """Construct a RiskManager wired to this strategy's SIGNAL_SEMANTICS and ATR params."""
        from src.strategies.risk_management import RiskManager

        rm_kwargs = dict(kwargs)
        rm_kwargs.setdefault("exit_on_zero_signal", self.exit_on_zero_signal)
        if "long_only" not in rm_kwargs:
            if "long_only" in self.params:
                rm_kwargs["long_only"] = bool(self.params["long_only"])
            elif hasattr(self, "long_only"):
                rm_kwargs["long_only"] = bool(getattr(self, "long_only"))
        for opt_key in (
            "stop_loss_atr",
            "take_profit_atr",
            "trailing_stop_atr",
            "atr_period",
            "max_holding_days",
            "reenter_on_same_signal",
            "execution_lag",
            "fill_price",
        ):
            if opt_key not in rm_kwargs and opt_key in self.params and self.params[opt_key] is not None:
                rm_kwargs[opt_key] = self.params[opt_key]

        # When ATR barriers are active without an explicit take_profit_atr, do not let
        # legacy percentage defaults (0.05 SL / 0.10 TP) cap ATR Chandelier upside (#67).
        using_atr = any(
            rm_kwargs.get(k) is not None and float(rm_kwargs[k]) > 0
            for k in ("stop_loss_atr", "take_profit_atr", "trailing_stop_atr")
        )
        if using_atr:
            if not rm_kwargs.get("take_profit_atr"):
                rm_kwargs.pop("take_profit_pct", None)
            if rm_kwargs.get("stop_loss_atr"):
                rm_kwargs.pop("stop_loss_pct", None)
        return RiskManager(**rm_kwargs)

    def _fetch_prices_with_warmup(
        self,
        tickers: Union[str, List[str]],
        *,
        warmup_bars: int,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        default_lookback: int = 252,
        latest_only: bool = False,
        data_source: str = "yfinance",
    ) -> pd.DataFrame:
        """Fetch historical prices with a calendar-day warmup buffer before ``start_date``.

        Prevents losing 1–3 months at the beginning of every walk-forward fold
        or validation window due to indicator rolling/EMA warmup.
        """
        tickers_list = normalize_tickers(tickers)
        if not tickers_list:
            return pd.DataFrame()

        bars = max(1, int(warmup_bars))
        if latest_only and not start_date and not end_date:
            lookback = max(bars + 40, min(default_lookback, bars * 2 + 40))
            return self.price_repo.get_historical_prices(
                tickers_list, lookback=lookback, data_source=data_source
            )

        if start_date:
            buffer_cal_days = int(bars * 1.6) + 20
            fetch_start = (
                pd.Timestamp(start_date) - pd.Timedelta(days=buffer_cal_days)
            ).strftime("%Y-%m-%d")
            return self.price_repo.get_historical_prices(
                tickers_list,
                from_date=fetch_start,
                to_date=end_date,
                data_source=data_source,
            )

        if end_date:
            return self.price_repo.get_historical_prices(
                tickers_list, to_date=end_date, data_source=data_source
            )

        lookback = max(int(default_lookback), bars + 60)
        return self.price_repo.get_historical_prices(
            tickers_list, lookback=lookback, data_source=data_source
        )

    @staticmethod
    def _slice_to_requested_dates(
        df: pd.DataFrame,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Slice warm-started indicator/RM output back to ``[start_date, end_date]``."""
        if df is None or df.empty:
            return df

        out = df
        if not latest_only and (start_date or end_date):
            if isinstance(out.index, pd.MultiIndex):
                date_level = "date" if "date" in out.index.names else 1
                dates = pd.to_datetime(out.index.get_level_values(date_level))
            else:
                dates = pd.to_datetime(out.index)

            mask = pd.Series(True, index=np.arange(len(out)))
            if start_date:
                mask &= dates >= pd.Timestamp(start_date)
            if end_date:
                mask &= dates <= pd.Timestamp(end_date)
            out = out.loc[mask.to_numpy()]

        if latest_only and not out.empty:
            if isinstance(out.index, pd.MultiIndex):
                ticker_level = "ticker" if "ticker" in out.index.names else 0
                out = out.groupby(level=ticker_level, group_keys=False).tail(1)
            else:
                out = out.tail(1)

        return out

    def _validate_data(self, df: pd.DataFrame, min_records: int = 1) -> bool:
        """Return True when ``df`` is non-empty and has at least ``min_records`` rows."""
        if df.empty or len(df) < min_records:
            self.logger.warning("Insufficient data for analysis")
            return False
        return True

    @abstractmethod
    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate trading signals based on historical data."""
        pass
