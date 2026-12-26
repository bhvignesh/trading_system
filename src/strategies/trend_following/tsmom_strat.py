# trading_system/src/strategies/trend_following/tsmom_strat.py

"""Time-Series Momentum (TSMOM) Strategy — Moskowitz, Ooi & Pedersen (2012).

Economic mechanism:
    Unlike fixed take-profit technical indicators that cap multi-month winners
    at +6–10%, institutional Time-Series Momentum measures each asset's own
    volatility-normalized trend across multiple horizons (3M / 6M / 12M),
    rides trends uncapped (``take_profit_pct=None``) with an ATR trailing stop
    (``trailing_stop_atr=3.0``), and automatically moves to cash when absolute
    trend breaks down.
"""

import logging
from typing import Any, Dict, List, Optional, Tuple, Union

import numpy as np
import pandas as pd

from src.data import DataRetrievalError, PriceRepository
from src.data.returns import compute_safe_returns
from src.database.config import DatabaseConfig
from src.strategies.base_strat import (
    BaseStrategy,
    normalize_signal_strength,
    normalize_tickers,
)

logger = logging.getLogger(__name__)


class TSMomentumStrategy(BaseStrategy):
    """Multi-horizon volatility-scaled Time-Series Momentum with uncapped ATR trailing stops."""

    SIGNAL_SEMANTICS = "state"

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict[str, Any]] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        default_params: Dict[str, Any] = {
            "short_horizon": 63,
            "medium_horizon": 126,
            "long_horizon": 252,
            "vol_window": 63,
            "min_positive_horizons": 2,
            "entry_threshold": 0.15,
            "exit_threshold": 0.0,
            "long_only": True,
            # Uncapped winners + volatility-scaled ATR trailing stop
            "stop_loss_pct": None,
            "take_profit_pct": None,
            "trailing_stop_pct": 0.0,
            "stop_loss_atr": 2.5,
            "trailing_stop_atr": 3.0,
            "atr_period": 14,
            "slippage_pct": 0.001,
            "transaction_cost_pct": 0.001,
        }
        merged = {**default_params, **(params or {})}
        super().__init__(db_config=db_config, params=merged, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")

        self.short_horizon = max(10, int(self.params["short_horizon"]))
        self.medium_horizon = max(self.short_horizon + 5, int(self.params["medium_horizon"]))
        self.long_horizon = max(self.medium_horizon + 10, int(self.params["long_horizon"]))
        self.vol_window = max(15, int(self.params["vol_window"]))
        self.min_positive_horizons = max(1, min(3, int(self.params["min_positive_horizons"])))
        self.entry_threshold = float(self.params["entry_threshold"])
        self.exit_threshold = float(self.params["exit_threshold"])
        self.long_only = bool(self.params["long_only"])

        self.risk_manager = self.build_risk_manager(
            stop_loss_pct=self.params.get("stop_loss_pct"),
            take_profit_pct=self.params.get("take_profit_pct"),
            trailing_stop_pct=self.params.get("trailing_stop_pct", 0.0),
            slippage_pct=self.params.get("slippage_pct", 0.001),
            transaction_cost_pct=self.params.get("transaction_cost_pct", 0.001),
            stop_loss_atr=self.params.get("stop_loss_atr"),
            trailing_stop_atr=self.params.get("trailing_stop_atr"),
            atr_period=self.params.get("atr_period", 14),
        )

    def _compute_ticker_signals(self, df: pd.DataFrame) -> pd.DataFrame:
        """Compute strictly causal multi-horizon vol-scaled TSMOM state signals for one ticker."""
        out = df.sort_index().copy()
        close = out["close"].astype(float)
        rets = compute_safe_returns(close)
        ann_vol = (
            rets.rolling(self.vol_window, min_periods=max(10, self.vol_window // 2))
            .std(ddof=1)
            * np.sqrt(252.0)
        ).clip(lower=0.05)

        horizons: Tuple[int, int, int] = (
            self.short_horizon,
            self.medium_horizon,
            self.long_horizon,
        )
        scaled_trends: List[pd.Series] = []
        pos_votes = pd.Series(0, index=out.index, dtype=int)
        neg_votes = pd.Series(0, index=out.index, dtype=int)

        for h in horizons:
            r_h = close.pct_change(h, fill_method=None)
            pos_votes = pos_votes + (r_h > 0.0).astype(int)
            neg_votes = neg_votes + (r_h < 0.0).astype(int)
            scaled_trends.append(r_h / (ann_vol * np.sqrt(h / 252.0)))

        trend_score = (scaled_trends[0] + scaled_trends[1] + scaled_trends[2]) / 3.0
        out["tsmom_score"] = trend_score
        out["ann_vol"] = ann_vol

        # Persistent state signal: +1 when trend confirmed, -1 if short allowed, 0 in cash
        sig = np.zeros(len(out), dtype=int)
        t_vals = trend_score.to_numpy(dtype=float)
        p_vals = pos_votes.to_numpy(dtype=int)
        n_vals = neg_votes.to_numpy(dtype=int)

        state = 0
        for i in range(len(out)):
            sc = t_vals[i]
            if not np.isfinite(sc):
                state = 0
            elif state == 0:
                if sc >= self.entry_threshold and p_vals[i] >= self.min_positive_horizons:
                    state = 1
                elif (
                    not self.long_only
                    and sc <= -self.entry_threshold
                    and n_vals[i] >= self.min_positive_horizons
                ):
                    state = -1
            elif state == 1:
                if (
                    not self.long_only
                    and sc <= -self.entry_threshold
                    and n_vals[i] >= self.min_positive_horizons
                ):
                    state = -1
                elif sc <= self.exit_threshold or p_vals[i] < self.min_positive_horizons:
                    state = 0
            elif state == -1:
                if sc >= self.entry_threshold and p_vals[i] >= self.min_positive_horizons:
                    state = 1
                elif sc >= -self.exit_threshold or n_vals[i] < self.min_positive_horizons:
                    state = 0
            sig[i] = state

        out["signal"] = sig
        # Causal scale-invariant [0, 1] strength active when in a trend state
        raw_mag = np.where(sig != 0, np.abs(np.where(np.isfinite(t_vals), t_vals, 0.0)), 0.0)
        out["signal_strength"] = normalize_signal_strength(
            pd.Series(raw_mag, index=out.index), window=self.medium_horizon
        )
        return out

    def generate_signals(
        self,
        ticker: Union[str, List[str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate TSMOM signals with warmup fetching and ATR trailing-stop risk management."""
        tickers_list = normalize_tickers(ticker)
        empty_index = pd.MultiIndex.from_tuples([], names=["ticker", "date"])
        if not tickers_list:
            return pd.DataFrame(index=empty_index)

        warmup_bars = self.long_horizon + 20
        try:
            data = self._fetch_prices_with_warmup(
                tickers_list,
                warmup_bars=warmup_bars,
                start_date=start_date,
                end_date=end_date,
                default_lookback=max(360, warmup_bars + 60),
                latest_only=latest_only,
            )
            if data.empty:
                return pd.DataFrame(index=empty_index)

            required = {"open", "high", "low", "close"}
            if not required.issubset(data.columns):
                logger.error("TSMomentumStrategy missing OHLC columns: %s", required - set(data.columns))
                return pd.DataFrame(index=empty_index)

            results: List[pd.DataFrame] = []
            keys: List[str] = []

            for tk, grp in data.groupby(level="ticker", sort=False):
                df_t = grp.droplevel("ticker")
                if len(df_t) < self.long_horizon + 5:
                    continue
                sig_df = self._compute_ticker_signals(df_t)
                if latest_only:
                    results.append(sig_df.iloc[[-1]])
                else:
                    rm_df = self.risk_manager.apply(sig_df, initial_position=initial_position)
                    results.append(rm_df)
                keys.append(str(tk))

            if not results:
                return pd.DataFrame(index=empty_index)

            combined = pd.concat(results, keys=keys, names=["ticker", "date"]).sort_index()
            return self._slice_to_requested_dates(
                combined, start_date=start_date, end_date=end_date, latest_only=latest_only
            )
        except DataRetrievalError as e:
            logger.error("Data retrieval error in TSMomentumStrategy for %s: %s", tickers_list, e)
            return pd.DataFrame(index=empty_index)
        except Exception as e:
            logger.error("Unexpected error in TSMomentumStrategy for %s: %s", tickers_list, e, exc_info=True)
            return pd.DataFrame(index=empty_index)
