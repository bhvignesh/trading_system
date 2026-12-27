# trading_system/src/strategies/advanced/pairs_trading_strat.py

"""Statistical-arbitrage Pairs Trading strategy with strictly causal two-leg accounting.

Fixes (``#34``, ``#30``):
  - Removes ``bfill()`` lookahead on rolling OLS ``hedge_ratio`` (warmup bars stay flat).
  - Removes full-sample lookahead checks (full-sample ``breaks_cusumolsresid``,
    ``walk_forward_test``, and full-sample ``volatility.median()``) from live/backtest
    signal generation; uses causal ``expanding().median()`` for adaptive thresholds.
  - Replaces exploding ``spread.pct_change()`` (which divides by ~0 near mean crossings)
    with notional-normalized spread changes ``spread.diff() / (|P1| + |h|*|P2|)``.
  - Computes true **two-leg** unit-capital paired returns
    ``pos_{t-1} * (r1_t - h_entry * r2_t) / (1 + |h_entry|)`` net of costs on both legs,
    emitting exact ``mtm_return``, ``position``, ``return``, ``cumulative_return``,
    ``exit_type``, and scale-invariant ``[0, 1]`` ``signal_strength``.
"""

from itertools import combinations
from time import perf_counter
from typing import Any, Dict, List, Optional, Tuple, Union

import numpy as np
import pandas as pd
import statsmodels.api as sm
from statsmodels.stats.diagnostic import breaks_cusumolsresid
from statsmodels.tsa.stattools import adfuller, coint
from statsmodels.tsa.vector_ar.vecm import coint_johansen

from src.data import PriceRepository
from src.database.config import DatabaseConfig
from src.strategies.base_strat import BaseStrategy, normalize_signal_strength
from src.strategies.risk_management import RiskManager


OUTPUT_COLUMNS = [
    "open",
    "high",
    "low",
    "close",
    "spread",
    "robust_z",
    "signal",
    "signal_strength",
    "position",
    "mtm_return",
    "return",
    "cumulative_return",
    "exit_type",
    "ticker1",
    "ticker2",
    "hedge_ratio",
]


class PairsTradingStrategy(BaseStrategy):
    """Pairs trading strategy with causal rolling hedge ratios and two-leg risk management."""

    SIGNAL_SEMANTICS = "state"

    def __init__(
        self,
        db_config: Optional[DatabaseConfig] = None,
        params: Optional[Dict[str, Any]] = None,
        *,
        price_repo: Optional[PriceRepository] = None,
    ):
        default_params = {
            "lookback_window": 60,
            "entry_threshold": 2.0,
            "exit_threshold": 0.5,
            "correlation_threshold": 0.7,
            "halflife_threshold": 30,
            "pvalue_threshold": 0.05,
            "min_data_points": 252,
            "use_johansen": False,
            "stop_loss_pct": 0.05,
            "take_profit_pct": 0.10,
            "trailing_stop_pct": 0.0,
            "slippage_pct": 0.001,
            "transaction_cost_pct": 0.001,
            "check_stationarity_on_warmup": False,
        }
        if params:
            default_params.update(params)
        super().__init__(db_config=db_config, params=default_params, price_repo=price_repo)
        if self.price_repo is None:
            raise ValueError("Either price_repo or db_config must be provided.")

        self.risk_manager = RiskManager(
            stop_loss_pct=self.params["stop_loss_pct"],
            take_profit_pct=self.params["take_profit_pct"],
            trailing_stop_pct=self.params["trailing_stop_pct"],
            slippage_pct=self.params["slippage_pct"],
            transaction_cost_pct=self.params["transaction_cost_pct"],
        )

    def find_cointegrated_pairs(
        self, price_data: pd.DataFrame, tickers: List[str]
    ) -> List[Tuple[str, str, float, float, float]]:
        """Identify cointegrated pairs using historical training price data."""
        t0 = perf_counter()
        cointegrated_pairs = []

        if isinstance(price_data.index, pd.MultiIndex):
            close_prices = price_data["close"].unstack(level=0)
        else:
            close_prices = price_data["close"]

        available_tickers = [t for t in tickers if t in close_prices.columns]
        if len(available_tickers) < len(tickers):
            missing = set(tickers) - set(available_tickers)
            self.logger.warning(f"Missing price data for tickers: {missing}")
        close_prices = close_prices[available_tickers].ffill()

        min_points = self.params["min_data_points"]
        if len(close_prices) < min_points:
            self.logger.warning(f"Insufficient data points: {len(close_prices)} < {min_points}")
            return []

        correlation_matrix = close_prices.corr()

        pairs_tested = 0
        for ticker1, ticker2 in combinations(available_tickers, 2):
            if correlation_matrix.loc[ticker1, ticker2] < self.params["correlation_threshold"]:
                continue
            pairs_tested += 1

            stock1 = close_prices[ticker1].dropna()
            stock2 = close_prices[ticker2].dropna()
            common_idx = stock1.index.intersection(stock2.index)
            if len(common_idx) < min_points:
                continue

            stock1 = stock1.loc[common_idx]
            stock2 = stock2.loc[common_idx]

            if self.params.get("use_johansen", False):
                combined = pd.concat([stock1, stock2], axis=1).dropna()
                if len(combined) < min_points:
                    continue
                johansen_result = coint_johansen(combined.values, det_order=0, k_ar_diff=1)
                critical_value = johansen_result.cvt[0, 1]
                if johansen_result.lr1[0] <= critical_value:
                    continue
                pvalue = 0.01
            else:
                result = coint(stock1, stock2)
                pvalue = float(result[1])
                if pvalue >= self.params["pvalue_threshold"]:
                    continue

            X = sm.add_constant(stock2)
            model = sm.OLS(stock1, X).fit()
            hedge_ratio = float(model.params.iloc[1])

            spread = stock1 - hedge_ratio * stock2
            half_life = self._calculate_half_life(spread)
            if 0 < half_life < self.params["halflife_threshold"]:
                cointegrated_pairs.append((ticker1, ticker2, hedge_ratio, pvalue, half_life))

        cointegrated_pairs.sort(key=lambda x: x[3])
        t1 = perf_counter()
        self.logger.info(
            f"Tested {pairs_tested} pairs, found {len(cointegrated_pairs)} cointegrated pairs in {t1 - t0:.2f}s"
        )
        return cointegrated_pairs

    def _calculate_half_life(self, spread: pd.Series) -> float:
        """Estimate Ornstein-Uhlenbeck mean-reversion half-life in trading days."""
        try:
            spread = spread.dropna()
            if len(spread) < 20:
                return float("inf")
            spread_lag = spread.shift(1)
            spread_ret = (spread - spread_lag).dropna()
            spread_lag = spread_lag.loc[spread_ret.index]
            model = sm.OLS(spread_ret, sm.add_constant(spread_lag)).fit()
            gamma = float(model.params.iloc[1])
            if gamma >= 0:
                return float("inf")
            return float(-np.log(2) / gamma)
        except Exception as e:
            self.logger.error(f"Error calculating half-life: {str(e)}")
            return float("inf")

    def _check_structural_break(self, spread: pd.Series) -> bool:
        """CUSUM-OLS structural break check on a finite training/warmup spread slice."""
        clean = spread.dropna()
        if len(clean) < 30:
            return False
        test_result = breaks_cusumolsresid(clean)
        if test_result[1] < 0.05:
            self.logger.warning("Structural break detected in spread")
            return True
        return False

    def walk_forward_test(self, spread: pd.Series) -> bool:
        """Split-sample ADF stationarity test (research helper; never called on test bars)."""
        clean = spread.dropna()
        if len(clean) < 40:
            return False
        train_size = int(len(clean) * 0.7)
        train, test = clean.iloc[:train_size], clean.iloc[train_size:]
        adf_train = adfuller(train)[1]
        adf_test = adfuller(test)[1]
        return bool((adf_train < 0.05) and (adf_test < 0.05))

    def _apply_two_leg_risk_management(
        self,
        close1: np.ndarray,
        close2: np.ndarray,
        hedge_ratios: np.ndarray,
        signals: np.ndarray,
        initial_position: int = 0,
    ) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Simulate exact unit-capital two-leg paired returns with stop/target/trailing rules.

        At entry with hedge ratio ``h``, unit capital is split across both legs:
            weight_1 = 1 / (1 + |h|),   weight_2 = -h / (1 + |h|)
        so gross leverage is exactly 1.0x and the bar-over-bar MTM return of a
        position ``pos in {-1, +1}`` is:
            ``pos * (r1 - h * r2) / (1 + |h|)``.
        Transaction costs and slippage are charged on full unit gross notional at
        entry and exit (covering both legs).
        """
        n = len(close1)
        positions = np.zeros(n, dtype=float)
        mtm_returns = np.zeros(n, dtype=float)
        realized_returns = np.zeros(n, dtype=float)
        exit_types = np.full(n, "none", dtype=object)

        stop_loss = self.params.get("stop_loss_pct")
        take_profit = self.params.get("take_profit_pct")
        trailing_stop = self.params.get("trailing_stop_pct")
        cost_rate = float(self.params.get("slippage_pct", 0.0)) + float(
            self.params.get("transaction_cost_pct", 0.0)
        )

        pos = int(np.sign(initial_position)) if initial_position != 0 else 0
        entry_h = float(hedge_ratios[0]) if (pos != 0 and np.isfinite(hedge_ratios[0])) else 0.0
        if pos != 0 and not np.isfinite(hedge_ratios[0]):
            pos = 0
        trade_cum = 0.0
        peak_cum = 0.0

        positions[0] = pos

        for i in range(1, n):
            p1_prev, p1_curr = close1[i - 1], close1[i]
            p2_prev, p2_curr = close2[i - 1], close2[i]
            sig = int(signals[i])
            h_curr = hedge_ratios[i]

            bar_mtm = 0.0
            exit_reason = "none"

            if pos != 0:
                if p1_prev > 0 and p2_prev > 0 and np.isfinite(p1_curr) and np.isfinite(p2_curr):
                    r1 = (p1_curr - p1_prev) / p1_prev
                    r2 = (p2_curr - p2_prev) / p2_prev
                    gross_scale = 1.0 + abs(entry_h)
                    pair_r = pos * (r1 - entry_h * r2) / gross_scale
                else:
                    pair_r = 0.0

                bar_mtm = pair_r
                trade_cum = (1.0 + trade_cum) * (1.0 + pair_r) - 1.0
                peak_cum = max(peak_cum, trade_cum)

                # Check exit conditions in strict priority order
                if stop_loss and stop_loss > 0 and trade_cum <= -float(stop_loss):
                    exit_reason = "stop_loss"
                elif take_profit and take_profit > 0 and trade_cum >= float(take_profit):
                    exit_reason = "take_profit"
                elif trailing_stop and trailing_stop > 0 and (
                    (1.0 + trade_cum) / (1.0 + peak_cum) - 1.0 <= -float(trailing_stop)
                ):
                    exit_reason = "trailing_stop"
                elif sig == 0:
                    exit_reason = "signal_exit"
                elif sig == -pos:
                    exit_reason = "reversal"

                if exit_reason != "none":
                    # Deduct exit execution costs on unit gross notional (both legs)
                    bar_mtm = (1.0 + bar_mtm) * (1.0 - cost_rate) - 1.0
                    realized_trade = (1.0 + trade_cum) * (1.0 - cost_rate) - 1.0
                    realized_returns[i] = realized_trade
                    exit_types[i] = exit_reason

                    if exit_reason == "reversal" and np.isfinite(h_curr):
                        # Immediately re-enter opposite spread position on close
                        pos = sig
                        entry_h = float(h_curr)
                        bar_mtm = (1.0 + bar_mtm) * (1.0 - cost_rate) - 1.0
                        trade_cum = -cost_rate
                        peak_cum = trade_cum
                    else:
                        pos = 0
                        entry_h = 0.0
                        trade_cum = 0.0
                        peak_cum = 0.0
            else:
                if sig != 0 and np.isfinite(h_curr):
                    pos = sig
                    entry_h = float(h_curr)
                    bar_mtm = -cost_rate
                    trade_cum = -cost_rate
                    peak_cum = trade_cum

            positions[i] = pos
            mtm_returns[i] = bar_mtm

        cum_returns = np.cumprod(1.0 + mtm_returns) - 1.0
        return positions, mtm_returns, realized_returns, cum_returns, exit_types

    def generate_pair_signals(
        self,
        ticker1: str,
        ticker2: str,
        price_data: pd.DataFrame,
        hedge_ratio: Optional[float] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate strictly causal two-leg signals and P&L for a specific pair."""
        t0 = perf_counter()

        if isinstance(price_data.index, pd.MultiIndex):
            if ticker1 not in price_data.index.get_level_values(0) or ticker2 not in price_data.index.get_level_values(0):
                return pd.DataFrame(columns=OUTPUT_COLUMNS)
            df1 = price_data.loc[ticker1].copy()
            df2 = price_data.loc[ticker2].copy()
            common_dates = df1.index.intersection(df2.index)
            df1 = df1.loc[common_dates]
            df2 = df2.loc[common_dates]
            merged_data = pd.DataFrame(
                {
                    f"{ticker1}_open": df1["open"],
                    f"{ticker1}_high": df1["high"],
                    f"{ticker1}_low": df1["low"],
                    f"{ticker1}_close": df1["close"],
                    f"{ticker2}_open": df2["open"],
                    f"{ticker2}_high": df2["high"],
                    f"{ticker2}_low": df2["low"],
                    f"{ticker2}_close": df2["close"],
                },
                index=common_dates,
            ).sort_index()
        else:
            merged_data = price_data.copy().sort_index()

        # Preserve pre-start warmup bars for rolling OLS/spread; only enforce upper end_date before indicators (#77)
        if end_date:
            merged_data = merged_data[merged_data.index <= pd.to_datetime(end_date)]

        lookback_window = int(self.params["lookback_window"])
        if merged_data.empty or len(merged_data) < lookback_window:
            self.logger.warning(f"Insufficient data for pair {ticker1}-{ticker2}")
            return pd.DataFrame(columns=OUTPUT_COLUMNS)

        p1 = merged_data[f"{ticker1}_close"].astype(float)
        p2 = merged_data[f"{ticker2}_close"].astype(float)

        # Strictly causal rolling OLS hedge ratio (NO bfill() lookahead!)
        if hedge_ratio is not None and np.isfinite(hedge_ratio):
            merged_data["hedge_ratio"] = float(hedge_ratio)
        else:
            roll_var = p2.rolling(window=lookback_window, min_periods=lookback_window).var()
            roll_cov = p1.rolling(window=lookback_window, min_periods=lookback_window).cov(p2)
            merged_data["hedge_ratio"] = roll_cov / roll_var.replace(0.0, np.nan)

        # Spread using causal hedge ratio (NaN during initial warmup)
        merged_data["spread"] = p1 - merged_data["hedge_ratio"] * p2

        # Optional warmup-only stationarity gate (never inspects post-warmup test bars)
        if self.params.get("check_stationarity_on_warmup", False):
            warmup_slice = merged_data["spread"].dropna().iloc[: max(lookback_window, 40)]
            if len(warmup_slice) >= 30 and self._check_structural_break(warmup_slice):
                return pd.DataFrame(columns=OUTPUT_COLUMNS)

        # Robust rolling median + MAD z-score (strictly causal)
        spread_med = merged_data["spread"].rolling(
            window=lookback_window, min_periods=lookback_window
        ).median()
        mad = (
            (merged_data["spread"] - spread_med)
            .abs()
            .rolling(window=lookback_window, min_periods=lookback_window)
            .median()
        )
        merged_data["robust_z"] = (
            0.6745 * (merged_data["spread"] - spread_med) / mad.replace(0.0, np.nan)
        )

        # Notional-normalized spread returns (NEVER divides by zero-crossing spread!)
        gross_notional = p1.abs() + merged_data["hedge_ratio"].abs() * p2.abs()
        spread_ret = merged_data["spread"].diff() / gross_notional.shift(1).replace(0.0, np.nan)
        volatility = spread_ret.rolling(window=21, min_periods=10).std()
        # Strictly causal expanding median (NO full-sample future median!)
        causal_vol_med = volatility.expanding(min_periods=10).median().replace(0.0, np.nan)
        vol_ratio = (volatility / causal_vol_med).clip(lower=0.5, upper=2.0).fillna(1.0)
        dynamic_entry = float(self.params["entry_threshold"]) * vol_ratio

        # Causal state machine for spread signal: +1 long spread, -1 short spread, 0 flat
        z_vals = merged_data["robust_z"].to_numpy(dtype=float)
        dyn_vals = dynamic_entry.to_numpy(dtype=float)
        exit_thresh = float(self.params["exit_threshold"])
        raw_signals = np.zeros(len(merged_data), dtype=int)
        state = 0
        for i in range(len(merged_data)):
            z = z_vals[i]
            ent = dyn_vals[i]
            if not np.isfinite(z) or not np.isfinite(ent):
                state = 0
            elif state == 0:
                if z < -ent:
                    state = 1
                elif z > ent:
                    state = -1
            elif state == 1:
                if z > ent:
                    state = -1
                elif z >= -exit_thresh:
                    state = 0
            elif state == -1:
                if z < -ent:
                    state = 1
                elif z <= exit_thresh:
                    state = 0
            raw_signals[i] = state
        merged_data["signal"] = raw_signals

        # Scale-invariant [0, 1] signal strength
        merged_data["signal_strength"] = normalize_signal_strength(
            merged_data["robust_z"].fillna(0.0), window=lookback_window
        )

        # Exact two-leg paired risk management & returns
        pos_arr, mtm_arr, real_arr, cum_arr, exit_arr = self._apply_two_leg_risk_management(
            close1=p1.to_numpy(dtype=float),
            close2=p2.to_numpy(dtype=float),
            hedge_ratios=merged_data["hedge_ratio"].to_numpy(dtype=float),
            signals=raw_signals,
            initial_position=initial_position,
        )

        result = pd.DataFrame(
            {
                "open": merged_data[f"{ticker1}_open"],
                "high": merged_data[f"{ticker1}_high"],
                "low": merged_data[f"{ticker1}_low"],
                "close": merged_data[f"{ticker1}_close"],
                "spread": merged_data["spread"],
                "robust_z": merged_data["robust_z"],
                "signal": merged_data["signal"],
                "signal_strength": merged_data["signal_strength"],
                "position": pos_arr,
                "mtm_return": mtm_arr,
                "return": real_arr,
                "cumulative_return": cum_arr,
                "exit_type": exit_arr,
                "ticker1": ticker1,
                "ticker2": ticker2,
                "hedge_ratio": merged_data["hedge_ratio"],
            },
            index=merged_data.index,
        )

        if start_date:
            result = result[result.index >= pd.to_datetime(start_date)]
        if end_date:
            result = result[result.index <= pd.to_datetime(end_date)]
        if latest_only and not result.empty:
            result = result.iloc[-1:].copy()

        t1 = perf_counter()
        self.logger.debug(f"Generated pair signals in {t1 - t0:.2f}s")
        return result

    def generate_signals(
        self,
        ticker: Union[str, List[str], Tuple[str, str]],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        initial_position: int = 0,
        latest_only: bool = False,
    ) -> pd.DataFrame:
        """Generate causal two-leg signals for a pair tuple or candidate ticker universe."""
        tickers = ticker
        t0 = perf_counter()
        warmup_bars = max(int(self.params["lookback_window"]) * 2, int(self.params["min_data_points"]))
        selection_cutoff: Optional[pd.Timestamp] = None
        if isinstance(tickers, tuple) and len(tickers) == 2:
            ticker1, ticker2 = tickers
            pairs_to_process = [(ticker1, ticker2, None)]
            search_for_pairs = False
        elif isinstance(tickers, list) and len(tickers) >= 2:
            self.logger.info(f"Finding cointegrated pairs among {len(tickers)} tickers")
            price_data = self._fetch_prices_with_warmup(
                tickers,
                warmup_bars=warmup_bars,
                start_date=start_date,
                end_date=end_date,
                default_lookback=max(warmup_bars * 2, 252),
                latest_only=latest_only and not (start_date or end_date),
            )
            if price_data.empty:
                return pd.DataFrame(columns=OUTPUT_COLUMNS)

            # Causal pair discovery (#61): fit cointegration strictly on prior pre-start
            # history (or initial training prefix) rather than full-sample future bars!
            if isinstance(price_data.index, pd.MultiIndex):
                date_vals = pd.to_datetime(price_data.index.get_level_values("date"))
            else:
                date_vals = pd.to_datetime(price_data.index)

            selection_data = price_data
            if start_date:
                pre_start = price_data.loc[date_vals < pd.Timestamp(start_date)]
                unique_pre_dates = (
                    pre_start.index.get_level_values("date").nunique()
                    if isinstance(pre_start.index, pd.MultiIndex)
                    else pre_start.index.nunique()
                )
                if unique_pre_dates >= int(self.params["min_data_points"]):
                    selection_data = pre_start
                else:
                    # Fall back to strictly causal initial min_data_points prefix
                    sorted_dates = sorted(date_vals.unique())
                    cut_idx = min(len(sorted_dates), max(int(self.params["min_data_points"]), len(sorted_dates) // 2))
                    if cut_idx <= 0 or cut_idx >= len(sorted_dates):
                        self.logger.warning(
                            "Insufficient post-selection data for causal pair signals"
                        )
                        return pd.DataFrame(columns=OUTPUT_COLUMNS)
                    selection_cutoff = pd.Timestamp(sorted_dates[cut_idx - 1])
                    selection_data = price_data.loc[date_vals <= selection_cutoff]
            else:
                sorted_dates = sorted(date_vals.unique())
                cut_idx = min(len(sorted_dates), max(int(self.params["min_data_points"]), len(sorted_dates) // 2))
                if cut_idx <= 0 or cut_idx >= len(sorted_dates):
                    self.logger.warning(
                        "Insufficient post-selection data for causal pair signals"
                    )
                    return pd.DataFrame(columns=OUTPUT_COLUMNS)
                selection_cutoff = pd.Timestamp(sorted_dates[cut_idx - 1])
                selection_data = price_data.loc[date_vals <= selection_cutoff]

            cointegrated_pairs = self.find_cointegrated_pairs(selection_data, tickers)
            if not cointegrated_pairs:
                self.logger.warning("No cointegrated pairs found")
                return pd.DataFrame(columns=OUTPUT_COLUMNS)
            # Do not pass full-sample static hedge ratio into signal gen (use causal rolling OLS)
            pairs_to_process = [(pair[0], pair[1], None) for pair in cointegrated_pairs[:1]]
            search_for_pairs = True
        elif isinstance(tickers, str):
            raise ValueError("Pairs trading requires at least two tickers")
        else:
            raise ValueError("Invalid ticker format")

        result_dfs = []
        for ticker1, ticker2, hr in pairs_to_process:
            self.logger.info(f"Processing pair: {ticker1} - {ticker2}")
            if search_for_pairs:
                price_data_pair = price_data
            else:
                price_data_pair = self._fetch_prices_with_warmup(
                    [ticker1, ticker2],
                    warmup_bars=warmup_bars,
                    start_date=start_date,
                    end_date=end_date,
                    default_lookback=max(warmup_bars * 2, 252),
                    latest_only=latest_only and not (start_date or end_date),
                )
            pair_result = self.generate_pair_signals(
                ticker1=ticker1,
                ticker2=ticker2,
                price_data=price_data_pair,
                hedge_ratio=hr,
                start_date=start_date,
                end_date=end_date,
                initial_position=initial_position,
                latest_only=latest_only,
            )
            if not pair_result.empty:
                pair_result = self._slice_to_requested_dates(
                    pair_result, start_date=start_date, end_date=end_date, latest_only=latest_only
                )
                if selection_cutoff is not None and not pair_result.empty:
                    if isinstance(pair_result.index, pd.MultiIndex):
                        result_dates = pd.to_datetime(
                            pair_result.index.get_level_values(-1)
                        )
                    else:
                        result_dates = pd.to_datetime(pair_result.index)
                    pair_result = pair_result.loc[result_dates > selection_cutoff]
                if not pair_result.empty:
                    result_dfs.append(pair_result)

        if not result_dfs:
            self.logger.warning("No valid results generated")
            return pd.DataFrame(columns=OUTPUT_COLUMNS)

        final_result = pd.concat(result_dfs) if len(result_dfs) > 1 else result_dfs[0]
        t1 = perf_counter()
        self.logger.info(f"Signal generation completed in {t1 - t0:.2f}s")
        return final_result
