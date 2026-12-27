# trading_system/src/pipelines/daily_signals.py

"""Daily EOD signal generation & fund allocation pipeline (Phases 3 & 4).

Workflow:
    1. Optionally run fast incremental price update (with auto split-healing).
    2. Load universe tickers + sector / market-cap metadata from ``universe_membership``
       (falling back to ``daily_prices`` if universe table is empty).
    3. Apply optional 60-day median daily traded value liquidity filter.
    4. Resolve hierarchical optimal parameters from ``strategy_params`` per ticker,
       batching tickers that share identical parameters into one vectorized call.
    5. Persist latest signals to SQLite ``signals`` table via idempotent upsert.
    6. Optionally run ``SignalStrengthAllocator`` using validated strategy weights
       and 20-day realized volatility to output an actionable BUY/SELL table.

Usage examples:
    uv run python -m src.pipelines.daily_signals --strategies sma_crossover rsi --allocate --capital 1000000
    uv run python -m src.pipelines.daily_signals --update-prices --all-active --allocate --output-csv daily_orders.csv
"""

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from sqlalchemy import text

from src.allocator import AllocationConfig, SignalStrengthAllocator
from src.collectors.price_collector import PriceCollector
from src.collectors.universe_collector import UniverseCollector
from src.config.logging_config import configure_logging
from src.data import (
    FundamentalsRepository,
    PipelineRunTracker,
    PriceRepository,
    QueryExecutor,
    SignalRepository,
    StrategyParamsRepository,
    TTLCache,
)
from src.data._sql_utils import normalize_tickers
from src.data.price_repository import DEFAULT_PRICE_COLUMNS
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors import CrossSectionalFactorEngine, RegimeConfig, compute_market_regime
from src.optimizer.strategy_factory import instantiate_strategy
from src.pipelines.optimize import (
    FAST_STRATEGY_REGISTRY,
    _get_current_code_sha,
    resolve_scope_tickers,
)

logger = logging.getLogger(__name__)

# Validated 6-factor orthogonal cross-sectional suite (2016-2025-06 net-of-15bps-cost
# Sharpe 2.34, Calmar 2.46, Max DD -13.9%, +12.7%/yr CAPM alpha vs India 6.5% Rf, t_HAC=4.07)
PRODUCTION_FACTORS: Tuple[str, ...] = (
    "residual_momentum",
    "low_volatility_bab",
    "overnight_drift",
    "upside_downside_vol",
    "amihud_liquidity_trend",
    "peer_industry_momentum",
)


class _PrefetchedPricePanel:
    """Read-only slicing view over one prefetched multi-ticker price panel (#84)."""

    def __init__(
        self,
        panel: pd.DataFrame,
        fallback_repo: PriceRepository,
        *,
        start_date: str,
        end_date: str,
        prefetched_tickers: Optional[List[str]] = None,
        data_source: str = "yfinance",
    ) -> None:
        self._panel = panel
        self._fallback_repo = fallback_repo
        self._start_date = pd.Timestamp(start_date)
        self._end_date = pd.Timestamp(end_date)
        self._data_source = data_source
        if prefetched_tickers is not None:
            self._tickers = {str(tk) for tk in prefetched_tickers}
        elif isinstance(panel.index, pd.MultiIndex) and not panel.empty:
            ticker_level = "ticker" if "ticker" in panel.index.names else 0
            self._tickers = {str(tk) for tk in panel.index.get_level_values(ticker_level).unique()}
        else:
            self._tickers = set()

    def _fallback_get(
        self,
        tickers: Any,
        lookback: Optional[int],
        data_source: str,
        from_date: Optional[str],
        to_date: Optional[str],
        columns: Optional[List[str]],
    ) -> pd.DataFrame:
        return self._fallback_repo.get_historical_prices(
            tickers,
            lookback=lookback,
            data_source=data_source,
            from_date=from_date,
            to_date=to_date,
            columns=columns,
        )

    def get_historical_prices(
        self,
        tickers: Any,
        lookback: Optional[int] = None,
        data_source: str = "yfinance",
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
        columns: Optional[List[str]] = None,
    ) -> pd.DataFrame:
        """Slice the in-memory panel, delegating outside bounds/sources to SQLite."""
        if (
            self._panel.empty
            or data_source != self._data_source
            or not isinstance(self._panel.index, pd.MultiIndex)
        ):
            return self._fallback_get(
                tickers, lookback, data_source, from_date, to_date, columns
            )
        if from_date is not None and pd.Timestamp(from_date) < self._start_date:
            return self._fallback_get(
                tickers, lookback, data_source, from_date, to_date, columns
            )
        if to_date is not None and pd.Timestamp(to_date) > self._end_date:
            return self._fallback_get(
                tickers, lookback, data_source, from_date, to_date, columns
            )

        is_multi, ticker_list = normalize_tickers(tickers)
        if not ticker_list:
            return pd.DataFrame()
        if any(tk not in self._tickers for tk in ticker_list):
            return self._fallback_get(
                tickers, lookback, data_source, from_date, to_date, columns
            )

        ticker_level = "ticker" if "ticker" in self._panel.index.names else 0
        date_level = "date" if "date" in self._panel.index.names else 1
        df = self._panel[
            self._panel.index.get_level_values(ticker_level).isin(ticker_list)
        ]
        if df.empty:
            return pd.DataFrame()
        date_values = pd.to_datetime(df.index.get_level_values(date_level))

        mask = np.ones(len(df), dtype=bool)
        if from_date is not None:
            mask &= np.asarray(date_values >= pd.Timestamp(from_date))
        if to_date is not None:
            mask &= np.asarray(date_values <= pd.Timestamp(to_date))
        df = df.loc[mask]
        if df.empty:
            return df.copy()
        df = df.sort_index()

        if not is_multi and isinstance(df.index, pd.MultiIndex):
            ticker_level = "ticker" if "ticker" in df.index.names else 0
            if ticker_list[0] not in df.index.get_level_values(ticker_level):
                return pd.DataFrame()
            df = df.xs(ticker_list[0], level=ticker_level)

        if lookback is not None and int(lookback) > 0:
            if isinstance(df.index, pd.MultiIndex):
                ticker_level = "ticker" if "ticker" in df.index.names else 0
                df = df.groupby(level=ticker_level, group_keys=False).tail(
                    int(lookback)
                )
            else:
                df = df.tail(int(lookback))

        requested_cols = (
            list(columns) if columns is not None else list(DEFAULT_PRICE_COLUMNS)
        )
        keep_cols = [
            col
            for col in requested_cols
            if col not in ("ticker", "date") and col in df.columns
        ]
        if keep_cols:
            df = df[keep_cols]
        else:
            df = df[[]]
        return df.copy()


def filter_liquid_tickers(
    price_repo: PriceRepository,
    tickers: List[str],
    min_median_turnover: float = 0.0,
    lookback_days: int = 60,
) -> List[str]:
    """Keep tickers whose trailing median daily traded value (close * volume) meets threshold."""
    if not tickers or min_median_turnover <= 0:
        return list(tickers)

    prices = price_repo.get_historical_prices(tickers, lookback=lookback_days)
    if prices.empty or "close" not in prices.columns or "volume" not in prices.columns:
        return []

    df = prices.reset_index()
    if "ticker" not in df.columns and len(tickers) == 1:
        df["ticker"] = tickers[0]
    df["turnover"] = df["close"] * df["volume"]
    medians = (
        df.sort_values(["ticker", "date"])
        .groupby("ticker")["turnover"]
        .apply(lambda s: s.tail(lookback_days).median())
    )
    liquid = [t for t in tickers if float(medians.get(t, 0.0)) >= min_median_turnover]
    logger.info(
        f"Liquidity filter (>= {min_median_turnover:,.0f}): kept {len(liquid)}/{len(tickers)} tickers"
    )
    return liquid


def compute_trailing_volatility_and_close(
    price_repo: PriceRepository,
    tickers: List[str],
    vol_window: int = 20,
    annualization_factor: int = 252,
) -> Tuple[Dict[str, float], Dict[str, float]]:
    """Compute trailing annualized volatility and latest closing price per ticker."""
    if not tickers:
        return {}, {}

    prices = price_repo.get_historical_prices(tickers, lookback=vol_window + 5)
    if prices.empty or "close" not in prices.columns:
        return {}, {}

    vols: Dict[str, float] = {}
    closes: Dict[str, float] = {}

    if isinstance(prices.index, pd.MultiIndex):
        for tk, grp in prices.groupby(level=0):
            s = grp["close"].dropna()
            if s.empty:
                continue
            closes[str(tk)] = float(s.iloc[-1])
            rets = s.pct_change().dropna().tail(vol_window)
            if len(rets) >= 5:
                vol = float(rets.std() * np.sqrt(annualization_factor))
                if np.isfinite(vol) and vol > 0:
                    vols[str(tk)] = vol
    else:
        s = prices["close"].dropna()
        if not s.empty and len(tickers) == 1:
            closes[tickers[0]] = float(s.iloc[-1])
            rets = s.pct_change().dropna().tail(vol_window)
            if len(rets) >= 5:
                vol = float(rets.std() * np.sqrt(annualization_factor))
                if np.isfinite(vol) and vol > 0:
                    vols[tickers[0]] = vol

    return vols, closes


def _load_ticker_metadata(
    db_engine,
    tickers: List[str],
    *,
    strict_metadata: bool = True,
) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Map tickers to (market_cap_tier, sector/industry) from latest universe_membership."""
    tiers: Dict[str, str] = {}
    sectors: Dict[str, str] = {}
    try:
        uc = UniverseCollector(db_engine)
        uni = uc.get_latest_universe()
    except Exception as exc:
        if strict_metadata:
            raise
        logger.warning(f"Failed to load universe_membership metadata (caps/sectors may be empty): {exc}")
        return tiers, sectors

    if uni.empty:
        return tiers, sectors

    by_ticker = uni.set_index("ticker")
    by_base = uni.drop_duplicates(subset=["symbol"]).set_index("symbol")

    for tk in tickers:
        row = None
        if tk in by_ticker.index:
            row = by_ticker.loc[tk]
        else:
            base = tk.rsplit(".", 1)[0]
            if base in by_base.index:
                row = by_base.loc[base]
        if row is not None:
            if isinstance(row, pd.DataFrame):
                row = row.iloc[0]
            if pd.notna(row.get("market_cap_tier")):
                tiers[tk] = str(row["market_cap_tier"])
            if pd.notna(row.get("industry")):
                sectors[tk] = str(row["industry"])
    return tiers, sectors


def _extract_latest_rows(
    raw_df: pd.DataFrame,
    strategy_name: str,
    *,
    max_signal_age_days: Optional[int] = 7,
    reference_date: Optional[pd.Timestamp] = None,
) -> pd.DataFrame:
    """Extract the most recent signal row per ticker, rejecting stale/delisted signals (#22)."""
    if raw_df is None or raw_df.empty:
        return pd.DataFrame()

    df = raw_df.reset_index()
    if "ticker" not in df.columns or "date" not in df.columns or "signal" not in df.columns:
        return pd.DataFrame()

    df["date"] = pd.to_datetime(df["date"])
    latest = df.sort_values(["ticker", "date"]).groupby("ticker", as_index=False).tail(1)

    # Freshness gate: drop weeks-old stale or delisted ticker signals before allocation
    if max_signal_age_days is not None and max_signal_age_days >= 0 and not latest.empty:
        ref_dt = (
            pd.Timestamp(reference_date)
            if reference_date is not None
            else pd.Timestamp(latest["date"].max())
        )
        cutoff = ref_dt - pd.Timedelta(days=int(max_signal_age_days))
        stale_mask = latest["date"] < cutoff
        if stale_mask.any():
            n_stale = int(stale_mask.sum())
            oldest = latest.loc[stale_mask, "date"].min()
            logger.warning(
                f"Dropping {n_stale} stale signal row(s) for {strategy_name} "
                f"(older than {cutoff.date()}, oldest={pd.Timestamp(oldest).date()})"
            )
            latest = latest.loc[~stale_mask].copy()
        if latest.empty:
            return pd.DataFrame()

    if "signal_strength" not in latest.columns:
        if "strength" in latest.columns:
            latest["signal_strength"] = pd.to_numeric(latest["strength"], errors="coerce").abs().clip(0.0, 1.0).fillna(0.0)
        else:
            latest["signal_strength"] = latest["signal"].abs().astype(float)
    if "target_position" in latest.columns:
        latest["position"] = latest["target_position"]
    elif "position" not in latest.columns:
        latest["position"] = latest["signal"]

    cols = ["ticker", "date", "signal", "signal_strength", "position"]
    if "close" in latest.columns:
        cols.append("close")
    out = latest[cols].copy()
    out["strategy_name"] = strategy_name
    return out


def load_holdings_state(
    db_engine: Any,
    holdings_csv: Optional[Path] = None,
) -> Dict[str, float]:
    """Load current portfolio ticker weights from CSV or SQLite ``portfolio_holdings`` (#82)."""
    if holdings_csv is not None and Path(holdings_csv).exists():
        df_h = pd.read_csv(holdings_csv)
        w_col = "target_weight" if "target_weight" in df_h.columns else (
            "weight" if "weight" in df_h.columns else None
        )
        if "ticker" in df_h.columns and w_col is not None:
            return {
                str(r["ticker"]): float(r[w_col])
                for _, r in df_h.iterrows()
                if pd.notna(r["ticker"]) and pd.notna(r[w_col]) and abs(float(r[w_col])) > 1e-9
            }

    try:
        with db_engine.connect() as conn:
            rows = conn.execute(
                text("SELECT ticker, weight FROM portfolio_holdings WHERE ABS(weight) > 1e-9")
            ).fetchall()
            return {str(r[0]): float(r[1]) for r in rows}
    except Exception:
        return {}


def save_holdings_state(db_engine: Any, orders_df: pd.DataFrame) -> None:
    """Persist target portfolio weights into SQLite ``portfolio_holdings`` for next-day diffs (#82)."""
    create_sql = text("""
        CREATE TABLE IF NOT EXISTS portfolio_holdings (
            ticker VARCHAR(30) PRIMARY KEY,
            weight FLOAT NOT NULL,
            updated_at DATETIME NOT NULL
        )
    """)
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with db_engine.begin() as conn:
        conn.execute(create_sql)
        conn.execute(text("DELETE FROM portfolio_holdings"))
        if orders_df is not None and not orders_df.empty and "target_weight" in orders_df.columns:
            rows = [
                {"ticker": str(r["ticker"]), "weight": float(r["target_weight"]), "updated_at": now_str}
                for _, r in orders_df.iterrows()
                if abs(float(r["target_weight"])) > 1e-9
            ]
            if rows:
                conn.execute(
                    text(
                        "INSERT INTO portfolio_holdings (ticker, weight, updated_at) "
                        "VALUES (:ticker, :weight, :updated_at)"
                    ),
                    rows,
                )


def compute_latest_market_regime(
    price_repo: PriceRepository,
    tickers: List[str],
    lookback_days: int = 260,
) -> Dict[str, Any]:
    """Compute today's observable market regime and gross exposure multiplier.

    Fails closed to ``UNKNOWN_CAUTIOUS`` (``0.50`` exposure) when market prices are
    missing or unavailable rather than failing open to ``BULL_CALM`` (``1.0``) (#85).
    """
    cautious_default = {
        "date": None,
        "regime": "UNKNOWN_CAUTIOUS",
        "exposure_multiplier": 0.50,
        "breadth_50dma": np.nan,
        "breadth_200dma": np.nan,
        "vol_ratio": 1.0,
        "dispersion_20d": np.nan,
    }
    if not tickers:
        logger.warning("No tickers provided for market regime calculation; failing closed to 50% cap.")
        return cautious_default

    prices = price_repo.get_historical_prices(tickers, lookback=lookback_days)
    if prices.empty or "close" not in prices.columns:
        logger.warning("Price history unavailable for market regime calculation; failing closed to 50% cap.")
        return cautious_default

    pivoted = CrossSectionalFactorEngine._pivot_ohlcv(prices)
    close_wide = pivoted.get("close")
    if close_wide is None or close_wide.empty:
        logger.warning("Wide close matrix empty for market regime calculation; failing closed to 50% cap.")
        return cautious_default

    reg_df = compute_market_regime(close_wide, RegimeConfig())
    if reg_df.empty:
        return cautious_default
    last = reg_df.iloc[-1]
    return {
        "date": str(pd.Timestamp(reg_df.index[-1]).date()),
        "regime": str(last["regime"]),
        "exposure_multiplier": float(last["exposure_multiplier"]),
        "breadth_50dma": float(last["breadth_50dma"]) if pd.notna(last["breadth_50dma"]) else np.nan,
        "breadth_200dma": float(last["breadth_200dma"]) if pd.notna(last["breadth_200dma"]) else np.nan,
        "vol_ratio": float(last["vol_ratio"]) if pd.notna(last["vol_ratio"]) else 1.0,
        "dispersion_20d": float(last["dispersion_20d"]) if pd.notna(last["dispersion_20d"]) else np.nan,
    }


def generate_daily_signals(
    *,
    db_config: DatabaseConfig,
    strategy_names: List[str],
    tickers: List[str],
    lookback_days: int = 400,
    min_median_turnover: float = 0.0,
    persist_signals: bool = True,
    include_factors: bool = False,
    factor_names: Optional[List[str]] = None,
    factor_weight: float = 3.0,
    max_signal_age_days: int = 7,
    engine: Optional[Any] = None,
    cache: Optional[TTLCache] = None,
    strict_metadata: bool = True,
) -> Tuple[pd.DataFrame, Dict[str, float], Dict[str, str], Dict[str, float]]:
    """Run strategies with resolved optimal params and persist latest signals to SQLite.

    Returns:
        (signals_df, strategy_quality_weights, sectors_map, closes_map)
    """
    owns_engine = engine is None
    db_engine = engine if engine is not None else create_db_engine(db_config)
    try:
        with PipelineRunTracker(
            db_engine,
            "daily_signals",
            code_sha=_get_current_code_sha(),
        ) as run_tracker:
            shared_cache = cache if cache is not None else TTLCache(ttl_seconds=3600)
            executor = QueryExecutor(db_engine)
            price_repo = PriceRepository(executor, cache=shared_cache)
            fundamentals_repo = FundamentalsRepository(executor, cache=shared_cache)
            signal_repo = SignalRepository(executor)
            params_repo = StrategyParamsRepository(db_engine)

            liquid_tickers = filter_liquid_tickers(
                price_repo, tickers, min_median_turnover=min_median_turnover
            )
            if not liquid_tickers:
                run_tracker.summary["reason"] = "no_liquid_tickers"
                return pd.DataFrame(), {}, {}, {}

            now = datetime.now(timezone.utc)
            from_date = (now - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
            to_date = now.strftime("%Y-%m-%d")
            factor_lookback = max(lookback_days, 420)
            factor_from = (now - timedelta(days=factor_lookback)).strftime("%Y-%m-%d")

            tiers_map, sectors_map = _load_ticker_metadata(
                db_engine, liquid_tickers, strict_metadata=strict_metadata
            )

            # Determine the freshest market date available across liquid tickers for staleness gating
            latest_market_date: Optional[pd.Timestamp] = None
            try:
                with db_engine.connect() as conn:
                    max_dt_raw = conn.execute(
                        text("SELECT MAX(date) FROM daily_prices WHERE data_source = 'yfinance'")
                    ).scalar()
                    if max_dt_raw is not None:
                        latest_market_date = pd.to_datetime(max_dt_raw)
            except Exception:
                latest_market_date = None
            if latest_market_date is not None:
                run_tracker.set_data_as_of(str(latest_market_date.date()))

            if (
                latest_market_date is not None
                and max_signal_age_days is not None
                and max_signal_age_days >= 0
            ):
                db_age_days = int((pd.Timestamp(now.date()) - latest_market_date.normalize()).days)
                if db_age_days > int(max_signal_age_days):
                    logger.warning(
                        f"Price database appears stale: MAX(daily_prices.date) is "
                        f"{latest_market_date.date()} ({db_age_days} days behind today "
                        f"{now.date()}, threshold={max_signal_age_days}d). "
                        f"Run with --update-prices before acting on live orders."
                    )

            # Prefetch ONE maximal price panel and expose it through a read-only
            # slicing view so all strategies/factors avoid redundant SQLite scans (#84).
            max_warmup_days = max(730, int(lookback_days))
            panel_start = (
                min(pd.Timestamp(from_date), pd.Timestamp(factor_from))
                - pd.Timedelta(days=max_warmup_days)
            ).strftime("%Y-%m-%d")
            panel_prices = price_repo.get_historical_prices(
                liquid_tickers, from_date=panel_start, to_date=to_date
            )
            if not panel_prices.empty:
                strategy_price_repo: Any = _PrefetchedPricePanel(
                    panel_prices,
                    price_repo,
                    start_date=panel_start,
                    end_date=to_date,
                    prefetched_tickers=liquid_tickers,
                )
            else:
                strategy_price_repo = price_repo

            # Pull validated quality weights per strategy from strategy_params (fallback 0.0; #57)
            # Prefer benchmark-excess composite; only legacy DBs with no populated excess column
            # fall back to raw val_score. Once the column is populated, missing/non-positive rows
            # contribute weight 0.0 (fail closed).
            active_params_df = params_repo.list_active_params()
            params_lookup = StrategyParamsRepository.build_lookup_index(active_params_df)
            legacy_val_only = (
                active_params_df.empty
                or "val_excess_composite" not in active_params_df.columns
                or bool(active_params_df["val_excess_composite"].isna().all())
            )
            if legacy_val_only and not active_params_df.empty:
                logger.warning(
                    "strategy_params has no populated val_excess_composite values; "
                    "falling back to legacy val_score weights (#57)."
                )
            strategy_weights: Dict[str, float] = {}
            for s_name in strategy_names:
                sub = (
                    active_params_df[active_params_df["strategy_name"] == s_name]
                    if not active_params_df.empty
                    else pd.DataFrame()
                )
                if not sub.empty:
                    if legacy_val_only:
                        vals = pd.to_numeric(
                            sub["val_score"] if "val_score" in sub.columns else pd.Series(dtype=float),
                            errors="coerce",
                        ).dropna()
                        strategy_weights[s_name] = (
                            max(0.0, float(vals.mean())) if not vals.empty else 0.0
                        )
                    else:
                        vals = pd.to_numeric(
                            sub["val_excess_composite"], errors="coerce"
                        ).fillna(0.0).clip(lower=0.0)
                        strategy_weights[s_name] = (
                            float(vals.mean()) if len(vals) else 0.0
                        )
                else:
                    strategy_weights[s_name] = 0.0

            all_frames: List[pd.DataFrame] = []
            closes_map: Dict[str, float] = {}

            for s_name in strategy_names:
                if s_name not in FAST_STRATEGY_REGISTRY:
                    logger.warning(f"Unknown strategy '{s_name}'; skipping")
                    continue

                cls, _ = FAST_STRATEGY_REGISTRY[s_name].load()

                # Group tickers that resolve to identical parameter dicts -> 1 batch call per group
                # Uses O(1) in-memory lookup index instead of N+1 SQLite queries (#84).
                param_groups: Dict[str, Tuple[Dict[str, Any], List[str]]] = {}
                ticker_val_weights: Dict[str, float] = {}
                for tk in liquid_tickers:
                    rec = StrategyParamsRepository.resolve_from_index(
                        params_lookup,
                        s_name,
                        ticker=tk,
                        market_cap_tier=tiers_map.get(tk),
                        sector=sectors_map.get(tk),
                    )
                    resolved = rec["params"] if rec else {}
                    if rec is not None:
                        if legacy_val_only:
                            raw_val = rec.get("val_score")
                            if raw_val is None:
                                raw_val = strategy_weights.get(s_name, 0.0)
                        else:
                            raw_val = rec.get("val_excess_composite")
                            if raw_val is None:
                                raw_val = 0.0
                    else:
                        raw_val = (
                            strategy_weights.get(s_name, 0.0)
                            if legacy_val_only
                            else 0.0
                        )
                    try:
                        ticker_val_weights[tk] = (
                            max(0.0, float(raw_val)) if pd.notna(raw_val) else 0.0
                        )
                    except (TypeError, ValueError):
                        ticker_val_weights[tk] = 0.0
                    key = json.dumps(resolved, sort_keys=True, default=str)
                    if key not in param_groups:
                        param_groups[key] = (resolved, [])
                    param_groups[key][1].append(tk)

                strat_frames: List[pd.DataFrame] = []
                for param_dict, group_tickers in param_groups.values():
                    try:
                        strat = instantiate_strategy(
                            cls,
                            param_dict,
                            db_config=db_config,
                            price_repo=strategy_price_repo,
                            fundamentals_repo=fundamentals_repo,
                            signal_repo=signal_repo,
                        )
                        raw = strat.generate_signals(
                            ticker=group_tickers,
                            start_date=from_date,
                            end_date=to_date,
                            latest_only=False,
                        )
                        latest = _extract_latest_rows(
                            raw,
                            s_name,
                            max_signal_age_days=max_signal_age_days,
                            reference_date=latest_market_date,
                        )
                        if not latest.empty:
                            latest["strategy_weight"] = (
                                latest["ticker"].map(ticker_val_weights).fillna(0.0)
                            )
                            strat_frames.append(latest)
                            if "close" in latest.columns:
                                for _, r in latest.iterrows():
                                    if pd.notna(r["close"]):
                                        closes_map[str(r["ticker"])] = float(r["close"])
                    except Exception as e:
                        logger.error(
                            f"Strategy {s_name} failed for batch of {len(group_tickers)} tickers: {e}"
                        )

                if strat_frames:
                    strat_df = pd.concat(strat_frames, ignore_index=True)
                    all_frames.append(strat_df)
                    if persist_signals:
                        conf = max(0.0, float(strategy_weights.get(s_name, 0.0)))
                        signal_repo.save_signals(
                            strat_df[["ticker", "date", "signal", "signal_strength"]],
                            strategy_name=s_name,
                            confidence=conf,
                            run_id=run_tracker.run_id,
                        )

            # Optional cross-sectional alpha factors (zero lookahead, cap-tier neutral)
            if include_factors:
                selected_factors = list(factor_names) if factor_names else list(PRODUCTION_FACTORS)
                f_prices = strategy_price_repo.get_historical_prices(
                    liquid_tickers, from_date=factor_from, to_date=to_date
                )
                if not f_prices.empty:
                    f_engine = CrossSectionalFactorEngine(filing_lag_days=60)
                    price_factors = [f for f in selected_factors if f != "fundamental_quality_value"]
                    panels = f_engine.compute_price_factors(
                        f_prices, tiers=tiers_map, sectors=sectors_map, factors=price_factors
                    )
                    pivoted = f_engine._pivot_ohlcv(f_prices)
                    close_wide = pivoted.get("close", pd.DataFrame())
                    if "fundamental_quality_value" in selected_factors and not close_wide.empty:
                        qv = f_engine.compute_fundamental_quality_value(
                            db_engine, close_wide, tiers=tiers_map, sectors=sectors_map
                        )
                        if not qv.empty and qv.notna().any().any():
                            panels["fundamental_quality_value"] = qv

                    # Capture latest closes from wide panel
                    if not close_wide.empty:
                        last_closes = close_wide.ffill().iloc[-1].dropna()
                        for tk, px in last_closes.items():
                            closes_map.setdefault(str(tk), float(px))

                    f_weights_map = {f: float(factor_weight) for f in panels}
                    factor_df = f_engine.latest_signals_frame(
                        panels, factor_weights=f_weights_map, top_pct=0.10
                    )
                    if not factor_df.empty:
                        all_frames.append(factor_df)
                        for f_key, f_grp in factor_df.groupby("strategy_name"):
                            strategy_weights[str(f_key)] = float(factor_weight)
                            if persist_signals:
                                signal_repo.save_signals(
                                    f_grp[["ticker", "date", "signal", "signal_strength"]],
                                    strategy_name=str(f_key),
                                    confidence=float(factor_weight),
                                    run_id=run_tracker.run_id,
                                )

            combined = pd.concat(all_frames, ignore_index=True) if all_frames else pd.DataFrame()
            run_tracker.summary.update(
                {
                    "signals": int(len(combined)),
                    "strategies": list(strategy_names),
                    "include_factors": bool(include_factors),
                    "persist_signals": bool(persist_signals),
                    "sectors_mapped": int(len(sectors_map)),
                }
            )
            return combined, strategy_weights, sectors_map, closes_map
    finally:
        if owns_engine:
            db_engine.dispose()


def _parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate daily EOD Buy/Sell signals and optional fund allocation."
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--strategies",
        nargs="+",
        choices=sorted(FAST_STRATEGY_REGISTRY.keys()),
        help="Registered fast strategies to run.",
    )
    group.add_argument(
        "--all-active",
        action="store_true",
        help="Run all active technical strategies (plus cross-sectional factors by default).",
    )
    group.add_argument(
        "--factors-only",
        action="store_true",
        help="Run only the validated cross-sectional alpha factors + market regime throttle (fast, ~10s).",
    )
    parser.add_argument(
        "--include-factors",
        action="store_true",
        help="Also blend validated cross-sectional factors alongside --strategies.",
    )
    parser.add_argument(
        "--no-factors",
        action="store_true",
        help="Disable cross-sectional factors when running --all-active.",
    )
    parser.add_argument(
        "--factor-weight",
        type=float,
        default=3.0,
        help="Allocator quality weight assigned to each validated cross-sectional factor (default: 3.0).",
    )
    parser.add_argument(
        "--no-regime-throttle",
        action="store_true",
        help="Disable automatic Market Regime gross-exposure throttling.",
    )
    parser.add_argument(
        "--update-prices",
        action="store_true",
        help="Run incremental batched price update (with auto split-healing) before signals.",
    )
    parser.add_argument("--market-cap-tier", choices=["large_cap", "mid_cap", "small_cap"], default=None)
    parser.add_argument("--max-tickers", type=int, default=None)
    parser.add_argument("--min-median-turnover", type=float, default=0.0)
    parser.add_argument("--allocate", action="store_true", help="Run SignalStrengthAllocator on today's signals.")
    parser.add_argument("--capital", type=float, default=1_000_000.0)
    parser.add_argument("--max-positions", type=int, default=20)
    parser.add_argument("--max-position-weight", type=float, default=0.10)
    parser.add_argument("--max-sector-weight", type=float, default=0.25)
    parser.add_argument("--min-conviction", type=float, default=0.15)
    parser.add_argument(
        "--max-signal-age-days",
        type=int,
        default=7,
        help="Drop ticker signals older than this many calendar days before allocation (default: 7).",
    )
    parser.add_argument(
        "--holdings-csv",
        type=Path,
        default=None,
        help="Optional CSV of current holdings (ticker, weight/target_weight) for HOLD/ADD/TRIM/SELL diffs (#82).",
    )
    parser.add_argument(
        "--persist-holdings",
        action="store_true",
        help="Persist resulting target allocations to SQLite portfolio_holdings table (#82).",
    )
    parser.add_argument("--output-csv", type=Path, default=None)
    parser.add_argument(
        "--allow-degraded-metadata",
        action="store_true",
        help="Allow signals/allocation to continue when universe_membership metadata is unavailable or empty (#85).",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> pd.DataFrame:
    configure_logging()
    args = _parse_args(argv)
    db_config = DatabaseConfig.default()

    # Share a single DB engine and TTLCache across update, signals, and allocation (#36)
    engine = create_db_engine(db_config)
    shared_cache = TTLCache(ttl_seconds=3600)
    try:
        scope_type = "market_cap" if args.market_cap_tier else "global"
        scope_value = args.market_cap_tier or "*"
        tickers = resolve_scope_tickers(
            engine, scope_type, scope_value, max_tickers=args.max_tickers
        )

        if args.factors_only:
            strategy_names: List[str] = []
            use_factors = True
        elif args.all_active:
            params_repo = StrategyParamsRepository(engine)
            active_df = params_repo.list_active_params()
            strategy_names = (
                [
                    s
                    for s in active_df["strategy_name"].unique().tolist()
                    if s in FAST_STRATEGY_REGISTRY
                ]
                if not active_df.empty
                else []
            )
            use_factors = not args.no_factors
        else:
            strategy_names = args.strategies
            use_factors = bool(args.include_factors)

        if args.update_prices and tickers:
            pc = PriceCollector(engine)
            succeeded, update_errors = pc.fetch_and_save_batch(tickers)
            logger.info(
                f"Price update finished: {len(succeeded)}/{len(tickers)} succeeded, "
                f"{len(update_errors)} failed"
            )
            if update_errors:
                sample_errs = list(update_errors.items())[:5]
                logger.warning(f"Price update errors (first 5): {sample_errs}")
            shared_cache.clear()

        if (not strategy_names and not use_factors) or not tickers:
            logger.warning("No strategies/factors or tickers to run.")
            return pd.DataFrame()

        signals_df, strat_weights, sectors_map, closes_map = generate_daily_signals(
            db_config=db_config,
            strategy_names=strategy_names,
            tickers=tickers,
            min_median_turnover=args.min_median_turnover,
            persist_signals=True,
            include_factors=use_factors,
            factor_weight=args.factor_weight,
            max_signal_age_days=args.max_signal_age_days,
            engine=engine,
            cache=shared_cache,
            strict_metadata=not args.allow_degraded_metadata,
        )

        if args.allocate and not args.allow_degraded_metadata and not sectors_map:
            raise RuntimeError(
                "Allocation requires universe_membership metadata; "
                "pass --allow-degraded-metadata to proceed with empty sector caps."
            )

        if signals_df.empty:
            logger.warning("No daily signals generated.")
            return pd.DataFrame()

        if args.allocate:
            price_repo = PriceRepository(QueryExecutor(engine), cache=shared_cache)
            vols_map, latest_closes = compute_trailing_volatility_and_close(price_repo, tickers)
            closes_map.update(latest_closes)
            # Compute market regime on the broad global universe rather than a narrow
            # --market-cap-tier slice (#92).
            regime_tickers = (
                resolve_scope_tickers(engine, "global", "*")
                if args.market_cap_tier
                else tickers
            ) or tickers
            regime_state = (
                compute_latest_market_regime(price_repo, regime_tickers)
                if not args.no_regime_throttle
                else {"regime": "DISABLED", "exposure_multiplier": 1.0}
            )

            exp_mult = float(regime_state.get("exposure_multiplier", 1.0))
            if not args.no_regime_throttle:
                logger.info(
                    f"Market Regime ({regime_state.get('date')}): {regime_state['regime']} | "
                    f"Exposure Cap={exp_mult:.0%} | Breadth50={regime_state.get('breadth_50dma', float('nan')):.1%} | "
                    f"Breadth200={regime_state.get('breadth_200dma', float('nan')):.1%} | "
                    f"VolRatio={regime_state.get('vol_ratio', 1.0):.2f}x"
                )

            allocator = SignalStrengthAllocator(
                AllocationConfig(
                    capital=args.capital,
                    max_positions=args.max_positions,
                    max_position_weight=args.max_position_weight,
                    max_sector_weight=args.max_sector_weight,
                    max_gross_exposure=exp_mult,
                    min_conviction=args.min_conviction,
                )
            )
            current_holdings = load_holdings_state(engine, holdings_csv=args.holdings_csv)
            output_df = allocator.allocate(
                signals_df,
                strategy_weights=None if "strategy_weight" in signals_df.columns else strat_weights,
                volatilities=vols_map,
                sectors=sectors_map,
                close_prices=closes_map,
                current_holdings=current_holdings or None,
            )
            if args.persist_holdings:
                save_holdings_state(engine, output_df)
            if not output_df.empty:
                invested_pct = float(output_df["target_weight"].sum())
                cash_val = args.capital * max(0.0, 1.0 - invested_pct)
                logger.info(
                    f"Portfolio Summary: {len(output_df)} positions | "
                    f"Invested={invested_pct:.1%} (INR {args.capital * invested_pct:,.0f}) | "
                    f"Cash={1.0 - invested_pct:.1%} (INR {cash_val:,.0f})"
                )
        else:
            output_df = signals_df.sort_values(["ticker", "strategy_name"]).reset_index(drop=True)
    finally:
        engine.dispose()

    if args.output_csv and not output_df.empty:
        output_df.to_csv(args.output_csv, index=False)
        logger.info(f"Saved daily output to {args.output_csv}")

    if not output_df.empty:
        logger.info("\n" + output_df.head(30).to_string(index=False))
    elif args.allocate:
        logger.info(
            f"No tickers exceeded min_conviction={args.min_conviction:.2f} — holding 100% cash."
        )
    return output_df


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("Daily signal pipeline failed")
        sys.exit(1)
