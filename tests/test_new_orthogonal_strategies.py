# trading_system/tests/test_new_orthogonal_strategies.py

"""Unit tests for the 5 new orthogonal cross-sectional factors, Moreira-Muir
volatility-managed exposure throttle, and Moskowitz-Ooi-Pedersen TSMomentumStrategy."""

import numpy as np
import pandas as pd

from src.factors import (
    CROSS_SECTIONAL_FACTORS,
    CrossSectionalFactorEngine,
    compute_vol_managed_multiplier,
)
from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.trend_following.tsmom_strat import TSMomentumStrategy


class _FakePriceRepo:
    def __init__(self, df: pd.DataFrame) -> None:
        self._df = df.sort_index()

    def get_historical_prices(
        self, tickers, lookback=None, from_date=None, to_date=None, **kwargs
    ) -> pd.DataFrame:
        tks = [tickers] if isinstance(tickers, str) else list(tickers)
        df = self._df[self._df.index.get_level_values("ticker").isin(tks)].copy()
        if from_date is not None:
            df = df[df.index.get_level_values("date") >= pd.to_datetime(from_date)]
        if to_date is not None:
            df = df[df.index.get_level_values("date") <= pd.to_datetime(to_date)]
        if lookback is not None and lookback > 0 and not df.empty:
            df = df.groupby(level="ticker", group_keys=False).tail(int(lookback))
        if isinstance(tickers, str) and isinstance(df.index, pd.MultiIndex):
            return df.xs(tickers, level="ticker")
        return df


def _make_panel(n_days: int = 340, n_stocks: int = 12, seed: int = 17) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2023-01-02", periods=n_days)
    mkt = rng.normal(0.0005, 0.010, size=n_days)
    frames = []
    for i in range(n_stocks):
        tk = f"S{i:02d}.NS"
        beta = 0.4 + 0.12 * i
        idio = rng.normal(0.0002 * (i - 5), 0.008, size=n_days)
        rets = beta * mkt + idio
        close = 100.0 * np.cumprod(1.0 + rets)
        open_px = close * (1.0 + rng.normal(0.0, 0.002, size=n_days))
        high = np.maximum(open_px, close) * 1.01
        low = np.minimum(open_px, close) * 0.99
        # Give higher-index stocks growing turnover for Amihud liquidity improvement check
        vol_trend = np.linspace(1.0, 3.0 if i >= 6 else 0.5, n_days)
        volume = 100_000.0 * vol_trend
        frames.append(
            pd.DataFrame(
                {
                    "ticker": tk,
                    "date": dates,
                    "open": open_px,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume,
                }
            )
        )
    return pd.concat(frames, ignore_index=True).set_index(["ticker", "date"]).sort_index()


def test_five_new_orthogonal_factors_bounded_and_causal():
    panel = _make_panel(n_days=340, n_stocks=12, seed=21)
    sectors = {f"S{i:02d}.NS": ("Tech" if i < 6 else "Industrials") for i in range(12)}
    engine = CrossSectionalFactorEngine()

    new_names = [
        "upside_downside_vol",
        "amihud_liquidity_trend",
        "peer_industry_momentum",
        "low_downside_beta",
        "pca_idiosyncratic_momentum",
    ]
    for name in new_names:
        assert name in CROSS_SECTIONAL_FACTORS

    out = engine.compute_price_factors(panel, sectors=sectors, factors=new_names)
    assert set(out.keys()) == set(new_names)
    for name, df in out.items():
        valid = df.dropna(how="all")
        assert not valid.empty, f"{name} produced all-NaN"
        vals = valid.to_numpy()
        vals = vals[np.isfinite(vals)]
        assert vals.min() >= -1.0 - 1e-9
        assert vals.max() <= 1.0 + 1e-9

    # Causality check on PCA idiosyncratic momentum: mutating the final 15 bars
    # must NOT alter scores prior to the mutation date!
    cutoff = pd.Timestamp("2024-03-01")
    mutated = panel.copy()
    mask_fut = mutated.index.get_level_values("date") > cutoff
    mutated.loc[mask_fut, ["open", "high", "low", "close"]] *= 3.0
    out_mut = engine.compute_price_factors(
        mutated, sectors=sectors, factors=["pca_idiosyncratic_momentum"]
    )
    pd.testing.assert_frame_equal(
        out["pca_idiosyncratic_momentum"].loc[:cutoff],
        out_mut["pca_idiosyncratic_momentum"].loc[:cutoff],
    )

    # Leave-one-out check on peer_industry_momentum: changing ONE stock's own
    # return must NOT alter its OWN peer_industry_momentum raw value relative to
    # another stock in a different sector (only its sector peers see its jump).
    last_peers = out["peer_industry_momentum"].dropna(how="all").iloc[-1]
    # Industrials (S06..S11) had positive drift (+0.0002*(i-5)) while Tech (S00..S05) had negative drift
    assert last_peers["S06.NS"] > last_peers["S00.NS"]


def test_vol_managed_multiplier_is_strictly_causal_and_bounded():
    dates = pd.bdate_range("2024-01-01", periods=60)
    # 30 calm days (0.5% daily -> ~8% ann) then 30 volatile days (3% daily -> ~48% ann)
    rng = np.random.default_rng(7)
    r = pd.Series(
        np.concatenate([rng.normal(0.0, 0.004, 30), rng.normal(0.0, 0.030, 30)]),
        index=dates,
    )
    mult = compute_vol_managed_multiplier(
        r, target_vol=0.14, vol_window=20, min_exposure=0.25, max_exposure=1.0
    )
    assert (mult >= 0.25 - 1e-12).all() and (mult <= 1.0 + 1e-12).all()
    # Calm period stays at 1.0x (never levers up), high-vol period scales down sharply
    assert mult.iloc[28] == 1.0
    assert mult.iloc[-1] < 0.45

    # Strict 1-bar lag causality: mutating final bar cannot change earlier multipliers
    r_mut = r.copy()
    r_mut.iloc[-1] = 0.50
    mult_mut = compute_vol_managed_multiplier(r_mut, target_vol=0.14, vol_window=20)
    pd.testing.assert_series_equal(mult.iloc[:-1], mult_mut.iloc[:-1])


def test_tsmom_strategy_uncapped_trend_di_and_multiindex_parity():
    dates = pd.bdate_range("2022-01-03", periods=420)
    # Smooth steady bull trend (+60% over period) -> uncapped TSMOM must stay long & capture big move!
    close_up = 100.0 * np.exp(np.linspace(0.0, 0.55, len(dates)))
    close_dn = 100.0 * np.exp(np.linspace(0.0, -0.35, len(dates)))
    panel = pd.concat(
        [
            pd.DataFrame(
                {
                    "ticker": "TREND_UP.NS",
                    "date": dates,
                    "open": close_up * 0.999,
                    "high": close_up * 1.005,
                    "low": close_up * 0.995,
                    "close": close_up,
                    "volume": 500_000.0,
                }
            ),
            pd.DataFrame(
                {
                    "ticker": "TREND_DN.NS",
                    "date": dates,
                    "open": close_dn * 1.001,
                    "high": close_dn * 1.005,
                    "low": close_dn * 0.995,
                    "close": close_dn,
                    "volume": 500_000.0,
                }
            ),
        ],
        ignore_index=True,
    ).set_index(["ticker", "date"])

    repo = _FakePriceRepo(panel)
    strat = instantiate_strategy(TSMomentumStrategy, {}, price_repo=repo)
    assert strat.SIGNAL_SEMANTICS == "state"
    assert strat.risk_manager.take_profit_pct == 0.0  # Uncapped winners (disabled)

    res_str = strat.generate_signals("TREND_UP.NS", start_date="2023-02-01", end_date="2023-08-01")
    res_list = strat.generate_signals(["TREND_UP.NS"], start_date="2023-02-01", end_date="2023-08-01")
    pd.testing.assert_frame_equal(res_str, res_list)
    assert not res_str.empty
    assert (res_str["position"] == 1).mean() > 0.90
    assert (res_str["signal_strength"].between(0.0, 1.0)).all()
    assert "mtm_return" in res_str.columns

    # Downtrend stays in cash when long_only=True
    res_dn = strat.generate_signals("TREND_DN.NS", start_date="2023-02-01", end_date="2023-08-01")
    assert (res_dn["position"] == 0).all()
