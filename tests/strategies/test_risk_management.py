# trading_system/tests/strategies/test_risk_management.py

import numpy as np
import pandas as pd

from src.strategies.risk_management import RiskManager


def test_trailing_stop_long_and_short_multi_trade_isolation():
    """Trailing stop must work without Numba/length errors and reset peak per trade."""
    dates = pd.bdate_range("2024-01-01", periods=10)
    # Trade 1 (long, days 0-3): peaks at 200 on day 1, drops to 180 on day 2 (triggers 5% TSL = 190).
    # Flat on days 4-5.
    # Trade 2 (long, days 6-9): enters at 100 (way below Trade 1's 200 peak!).
    # If cummax leaked across trades, Trade 2 would falsely stop out immediately on day 6.
    df = pd.DataFrame(
        {
            "close": [100.0, 195.0, 182.0, 180.0, 150.0, 120.0, 100.0, 104.0, 106.0, 108.0],
            "high": [102.0, 200.0, 195.0, 185.0, 155.0, 125.0, 102.0, 105.0, 107.0, 109.0],
            "low": [99.0, 192.0, 180.0, 178.0, 148.0, 118.0, 99.0, 101.0, 103.0, 105.0],
            "signal": [1, 1, 1, 0, 0, 0, 1, 1, 1, 1],
        },
        index=dates,
    )

    rm = RiskManager(stop_loss_pct=0.20, take_profit_pct=2.0, trailing_stop_pct=0.05)
    out = rm.apply(df, initial_position=0)

    # Trade 1 triggers trailing stop on day 2 (low 180 <= 200 * 0.95 = 190)
    assert out.loc[dates[2], "exit_type"] == "trailing_stop"
    assert out.loc[dates[2], "position"] == 0

    # Trade 2 (days 6-9) must NOT trigger trailing stop from Trade 1's 200 high
    assert (out.loc[dates[6:], "exit_type"] == "none").all()
    assert (out.loc[dates[6:], "position"] == 1).all()


def test_trailing_stop_short_and_multi_ticker():
    """Trailing stop handles short positions and MultiIndex multi-ticker frames cleanly."""
    dates = pd.bdate_range("2024-02-01", periods=6)
    a = pd.DataFrame(
        {
            "close": [100.0, 90.0, 96.0, 95.0, 95.0, 95.0],
            "high": [101.0, 92.0, 97.0, 96.0, 96.0, 96.0],
            "low": [99.0, 88.0, 91.0, 94.0, 94.0, 94.0],
            "signal": [-1, -1, -1, 0, 0, 0],
        },
        index=dates,
    )
    b = pd.DataFrame(
        {
            "close": [50.0, 55.0, 52.0, 54.0, 56.0, 58.0],
            "high": [51.0, 56.0, 55.0, 55.0, 57.0, 59.0],
            "low": [49.0, 54.0, 51.0, 53.0, 55.0, 57.0],
            "signal": [1, 1, 1, 1, 1, 1],
        },
        index=dates,
    )
    multi = pd.concat({"A.NS": a, "B.NS": b}, names=["ticker", "date"])

    rm = RiskManager(stop_loss_pct=0.20, take_profit_pct=0.50, trailing_stop_pct=0.05)
    out = rm.apply(multi, initial_position=0)

    assert isinstance(out.index, pd.MultiIndex)
    # Short on A.NS: trough low=88 on day 1 -> TSL = 88 * 1.05 = 92.4 -> day 2 high=97 triggers TSL
    assert out.loc[("A.NS", dates[2]), "exit_type"] == "trailing_stop"
    # Long on B.NS: peak high=56 on day 1 -> TSL = 56 * 0.95 = 53.2 -> day 2 low=51 triggers TSL
    assert out.loc[("B.NS", dates[2]), "exit_type"] == "trailing_stop"


def test_cummax_cummin_helpers_accept_arrays_and_empty():
    assert np.array_equal(RiskManager._cummax_numba(np.array([1.0, 3.0, 2.0, 5.0])), np.array([1.0, 3.0, 3.0, 5.0]))
    assert np.array_equal(RiskManager._cummin_numba(np.array([5.0, 2.0, 3.0, 1.0])), np.array([5.0, 2.0, 2.0, 1.0]))
    assert RiskManager._cummax_numba(np.array([])).size == 0
    assert RiskManager._cummin_numba(np.array([])).size == 0
