# trading_system/tests/strategies/test_risk_management.py

import numpy as np
import pandas as pd

from src.strategies.risk_management import RiskManager


def test_trailing_stop_long_and_short_multi_trade_isolation():
    """Trailing stop must work without errors and reset peak per trade."""
    dates = pd.bdate_range("2024-01-01", periods=10)
    # Trade 1 (long, days 0-3): enters at 100, peaks at 200 on day 1, drops to 180 on day 2 (5% TSL = 190).
    # Signal drops to 0 on days 4-5, then fresh Trade 2 starts day 6 at 100.
    df = pd.DataFrame(
        {
            "close": [100.0, 195.0, 182.0, 180.0, 150.0, 120.0, 100.0, 104.0, 106.0, 108.0],
            "high": [102.0, 200.0, 195.0, 185.0, 155.0, 125.0, 102.0, 105.0, 107.0, 109.0],
            "low": [99.0, 192.0, 180.0, 178.0, 148.0, 118.0, 99.0, 101.0, 103.0, 105.0],
            "signal": [1, 1, 1, 0, 0, 0, 1, 1, 1, 1],
        },
        index=dates,
    )

    rm = RiskManager(
        stop_loss_pct=0.20, take_profit_pct=2.0, trailing_stop_pct=0.05, execution_lag=0
    )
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

    rm = RiskManager(
        stop_loss_pct=0.20, take_profit_pct=0.50, trailing_stop_pct=0.05, execution_lag=0
    )
    out = rm.apply(multi, initial_position=0)

    assert isinstance(out.index, pd.MultiIndex)
    # Short on A.NS: trough low=88 on day 1 -> TSL = 88 * 1.05 = 92.4 -> day 2 high=97 triggers TSL
    assert out.loc[("A.NS", dates[2]), "exit_type"] == "trailing_stop"
    # Long on B.NS: peak high=56 on day 1 -> TSL = 56 * 0.95 = 53.2 -> day 2 low=51 triggers TSL
    assert out.loc[("B.NS", dates[2]), "exit_type"] == "trailing_stop"


def test_no_phantom_reentry_after_stop_loss_while_stale_signal_persists():
    """Once stopped out, position stays flat until signal resets and fires fresh."""
    dates = pd.bdate_range("2024-03-01", periods=8)
    df = pd.DataFrame(
        {
            "close": [100.0, 93.0, 94.0, 95.0, 96.0, 97.0, 98.0, 100.0],
            "high": [101.0, 99.0, 96.0, 97.0, 98.0, 99.0, 100.0, 102.0],
            "low": [99.0, 92.0, 93.0, 94.0, 95.0, 96.0, 97.0, 99.0],
            # Signal stays 1 on days 0-4, drops to 0 on day 5, fresh entry on day 6
            "signal": [1, 1, 1, 1, 1, 0, 1, 1],
        },
        index=dates,
    )
    rm = RiskManager(stop_loss_pct=0.05, take_profit_pct=None, execution_lag=0)
    out = rm.apply(df, initial_position=0)

    assert out.loc[dates[0], "position"] == 1
    assert out.loc[dates[1], "exit_type"] == "stop_loss"
    # Days 1-4 MUST stay flat (0) despite stale signal=1!
    assert (out.loc[dates[1:5], "position"] == 0).all()
    assert out.loc[dates[5], "position"] == 0
    # Day 6: fresh signal=1 re-enters cleanly!
    assert out.loc[dates[6], "position"] == 1
    assert out.loc[dates[7], "position"] == 1


def test_atr_chandelier_uncapped_take_profit_preserves_right_tail():
    """ATR Chandelier mode leaves upside uncapped while adapting stop distance to volatility."""
    dates = pd.bdate_range("2024-04-01", periods=25)
    # Steady +3% daily trend (~100% rally) followed by a sharp drop on final bar
    closes = np.array([100.0 * (1.03 ** i) for i in range(24)] + [150.0])
    highs = closes * 1.01
    lows = closes * 0.99
    lows[-1] = 145.0
    df = pd.DataFrame(
        {"close": closes, "high": highs, "low": lows, "signal": np.ones(25, dtype=int)},
        index=dates,
    )

    # ATR mode with no take_profit_atr defaults to uncapped TP!
    rm_atr = RiskManager(
        stop_loss_atr=2.5, trailing_stop_atr=3.0, atr_period=5, execution_lag=0
    )
    assert rm_atr.take_profit_pct == 0.0
    assert rm_atr.take_profit_atr == 0.0
    out_atr = rm_atr.apply(df)

    # Stays in the entire +97% trend until the final bar crashes through the Chandelier stop
    assert (out_atr.iloc[:-1]["position"] == 1).all()
    assert out_atr.iloc[-1]["exit_type"] == "trailing_stop"
    assert out_atr.iloc[-1]["cumulative_return"] > 0.70

    # Compare vs legacy fixed 10% TP: cuts off the winner early around bar 4!
    rm_fixed = RiskManager(stop_loss_pct=0.05, take_profit_pct=0.10, execution_lag=0)
    out_fixed = rm_fixed.apply(df)
    assert (out_fixed["exit_type"] == "take_profit").any()
    assert out_fixed.iloc[-1]["cumulative_return"] < 0.15


def test_triple_barrier_time_limit_exits_stagnant_trade():
    """Time barrier exits a sideways trade cleanly after max_holding_days."""
    dates = pd.bdate_range("2024-05-01", periods=10)
    df = pd.DataFrame(
        {
            "close": [100.0] * 10,
            "high": [100.5] * 10,
            "low": [99.5] * 10,
            "signal": [1] * 10,
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_atr=3.0, take_profit_atr=3.0, max_holding_days=5, execution_lag=0
    )
    out = rm.apply(df)

    # Entered day 0 -> held bars 1,2,3,4,5 -> exits on day 5 via time_barrier
    assert out.loc[dates[5], "exit_type"] == "time_barrier"
    assert out.loc[dates[5], "position"] == 0
    assert (out.loc[dates[5:], "position"] == 0).all()


def test_direct_signal_reversal_flips_position_cleanly():
    """Flipping signal from +1 to -1 exits long and opens short on the same bar close."""
    dates = pd.bdate_range("2024-06-01", periods=5)
    df = pd.DataFrame(
        {
            "close": [100.0, 105.0, 110.0, 100.0, 95.0],
            "high": [101.0, 106.0, 111.0, 102.0, 96.0],
            "low": [99.0, 104.0, 109.0, 99.0, 94.0],
            "signal": [1, 1, -1, -1, 0],
        },
        index=dates,
    )
    rm = RiskManager(
        stop_loss_pct=0.20,
        take_profit_pct=None,
        slippage_pct=0.0,
        transaction_cost_pct=0.0,
        execution_lag=0,
    )
    out = rm.apply(df)

    # Day 2 flips long -> short: records +10% long return AND holds position=-1
    assert out.loc[dates[2], "exit_type"] == "signal_exit"
    assert np.isclose(out.loc[dates[2], "return"], 0.10, atol=1e-6)
    assert out.loc[dates[2], "position"] == -1
    # Day 4 exits short at 95 from 110 entry: exact (110 - 95) / 110 = +13.636% short return
    assert out.loc[dates[4], "exit_type"] == "signal_exit"
    assert np.isclose(out.loc[dates[4], "return"], (110.0 - 95.0) / 110.0, atol=1e-6)
    assert out.loc[dates[4], "position"] == 0
    # Compounded mtm_return matches cumulative_return exactly
    comp_mtm = float((1.0 + out["mtm_return"]).prod() - 1.0)
    assert np.isclose(comp_mtm, out["cumulative_return"].iloc[-1], atol=1e-6)


def test_cummax_cummin_helpers_accept_arrays_and_empty():
    assert np.array_equal(RiskManager._cummax_numba(np.array([1.0, 3.0, 2.0, 5.0])), np.array([1.0, 3.0, 3.0, 5.0]))
    assert np.array_equal(RiskManager._cummin_numba(np.array([5.0, 2.0, 3.0, 1.0])), np.array([5.0, 2.0, 2.0, 1.0]))
    assert RiskManager._cummax_numba(np.array([])).size == 0
    assert RiskManager._cummin_numba(np.array([])).size == 0


def test_impulse_mode_holds_through_zero_signals_until_chandelier_stop():
    """With exit_on_zero_signal=False, a 1-day impulse signal holds until barrier/reversal."""
    dates = pd.bdate_range("2024-07-01", periods=15)
    closes = np.array([100.0 * (1.03 ** i) for i in range(14)] + [110.0])
    highs = closes * 1.01
    lows = closes * 0.99
    lows[-1] = 105.0
    # 1-day impulse on bar 0, then 0s (hold) for bars 1..14
    signals = np.array([1] + [0] * 14, dtype=int)
    df = pd.DataFrame({"close": closes, "high": highs, "low": lows, "signal": signals}, index=dates)

    rm = RiskManager(
        stop_loss_atr=2.5,
        trailing_stop_atr=3.0,
        atr_period=5,
        exit_on_zero_signal=False,
        execution_lag=0,
    )
    out = rm.apply(df)

    assert (out.iloc[:-1]["position"] == 1).all()
    assert out.iloc[-1]["exit_type"] == "trailing_stop"
    assert out.iloc[-1]["cumulative_return"] > 0.25
