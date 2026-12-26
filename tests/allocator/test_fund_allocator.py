"""Unit tests for SignalStrengthAllocator."""

import numpy as np
import pandas as pd

from src.allocator import AllocationConfig, SignalStrengthAllocator


def test_allocator_weights_by_quality_inverse_vol_and_enforces_caps():
    signals = pd.DataFrame(
        [
            # A & B both in IT; C in Pharma; D has negative conviction (ignored in long_only)
            {"ticker": "A.NS", "strategy_name": "good", "signal": 1, "signal_strength": 1.0},
            {"ticker": "A.NS", "strategy_name": "bad", "signal": -1, "signal_strength": 1.0},
            {"ticker": "B.NS", "strategy_name": "good", "signal": 1, "signal_strength": 1.0},
            {"ticker": "C.NS", "strategy_name": "good", "signal": 1, "signal_strength": 1.0},
            {"ticker": "D.NS", "strategy_name": "good", "signal": -1, "signal_strength": 1.0},
        ]
    )

    alloc = SignalStrengthAllocator(
        AllocationConfig(
            capital=1_000_000.0,
            long_only=True,
            min_conviction=0.2,
            max_position_weight=0.15,
            max_sector_weight=0.20,  # Forces IT (A + B) <= 0.20 combined
            max_gross_exposure=1.0,
        )
    )

    # 'bad' strategy has non-positive quality weight -> gets zero vote
    df = alloc.allocate(
        signals,
        strategy_weights={"good": 1.5, "bad": -0.4},
        volatilities={"A.NS": 0.20, "B.NS": 0.40, "C.NS": 0.20, "D.NS": 0.20},
        sectors={"A.NS": "IT", "B.NS": "IT", "C.NS": "Pharma", "D.NS": "Banks"},
        close_prices={"A.NS": 1000.0, "B.NS": 500.0, "C.NS": 200.0},
    )

    by_tk = df.set_index("ticker")
    assert "D.NS" not in by_tk.index
    # A.NS (vol 0.20) gets higher weight than B.NS (vol 0.40) at identical conviction
    assert by_tk.loc["A.NS", "target_weight"] > by_tk.loc["B.NS", "target_weight"]
    # Single-stock cap <= 0.15
    assert (df["target_weight"] <= 0.15 + 1e-9).all()
    # Sector cap: IT (A + B) <= 0.20
    it_total = by_tk.loc["A.NS", "target_weight"] + by_tk.loc["B.NS", "target_weight"]
    assert it_total <= 0.20 + 1e-9
    # Cash preserved: total weight = 0.20 (IT) + 0.15 (Pharma) = 0.35 (65% stays in cash!)
    assert np.isclose(df["target_weight"].sum(), 0.35, atol=1e-6)
    assert (df["action"] == "BUY").all()
    assert by_tk.loc["C.NS", "est_shares"] == int(150_000.0 // 200.0)


def test_allocator_rebalance_actions_buy_add_hold_trim_sell():
    signals = pd.DataFrame(
        [
            {"ticker": "BUY_NEW.NS", "strategy_name": "s1", "signal": 1, "signal_strength": 1.0},
            {"ticker": "HOLD_ME.NS", "strategy_name": "s1", "signal": 1, "signal_strength": 1.0},
            {"ticker": "ADD_ME.NS", "strategy_name": "s1", "signal": 1, "signal_strength": 1.0},
            {"ticker": "TRIM_ME.NS", "strategy_name": "s1", "signal": 1, "signal_strength": 1.0},
        ]
    )

    alloc = SignalStrengthAllocator(
        AllocationConfig(
            capital=100_000.0,
            max_position_weight=0.10,
            max_sector_weight=0.50,
            rebalance_threshold=0.01,
        )
    )
    df = alloc.allocate(
        signals,
        volatilities={
            "BUY_NEW.NS": 0.25,
            "HOLD_ME.NS": 0.25,
            "ADD_ME.NS": 0.25,
            "TRIM_ME.NS": 0.25,
        },
        current_holdings={
            "HOLD_ME.NS": 0.098,  # within 1% of 0.10 -> HOLD
            "ADD_ME.NS": 0.04,    # needs +0.06 -> ADD
            "TRIM_ME.NS": 0.20,   # needs -0.10 -> TRIM
            "EXIT_ME.NS": 0.08,   # no longer qualifying -> SELL
        },
    ).set_index("ticker")

    assert df.loc["BUY_NEW.NS", "action"] == "BUY"
    assert df.loc["HOLD_ME.NS", "action"] == "HOLD"
    assert df.loc["ADD_ME.NS", "action"] == "ADD"
    assert df.loc["TRIM_ME.NS", "action"] == "TRIM"
    assert df.loc["EXIT_ME.NS", "action"] == "SELL"
    assert df.loc["EXIT_ME.NS", "target_weight"] == 0.0


def test_allocator_respects_row_level_scope_aware_strategy_weights():
    """Row-level strategy_weight lets a strategy vote in mid_cap (val>0) while staying muted in large_cap (val<=0)."""
    signals = pd.DataFrame(
        [
            {"ticker": "LARGE.NS", "strategy_name": "sma", "signal": 1, "signal_strength": 1.0, "strategy_weight": 0.0},
            {"ticker": "MID.NS", "strategy_name": "sma", "signal": 1, "signal_strength": 1.0, "strategy_weight": 1.67},
        ]
    )
    alloc = SignalStrengthAllocator(AllocationConfig(min_conviction=0.20))
    conv = alloc.compute_ticker_convictions(signals)

    assert "LARGE.NS" not in conv.index
    assert conv["MID.NS"] == 1.0


def test_allocator_votes_on_persistent_position_for_impulse_strategies():
    """An impulse strategy holding position=1 while signal=0 must still vote when use_position=True."""
    signals = pd.DataFrame(
        [
            {"ticker": "TREND.NS", "strategy_name": "sma_crossover", "signal": 0, "position": 1, "signal_strength": 0.0},
            {"ticker": "TREND.NS", "strategy_name": "factor_res_mom", "signal": 1, "position": 1, "signal_strength": 0.8},
        ]
    )
    alloc_pos = SignalStrengthAllocator(AllocationConfig(use_position=True))
    conv_pos = alloc_pos.compute_ticker_convictions(signals)
    # sma_crossover holds position=1 (default_hold_strength=0.50) + factor=0.8 -> avg 0.65
    assert np.isclose(conv_pos["TREND.NS"], 0.65, atol=1e-6)

    alloc_raw = SignalStrengthAllocator(AllocationConfig(use_position=False))
    conv_raw = alloc_raw.compute_ticker_convictions(signals)
    # Raw signal mode ignores position=1 on sma_crossover -> (0 + 0.8) / 2 = 0.4
    assert np.isclose(conv_raw["TREND.NS"], 0.4, atol=1e-6)
