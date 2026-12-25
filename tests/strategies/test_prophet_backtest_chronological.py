"""Unit test verifying ProphetMomentumStrategy runs chronologically per ticker."""

import pandas as pd

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.advanced.prophet_momentum_strat import ProphetMomentumStrategy


class _FakePriceRepo:
    def __init__(self, data: pd.DataFrame) -> None:
        self._data = data

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        return self._data.copy()


def _make_prices(ticker="AAA.NS") -> pd.DataFrame:
    # Span ~1.3 years so the 252-day history check passes for Jan–Mar 2024
    # (note: 2024-02-01 is Thu, 2024-03-01 is Fri, 2024-06-01 is Sat -> tests weekend month-start!)
    dates = pd.bdate_range("2022-01-03", "2024-06-10")
    df = pd.DataFrame(
        {
            "ticker": ticker,
            "date": dates,
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 10000,
        }
    )
    return df.set_index(["ticker", "date"]).sort_index()


def test_prophet_backtest_runs_chronologically_and_retrains_once_per_month():
    repo = _FakePriceRepo(_make_prices("AAA.NS"))
    strat = instantiate_strategy(
        ProphetMomentumStrategy,
        {"mode": "backtest", "retrain_frequency": "M", "lookback_years": 1},
        price_repo=repo,
    )

    train_calls = []
    signal_dates = []

    strat._prepare_data_for_prophet = lambda df: df
    strat._train_prophet_model = lambda ticker, df: (
        train_calls.append((ticker, df.index[-1])) or {"model_id": len(train_calls)}
    )

    def fake_signal(ticker, current_date, df_hist, model):
        signal_dates.append((current_date, model["model_id"]))
        # Assert strictly no lookahead: model was trained strictly before current_date
        assert df_hist.index[-1] < current_date
        return {
            "ticker": ticker,
            "date": current_date,
            "signal": 0,
            "signal_strength": 0.0,
        }

    strat._generate_signal_for_date = fake_signal

    out = strat.generate_signals(
        "AAA.NS", start_date="2024-04-25", end_date="2024-06-10"
    )

    assert not out.empty
    # Strictly chronological order
    dates_only = [d for d, _ in signal_dates]
    assert dates_only == sorted(dates_only)
    # Exactly 3 monthly periods: April, May, and June (even though June 1, 2024 was a Saturday!)
    assert len(train_calls) == 3
    model_ids_by_month = {d.to_period("M"): mid for d, mid in signal_dates}
    assert len(set(model_ids_by_month.values())) == 3
