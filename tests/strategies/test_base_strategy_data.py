"""Unit tests for the slim BaseStrategy contract.

Data-fetching, caching, and SQL execution tests now live in tests/data/.
"""

import pandas as pd

from src.strategies.base_strat import BaseStrategy


class _DummyStrategy(BaseStrategy):
    def generate_signals(
        self,
        ticker,
        start_date=None,
        end_date=None,
        initial_position=0,
        latest_only=False,
    ) -> pd.DataFrame:
        return pd.DataFrame()


def test_base_strategy_has_no_database_engine():
    strat = _DummyStrategy(params={"fast": 12})
    assert strat.params == {"fast": 12}
    assert not hasattr(strat, "db_engine")
    assert not hasattr(strat, "get_historical_prices")
    assert not hasattr(strat, "get_financials")
    assert not hasattr(strat, "get_company_info")
    assert not hasattr(strat, "save_signals")


def test_validate_data_checks_min_records():
    strat = _DummyStrategy()
    assert strat._validate_data(pd.DataFrame(), min_records=1) is False
    assert strat._validate_data(pd.DataFrame({"close": [100.0, 101.0]}), min_records=5) is False
    assert strat._validate_data(pd.DataFrame({"close": [100.0, 101.0]}), min_records=2) is True
