"""Smoke tests proving all 16 value strategies use injected repositories."""

import pandas as pd
import pytest

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.value.acquirer_multiple_strat import AcquirersMultipleStrategy
from src.strategies.value.buffets_qarp_strat import (
    BuffettsQualityAtReasonablePriceStrategy,
)
from src.strategies.value.deep_value_strat import DeepValueStrategy
from src.strategies.value.dividend_yield_strat import DividendYieldStrategy
from src.strategies.value.ev_ebidta_private_equity_strat import EVEBITDAScreenerStrategy
from src.strategies.value.grahams_defensive_strat import GrahamDefensiveStrategy
from src.strategies.value.greenblatts_earnings_yield_strat import (
    GreenblattEarningsYieldReturnOnCapitalStrategy,
)
from src.strategies.value.insider_activist_strat import InsiderActivistInvestorStrategy
from src.strategies.value.low_price_sales_strat import LowPriceToSalesStrategy
from src.strategies.value.magic_formula_strat import MagicFormulaStrategy
from src.strategies.value.montiers_c_score_strat import MontiersCScoreStrategy
from src.strategies.value.net_net_strat import NetNetStrategy
from src.strategies.value.oshaugnessy_tending_value_strat import TrendingValueStrategy
from src.strategies.value.piotroski_f_score_strat import PiotroskiFScoreStrategy
from src.strategies.value.scholls_pb_strat import SchlossLowPBScreenerStrategy
from src.strategies.value.small_cap_value_strat import SmallCapValueScreenerStrategy


class _StubPriceRepo:
    def get_historical_prices(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()


class _StubFundamentalsRepo:
    def get_financials(self, *args, **kwargs) -> pd.DataFrame:
        return pd.DataFrame()

    def get_company_info(self, *args, **kwargs) -> pd.Series:
        return pd.Series(dtype=object)


ALL_VALUE_STRATEGIES = [
    LowPriceToSalesStrategy,
    InsiderActivistInvestorStrategy,
    MontiersCScoreStrategy,
    PiotroskiFScoreStrategy,
    BuffettsQualityAtReasonablePriceStrategy,
    DeepValueStrategy,
    TrendingValueStrategy,
    SmallCapValueScreenerStrategy,
    MagicFormulaStrategy,
    DividendYieldStrategy,
    EVEBITDAScreenerStrategy,
    SchlossLowPBScreenerStrategy,
    GreenblattEarningsYieldReturnOnCapitalStrategy,
    GrahamDefensiveStrategy,
    AcquirersMultipleStrategy,
    NetNetStrategy,
]


@pytest.mark.parametrize("strategy_cls", ALL_VALUE_STRATEGIES)
def test_value_strategy_uses_injected_repos(strategy_cls):
    price_repo = _StubPriceRepo()
    fundamentals_repo = _StubFundamentalsRepo()
    strat = instantiate_strategy(
        strategy_cls,
        {},
        price_repo=price_repo,
        fundamentals_repo=fundamentals_repo,
    )
    assert not hasattr(strat, "db_engine")
    assert strat.price_repo is price_repo
    assert strat.fundamentals_repo is fundamentals_repo
