"""Regression tests for PiotroskiFScoreStrategy and AcquirersMultipleStrategy fixes."""

import pandas as pd

from src.optimizer.strategy_factory import instantiate_strategy
from src.strategies.value.acquirer_multiple_strat import AcquirersMultipleStrategy
from src.strategies.value.piotroski_f_score_strat import PiotroskiFScoreStrategy


class _FakePriceRepo:
    def __init__(self, prices: pd.DataFrame) -> None:
        self._prices = prices

    def get_historical_prices(self, tickers, **kwargs) -> pd.DataFrame:
        if isinstance(tickers, str):
            return self._prices.xs(tickers, level="ticker").copy()
        avail = self._prices.index.get_level_values("ticker")
        return self._prices[avail.isin(tickers)].copy()


class _FakeFundamentalsRepo:
    def __init__(self, stmts: dict) -> None:
        self._stmts = stmts

    def get_financials(self, tickers, statement_type, **kwargs) -> pd.DataFrame:
        df = self._stmts[statement_type]
        if isinstance(tickers, str):
            return df.xs(tickers, level="ticker").copy()
        avail = df.index.get_level_values("ticker")
        return df[avail.isin(tickers)].copy()

    def get_company_info(self, tickers, **kwargs):
        return pd.Series(dtype=object)


def _make_fixtures():
    dates = pd.to_datetime(["2022-03-31", "2023-03-31", "2024-03-31"])
    rows_inc, rows_bs, rows_cf, rows_px = [], [], [], []
    for ticker in ("AAA.NS", "BBB.NS"):
        for i, dt in enumerate(dates):
            # Intentionally store shares as STRING to mimic SQLite TEXT/object columns!
            rows_inc.append(
                {
                    "ticker": ticker,
                    "date": dt,
                    "net_income": 100.0 + i * 20,
                    "gross_profit": 200.0 + i * 20,
                    "total_revenue": 500.0 + i * 50,
                    "ebit": 1e9 + i * 1e8,
                }
            )
            rows_bs.append(
                {
                    "ticker": ticker,
                    "date": dt,
                    "total_assets": 1000.0 + i * 100,
                    "long_term_debt": 200.0,
                    "current_assets": 400.0,
                    "current_liabilities": 200.0,
                    "total_debt": 250.0,
                    "cash_and_cash_equivalents": 100.0,
                    "ordinary_shares_number": "100000000",  # string!
                }
            )
            rows_cf.append({"ticker": ticker, "date": dt, "operating_cash_flow": 150.0})
            rows_px.append(
                {
                    "ticker": ticker,
                    "date": dt,
                    "open": 100.0,
                    "high": 102.0,
                    "low": 98.0,
                    "close": 100.0 + i * 10,
                    "volume": 10000,
                }
            )

    def idx(rows):
        return pd.DataFrame(rows).set_index(["ticker", "date"]).sort_index()

    stmts = {
        "income_statement": idx(rows_inc),
        "balance_sheet": idx(rows_bs),
        "cash_flow": idx(rows_cf),
    }
    return _FakePriceRepo(idx(rows_px)), _FakeFundamentalsRepo(stmts)


def test_piotroski_handles_string_numeric_columns():
    price_repo, fund_repo = _make_fixtures()
    strat = instantiate_strategy(
        PiotroskiFScoreStrategy,
        {},
        price_repo=price_repo,
        fundamentals_repo=fund_repo,
    )
    out = strat.generate_signals(["AAA.NS", "BBB.NS"])
    assert len(out) == 6
    assert "f_score" in out.columns


def test_acquirers_multiple_handles_multiindex_and_string_shares():
    price_repo, fund_repo = _make_fixtures()
    strat = instantiate_strategy(
        AcquirersMultipleStrategy,
        {},
        price_repo=price_repo,
        fundamentals_repo=fund_repo,
    )
    out = strat.generate_signals(["AAA.NS", "BBB.NS"])
    assert len(out) == 6
    assert "acquirers_multiple" in out.columns
