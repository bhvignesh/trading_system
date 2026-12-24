"""Regression tests for FundamentalsRepository numeric coercion and all 16 value strategies."""

import importlib
import inspect
import logging
import pkgutil

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

import src.strategies.value as val_pkg
from src.data import FundamentalsRepository, PriceRepository, QueryExecutor
from src.data.fundamentals_repository import _coerce_numeric_columns
from src.strategies.base_strat import BaseStrategy


def test_coerce_numeric_columns_handles_varchar_null_and_text_columns():
    df = pd.DataFrame(
        {
            "ticker": ["AAA.NS", "AAA.NS"],
            "date": ["2024-03-31", "2023-03-31"],
            "data_source": ["yfinance", "yfinance"],
            "revenue": pd.Series(["1000.5", "2000.0"], dtype=object),
            "empty_col": pd.Series([None, None], dtype=object),
            "currency": pd.Series(["INR", "INR"], dtype=object),
        }
    )

    out = _coerce_numeric_columns(df.copy())
    assert pd.api.types.is_float_dtype(out["revenue"])
    assert pd.api.types.is_float_dtype(out["empty_col"])
    assert out["currency"].dtype == object
    assert out["ticker"].dtype == object
    assert out["data_source"].dtype == object


def _build_legacy_varchar_db():
    """Create an in-memory SQLite DB mimicking legacy VARCHAR statement columns."""
    engine = create_engine("sqlite:///:memory:")
    dates = ["2022-03-31", "2023-03-31", "2024-03-31"]
    tickers = ["AAA.NS", "BBB.NS"]

    with engine.begin() as conn:
        price_rows = []
        for idx, t in enumerate(tickers):
            base = 100.0 + idx * 20.0
            for d in pd.date_range("2021-01-01", "2024-06-30", freq="W"):
                price_rows.append(
                    {
                        "ticker": t,
                        "date": d.strftime("%Y-%m-%d"),
                        "open": base,
                        "high": base + 5.0,
                        "low": base - 2.0,
                        "close": base + 2.0,
                        "volume": 10000,
                        "data_source": "yfinance",
                    }
                )
        pd.DataFrame(price_rows).to_sql("daily_prices", conn, index=False)

        bs_rows, inc_rows, cf_rows, info_rows = [], [], [], []
        for t in tickers:
            for i, d in enumerate(dates):
                bs_rows.append(
                    {
                        "ticker": t,
                        "date": d,
                        "data_source": "yfinance",
                        "total_assets": str(10e9 + i * 1e9),
                        "current_assets": str(6e9 + i * 0.5e9),
                        "current_liabilities": str(2e9),
                        "total_liabilities_net_minority_interest": str(3e9),
                        "long_term_debt": str(1e9 - i * 0.1e9),
                        "current_debt": str(0.2e9),
                        "total_debt": str(1.2e9 - i * 0.1e9),
                        "net_debt": str(0.5e9),
                        "cash_and_cash_equivalents": str(0.7e9),
                        "net_ppe": str(3e9),
                        "invested_capital": str(8e9),
                        "stockholders_equity": str(7e9),
                        "common_stock_equity": str(7e9),
                        "tangible_book_value": str(6.5e9),
                        "working_capital": str(4e9 + i * 0.5e9),
                        "accounts_receivable": str(1e9),
                        "inventory": str(0.8e9),
                        "ordinary_shares_number": str(10e6),
                    }
                )
                inc_rows.append(
                    {
                        "ticker": t,
                        "date": d,
                        "data_source": "yfinance",
                        "total_revenue": str(5e9 + i * 0.5e9),
                        "gross_profit": str(2.5e9 + i * 0.3e9),
                        "ebit": str(1e9 + i * 0.2e9),
                        "operating_income": str(1e9 + i * 0.2e9),
                        "ebitda": str(1.3e9 + i * 0.2e9),
                        "net_income": str(0.7e9 + i * 0.1e9),
                        "net_income_common_stockholders": str(0.7e9 + i * 0.1e9),
                        "diluted_eps": str(70.0 + i * 10.0),
                    }
                )
                cf_rows.append(
                    {
                        "ticker": t,
                        "date": d,
                        "data_source": "yfinance",
                        "operating_cash_flow": str(1.1e9 + i * 0.1e9),
                        "free_cash_flow": str(0.8e9 + i * 0.1e9),
                        "cash_dividends_paid": str(-0.2e9),
                        "end_cash_position": str(0.7e9),
                    }
                )
            info_rows.append(
                {
                    "ticker": t,
                    "data_source": "yfinance",
                    "updated_at": "2024-06-30",
                    "heldpercentinsiders": 0.45,
                    "company_officers": "[]",
                    "sharesoutstanding": 10e6,
                    "bookvalue": 700.0,
                    "currentprice": 102.0,
                    "pricetobook": 0.15,
                    "trailingeps": 90.0,
                    "dividendrate": 20.0,
                    "debttoequity": 15.0,
                }
            )
        pd.DataFrame(bs_rows).to_sql("balance_sheet", conn, index=False)
        pd.DataFrame(inc_rows).to_sql("income_statement", conn, index=False)
        pd.DataFrame(cf_rows).to_sql("cash_flow", conn, index=False)
        pd.DataFrame(info_rows).to_sql("company_info", conn, index=False)

        # Ensure SQLite column affinity really is TEXT/VARCHAR.
        types = {
            row[1]: row[2]
            for row in conn.execute(text("PRAGMA table_info(balance_sheet)")).fetchall()
        }
        assert types["ordinary_shares_number"].upper() == "TEXT"
    return engine


def _discover_value_classes():
    classes = []
    for _, modname, _ in sorted(pkgutil.iter_modules(val_pkg.__path__)):
        mod = importlib.import_module(f"src.strategies.value.{modname}")
        for _, obj in inspect.getmembers(mod, inspect.isclass):
            if issubclass(obj, BaseStrategy) and obj is not BaseStrategy:
                classes.append((modname, obj))
    return classes


@pytest.mark.parametrize("modname,cls", _discover_value_classes())
def test_all_value_strategies_run_without_error_on_single_and_multi_ticker(modname, cls, caplog):
    engine = _build_legacy_varchar_db()
    try:
        ex = QueryExecutor(engine)
        pr = PriceRepository(ex)
        fr = FundamentalsRepository(ex)
        strat = cls(price_repo=pr, fundamentals_repo=fr)

        with caplog.at_level(logging.ERROR):
            single_df = strat.generate_signals("AAA.NS")
            multi_df = strat.generate_signals(["AAA.NS", "BBB.NS"])

        assert caplog.records == [], f"{modname} logged errors: {[r.getMessage() for r in caplog.records]}"
        assert isinstance(single_df, pd.DataFrame)
        assert isinstance(multi_df, pd.DataFrame)
        assert len(single_df.columns) > 0
        assert len(multi_df.columns) > 0
    finally:
        engine.dispose()
