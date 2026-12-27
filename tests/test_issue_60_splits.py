"""Regression tests for #60: split-only valuation, raw close, and statement restatements."""

from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import text

from src.collectors.price_collector import PriceCollector
from src.collectors.statements_collector import StatementsCollector
from src.data import FundamentalsRepository, PriceRepository, QueryExecutor
from src.data.fundamental_utils import (
    SPLIT_BASIS_FLAG_COLUMN,
    compute_split_only_close,
    prepare_valuation_prices,
    reconcile_split_adjusted_shares,
)
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.factors import CrossSectionalFactorEngine


def _split_frame(rows):
    return pd.DataFrame(
        [
            {
                "ticker": ticker,
                "ex_date": pd.Timestamp(ex_date),
                "action_type": action_type,
                "value": value,
            }
            for ticker, ex_date, action_type, value in rows
        ]
    )


def _stmt_rows(ticker, rows):
    return [
        {
            "ticker": ticker,
            "date": pd.Timestamp(date),
            "ordinary_shares_number": shares,
            "diluted_eps": eps,
        }
        for date, shares, eps in rows
    ]


def test_compute_split_only_close_uses_strict_post_date_cumulative_splits():
    dates = pd.to_datetime(["2024-01-02", "2024-06-30", "2025-01-02"])
    raw = pd.Series([100.0, 100.0, 50.0], index=dates, name="AAA.NS")
    splits = _split_frame(
        [
            ("AAA.NS", "2024-06-30", "split", 2.0),
            ("AAA.NS", "2024-12-31", "split", 2.0),
            ("AAA.NS", "2024-05-01", "dividend", 9.0),
            ("BBB.NS", "2024-03-01", "split", 10.0),
        ]
    )
    out = compute_split_only_close(raw, splits)
    assert out is not raw
    assert np.isclose(out.iloc[0], 25.0)  # both future splits apply
    assert np.isclose(out.iloc[1], 50.0)  # ex_date == date does NOT apply
    assert np.isclose(out.iloc[2], 50.0)
    assert raw.tolist() == [100.0, 100.0, 50.0]

    wide = pd.DataFrame(
        {"AAA.NS": [100.0, 100.0, 50.0], "BBB.NS": [80.0, 80.0, 80.0]},
        index=dates,
    )
    wide_out = compute_split_only_close(wide, splits)
    assert np.allclose(wide_out["AAA.NS"], [25.0, 50.0, 50.0])
    assert np.allclose(wide_out["BBB.NS"], [8.0, 80.0, 80.0])
    assert wide.iloc[0].tolist() == [100.0, 80.0]


def test_reconcile_kotak_bse_beml_pre_split_scaling_and_no_double_restatement():
    stmts = pd.DataFrame(
        _stmt_rows(
            "KOTAKBANK.BO",
            [
                ("2023-03-31", 1986556582.0, 74.94),
                ("2026-03-31", 9946464950.0, None),
            ],
        )
        + _stmt_rows(
            "BSE.NS",
            [
                ("2024-03-31", 135376359.0, 56.66),
                ("2025-03-31", 406129077.0, None),  # already restated
                ("2026-03-31", 407884077.0, None),
            ],
        )
        + _stmt_rows(
            "BEML.NS",
            [
                ("2024-03-31", 41644500.0, 12.0),
                ("2026-03-31", 83289000.0, None),
            ],
        )
    )
    splits = _split_frame(
        [
            ("KOTAKBANK.BO", "2026-01-14", "split", 5.0),
            ("BSE.NS", "2025-05-23", "split", 3.0),
            ("BEML.NS", "2025-11-03", "split", 2.0),
        ]
    )
    out = reconcile_split_adjusted_shares(stmts, splits)
    assert "split_basis_quarantined" not in stmts.columns
    assert out[SPLIT_BASIS_FLAG_COLUMN].eq(False).all()

    kotak_old = out.iloc[0]
    assert np.isclose(kotak_old["ordinary_shares_number"], 1986556582.0 * 5)
    assert np.isclose(kotak_old["diluted_eps"], 74.94 / 5)
    kotak_new = out.iloc[1]
    assert np.isclose(kotak_new["ordinary_shares_number"], 9946464950.0)

    bse_old = out.iloc[2]
    assert np.isclose(bse_old["ordinary_shares_number"], 135376359.0 * 3)
    assert np.isclose(bse_old["diluted_eps"], 56.66 / 3)
    bse_restated = out.iloc[3]
    assert np.isclose(bse_restated["ordinary_shares_number"], 406129077.0)
    assert pd.isna(bse_restated["diluted_eps"])

    beml_old = out.iloc[5]
    assert np.isclose(beml_old["ordinary_shares_number"], 41644500.0 * 2)
    assert np.isclose(beml_old["diluted_eps"], 6.0)


def test_reconcile_tatainvest_post_split_fetch_still_pre_split_shares():
    stmts = pd.DataFrame(
        _stmt_rows(
            "TATAINVEST.NS",
            [
                ("2023-03-31", 50595296.0, None),
                ("2024-03-31", 50595296.0, None),
                ("2025-03-31", 50595296.0, None),
                ("2026-03-31", 505952960.0, None),
            ],
        )
    )
    # All rows were fetched on the same post-split date; updated_at cannot be used.
    stmts["updated_at"] = pd.Timestamp("2026-12-25 15:09:54")
    splits = _split_frame([("TATAINVEST.NS", "2025-10-14", "split", 10.0)])
    out = reconcile_split_adjusted_shares(stmts, splits)
    assert np.allclose(
        out["ordinary_shares_number"].iloc[:3].to_numpy(dtype=float),
        505952960.0,
    )
    assert np.isclose(out["ordinary_shares_number"].iloc[3], 505952960.0)
    assert out[SPLIT_BASIS_FLAG_COLUMN].eq(False).all()


def test_reconcile_reliance_already_restated_no_double_adjustment():
    stmts = pd.DataFrame(
        _stmt_rows(
            "RELIANCE.NS",
            [
                ("2023-03-31", 13531182838.0, 100.0),
                ("2026-03-31", 13532472634.0, None),
            ],
        )
    )
    splits = _split_frame([("RELIANCE.NS", "2024-10-28", "split", 2.0)])
    out = reconcile_split_adjusted_shares(stmts, splits)
    assert np.isclose(out["ordinary_shares_number"].iloc[0], 13531182838.0)
    assert np.isclose(out["diluted_eps"].iloc[0], 100.0)
    assert out[SPLIT_BASIS_FLAG_COLUMN].eq(False).all()


def test_reconcile_quarantines_bosch_and_leaves_capital_issuance_untouched():
    stmts = pd.DataFrame(
        _stmt_rows(
            "BOSCHLTD.NS",
            [
                ("2025-03-31", 29493640.0, 683.25),
                ("2026-03-31", 29493640.0, None),
            ],
        )
        + _stmt_rows(
            "IDEA.NS",
            [
                ("2023-03-31", 48679689205.0, -8.43),
                ("2026-03-31", 108343035001.0, None),
            ],
        )
        + _stmt_rows(
            "PFOCUS.NS",
            [
                ("2023-03-31", 299536644.0, 2.0),
                ("2026-03-31", 775990547.0, None),
            ],
        )
    )
    splits = _split_frame(
        [
            ("BOSCHLTD.NS", "2026-12-23", "split", 5.0),
            ("IDEA.NS", "2010-01-01", "split", 10.0),
            ("PFOCUS.NS", "2010-10-29", "split", 10.0),
        ]
    )
    out = reconcile_split_adjusted_shares(
        stmts,
        splits,
        reference_shares={"BOSCHLTD.NS": 589922000.0},
    )
    bosch = out[out["ticker"] == "BOSCHLTD.NS"]
    assert bosch["ordinary_shares_number"].isna().all()
    assert bosch["diluted_eps"].isna().all()
    assert bosch[SPLIT_BASIS_FLAG_COLUMN].eq(True).all()

    idea = out[out["ticker"] == "IDEA.NS"]
    assert np.isclose(idea["ordinary_shares_number"].iloc[0], 48679689205.0)
    assert np.isclose(idea["diluted_eps"].iloc[0], -8.43)
    assert idea[SPLIT_BASIS_FLAG_COLUMN].eq(False).all()

    pfocus = out[out["ticker"] == "PFOCUS.NS"]
    assert np.isclose(pfocus["ordinary_shares_number"].iloc[0], 299536644.0)
    assert np.isclose(pfocus["diluted_eps"].iloc[0], 2.0)
    assert pfocus[SPLIT_BASIS_FLAG_COLUMN].eq(False).all()


def test_fundamental_quality_value_uses_raw_split_only_price_not_dividend_adjusted_close(
    tmp_path,
):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'factor60.db'}")
    )
    try:
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "SPLIT.NS",
                        "date": "2023-03-31",
                        "total_assets": 1000.0,
                        "total_debt": 100.0,
                        "ordinary_shares_number": 100.0,
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "SPLIT.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "total_debt": 100.0,
                        "ordinary_shares_number": 200.0,
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "PEER.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "total_debt": 100.0,
                        "ordinary_shares_number": 100.0,
                        "data_source": "yfinance",
                    },
                ]
            ).to_sql("balance_sheet", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": tk,
                        "date": "2024-03-31",
                        "gross_profit": 500.0,
                        "net_income": 100.0,
                        "total_revenue": 700.0,
                        "operating_income": 150.0,
                        "data_source": "yfinance",
                    }
                    for tk in ("SPLIT.NS", "PEER.NS")
                ]
            ).to_sql("income_statement", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": tk,
                        "date": "2024-03-31",
                        "operating_cash_flow": 150.0,
                        "free_cash_flow": 150.0,
                        "data_source": "yfinance",
                    }
                    for tk in ("SPLIT.NS", "PEER.NS")
                ]
            ).to_sql("cash_flow", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": "SPLIT.NS",
                        "ex_date": "2023-06-01",
                        "action_type": "split",
                        "value": 2.0,
                        "data_source": "yfinance",
                        "updated_at": "2023-06-01",
                    }
                ]
            ).to_sql("corporate_actions", conn, index=False)

        dates = pd.bdate_range("2024-06-03", periods=3)
        close_wide = pd.DataFrame(
            {"SPLIT.NS": 40.0, "PEER.NS": 90.0}, index=dates
        )
        raw_wide = pd.DataFrame(
            {"SPLIT.NS": 100.0, "PEER.NS": 90.0}, index=dates
        )
        factor = CrossSectionalFactorEngine()

        correct = factor.compute_fundamental_quality_value(
            engine,
            close_wide,
            raw_close_wide=raw_wide,
            require_raw_close=True,
        )
        assert correct.iloc[-1]["SPLIT.NS"] < correct.iloc[-1]["PEER.NS"]

        # Fallback uses dividend-adjusted close and flips the FCF-yield ranking.
        fallback = factor.compute_fundamental_quality_value(engine, close_wide)
        assert fallback.iloc[-1]["SPLIT.NS"] > fallback.iloc[-1]["PEER.NS"]

        with pytest.raises(ValueError, match="raw_close is required"):
            factor.compute_fundamental_quality_value(
                engine, close_wide, require_raw_close=True
            )
    finally:
        engine.dispose()


def test_price_collector_persists_raw_close_and_corporate_actions(tmp_path):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'price60.db'}")
    )
    try:
        pc = PriceCollector(engine)
        dates = pd.DatetimeIndex(
            ["2025-01-02", "2025-05-23"], name="Date"
        ).tz_localize("Asia/Kolkata")
        raw = pd.DataFrame(
            {
                "Open": [100.0, 50.0],
                "High": [110.0, 55.0],
                "Low": [90.0, 45.0],
                "Close": [105.0, 52.0],
                "Adj Close": [52.5, 52.0],  # 2:1 split on 2025-05-23
                "Volume": [1000, 2000],
                "Dividends": [0.0, 1.5],
                "Stock Splits": [0.0, 2.0],
            },
            index=dates,
        )
        batch = pd.concat({"AAA.NS": raw}, axis=1)
        with patch(
            "src.collectors.price_collector.yf.download", return_value=batch
        ) as mock_dl:
            ok, errors = pc.refresh_data_batch(["AAA.NS"], pause_seconds=0.0)
        assert errors == {} and ok == ["AAA.NS"]
        kwargs = mock_dl.call_args.kwargs
        assert kwargs["auto_adjust"] is False and kwargs["actions"] is True

        with engine.connect() as conn:
            px = conn.execute(
                text(
                    "SELECT open, high, low, close, raw_close FROM daily_prices "
                    "WHERE ticker='AAA.NS' ORDER BY date"
                )
            ).fetchall()
            acts = conn.execute(
                text(
                    "SELECT ex_date, action_type, value FROM corporate_actions "
                    "WHERE ticker='AAA.NS' ORDER BY ex_date, action_type"
                )
            ).fetchall()
        assert px[0] == pytest.approx((50.0, 55.0, 45.0, 52.5, 105.0))
        assert px[1] == pytest.approx((50.0, 55.0, 45.0, 52.0, 52.0))
        assert ("2025-05-23", "dividend", pytest.approx(1.5)) in acts
        assert ("2025-05-23", "split", pytest.approx(2.0)) in acts
    finally:
        engine.dispose()


def test_backfill_raw_close_preserves_close_old_rows_and_existing_actions(tmp_path):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'backfill60.db'}")
    )
    try:
        pc = PriceCollector(engine)
        with engine.begin() as conn:
            conn.execute(
                text(
                    """
                    CREATE TABLE daily_prices (
                        date DATETIME, open FLOAT, high FLOAT, low FLOAT,
                        close FLOAT, volume INTEGER, ticker VARCHAR,
                        updated_at DATETIME, data_source VARCHAR
                    )
                    """
                )
            )
            conn.execute(
                text(
                    "INSERT INTO daily_prices "
                    "(date, open, high, low, close, volume, ticker, data_source) "
                    "VALUES (:d, 1, 1, 1, :c, 10, 'AAA.NS', 'yfinance')"
                ),
                [
                    {"d": "2024-01-01", "c": 70.0},
                    {"d": "2025-01-02", "c": 52.5},
                ],
            )
            conn.execute(text(
                "CREATE TABLE corporate_actions ("
                "ticker VARCHAR(30) NOT NULL, ex_date DATE NOT NULL, "
                "action_type VARCHAR(20) NOT NULL, value FLOAT NOT NULL, "
                "data_source VARCHAR(30) DEFAULT 'yfinance', "
                "updated_at DATETIME NOT NULL, "
                "PRIMARY KEY (ticker, ex_date, action_type))"
            ))
            conn.execute(
                text(
                    "INSERT INTO corporate_actions "
                    "(ticker, ex_date, action_type, value, data_source, updated_at) "
                    "VALUES ('AAA.NS', '2020-01-01', 'split', 2.0, 'yfinance', 'old')"
                )
            )

        raw = pd.DataFrame(
            {
                "Open": [100.0],
                "High": [105.0],
                "Low": [99.0],
                "Close": [105.0],
                "Adj Close": [52.5],
                "Volume": [1000],
                "Dividends": [1.5],
                "Stock Splits": [0.0],
            },
            index=pd.DatetimeIndex(["2025-01-02"], name="Date"),
        )
        batch = pd.concat({"AAA.NS": raw}, axis=1)
        with patch(
            "src.collectors.price_collector.yf.download", return_value=batch
        ) as mock_dl:
            ok, errors = pc.backfill_raw_close_and_actions(
                ["AAA.NS"], pause_seconds=0.0
            )
        assert errors == {} and ok == ["AAA.NS"]
        assert mock_dl.call_args.kwargs["auto_adjust"] is False
        assert mock_dl.call_args.kwargs["actions"] is True

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT date, close, raw_close FROM daily_prices "
                    "WHERE ticker='AAA.NS' ORDER BY date"
                )
            ).fetchall()
            actions = conn.execute(
                text(
                    "SELECT ex_date, action_type FROM corporate_actions "
                    "WHERE ticker='AAA.NS' ORDER BY ex_date"
                )
            ).fetchall()
        assert rows[0] == ("2024-01-01", 70.0, None)
        assert rows[1][0].startswith("2025-01-02")
        assert np.isclose(rows[1][1], 52.5)
        assert np.isclose(rows[1][2], 105.0)
        assert actions == [("2020-01-01", "split"), ("2025-01-02", "dividend")]
    finally:
        engine.dispose()


def test_statements_collector_incremental_merge_preserves_non_nulls_and_old_years(
    tmp_path,
):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'stmt60.db'}")
    )
    try:
        sc = StatementsCollector(engine)
        old_ts = "2025-01-01 00:00:00"
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "MERGE.NS",
                        "date": "2020-03-31",
                        "total_assets": 500.0,
                        "total_debt": 50.0,
                        "updated_at": old_ts,
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "MERGE.NS",
                        "date": "2023-03-31",
                        "total_assets": 900.0,
                        "total_debt": 90.0,
                        "updated_at": old_ts,
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "MERGE.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "total_debt": 100.0,
                        "updated_at": old_ts,
                        "data_source": "yfinance",
                    },
                ]
            ).to_sql("balance_sheet", conn, index=False)

        fetched = pd.DataFrame(
            {
                pd.Timestamp("2023-03-31"): [900.0, 90.0],
                pd.Timestamp("2024-03-31"): [1150.0, np.nan],
                pd.Timestamp("2025-03-31"): [1300.0, 300.0],
            },
            index=["Total Assets", "Total Debt"],
        )
        with patch.object(sc, "_fetch_raw_statement", return_value=fetched):
            sc.fetch_financial_statement(
                "MERGE.NS", "balance_sheet", lambda s: s.balance_sheet
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT date, total_assets, total_debt, updated_at "
                    "FROM balance_sheet WHERE ticker='MERGE.NS' ORDER BY date"
                )
            ).fetchall()
        assert [str(r[0])[:10] for r in rows] == [
            "2020-03-31",
            "2023-03-31",
            "2024-03-31",
            "2025-03-31",
        ]
        assert rows[0][1] == 500.0  # older year Yahoo no longer returns
        assert rows[1][1] == 900.0  # unchanged period not rewritten
        assert rows[1][3].startswith(old_ts[:10])
        assert rows[2][1] == 1150.0  # changed field updated
        assert rows[2][2] == 100.0  # fetched NULL did not clobber existing debt
        assert rows[3][1] == 1300.0 and rows[3][2] == 300.0
    finally:
        engine.dispose()


def test_statements_collector_incremental_merge_rolls_back_and_keeps_last_checked(
    tmp_path,
):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'stmt_atomic60.db'}")
    )
    try:
        sc = StatementsCollector(engine)
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "ATOMIC.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "updated_at": "2025-01-01 00:00:00",
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("balance_sheet", conn, index=False)
        fetched = pd.DataFrame(
            {pd.Timestamp("2024-03-31"): [1200.0]}, index=["Total Assets"]
        )
        with (
            patch.object(sc, "_fetch_raw_statement", return_value=fetched),
            patch.object(
                pd.DataFrame, "to_sql", side_effect=RuntimeError("disk full")
            ),
        ):
            with pytest.raises(RuntimeError, match="disk full"):
                sc.fetch_financial_statement(
                    "ATOMIC.NS", "balance_sheet", lambda s: s.balance_sheet
                )
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT total_assets FROM balance_sheet WHERE ticker='ATOMIC.NS'"
                )
            ).fetchall()
        assert rows == [(1000.0,)]
        assert sc.get_last_checked("balance_sheet", "ATOMIC.NS") is None
    finally:
        engine.dispose()


def test_price_repository_raw_close_and_corporate_actions_contract(tmp_path):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'repo60.db'}")
    )
    try:
        repo = PriceRepository(QueryExecutor(engine))
        empty = repo.get_corporate_actions(["AAA.NS"])
        assert empty.empty
        assert set(empty.columns) == {
            "ticker",
            "ex_date",
            "action_type",
            "value",
            "data_source",
            "updated_at",
        }

        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "AAA.NS",
                        "date": "2025-01-02",
                        "open": 50.0,
                        "high": 55.0,
                        "low": 45.0,
                        "close": 52.5,
                        "raw_close": 105.0,
                        "volume": 1000,
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("daily_prices", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": "AAA.NS",
                        "ex_date": "2025-05-23",
                        "action_type": "split",
                        "value": 2.0,
                        "data_source": "yfinance",
                        "updated_at": "2025-05-23",
                    },
                    {
                        "ticker": "AAA.NS",
                        "ex_date": "2025-05-23",
                        "action_type": "dividend",
                        "value": 1.5,
                        "data_source": "yfinance",
                        "updated_at": "2025-05-23",
                    },
                ]
            ).to_sql("corporate_actions", conn, index=False)

        px = repo.get_historical_prices("AAA.NS", columns=["close", "raw_close"])
        assert np.isclose(px.iloc[0]["raw_close"], 105.0)
        splits = repo.get_corporate_actions("AAA.NS", action_type="split")
        assert len(splits) == 1
        assert splits.iloc[0]["action_type"] == "split"
        assert splits.iloc[0]["value"] == 2.0
        assert pd.Timestamp(splits.iloc[0]["ex_date"]) == pd.Timestamp("2025-05-23")
    finally:
        engine.dispose()


def test_fundamentals_repository_reconciles_statement_split_basis(tmp_path):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'fundrepo60.db'}")
    )
    try:
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "BSE.NS",
                        "date": "2024-03-31",
                        "ordinary_shares_number": 135376359.0,
                        "total_assets": 100.0,
                        "data_source": "yfinance",
                    },
                    {
                        "ticker": "BSE.NS",
                        "date": "2026-03-31",
                        "ordinary_shares_number": 407884077.0,
                        "total_assets": 100.0,
                        "data_source": "yfinance",
                    },
                ]
            ).to_sql("balance_sheet", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": "BSE.NS",
                        "ex_date": "2025-05-23",
                        "action_type": "split",
                        "value": 3.0,
                        "data_source": "yfinance",
                        "updated_at": "2025-05-23",
                    }
                ]
            ).to_sql("corporate_actions", conn, index=False)

        repo = FundamentalsRepository(QueryExecutor(engine), filing_lag_days=0)
        out = repo.get_financials("BSE.NS", "balance_sheet")
        assert np.isclose(
            out.loc[pd.Timestamp("2024-03-31"), "ordinary_shares_number"],
            135376359.0 * 3,
        )
        assert not out.loc[
            pd.Timestamp("2026-03-31"), "split_basis_quarantined"
        ]
    finally:
        engine.dispose()


def test_fundamentals_repository_uses_company_info_reference_for_post_fy_splits(tmp_path):
    engine = create_db_engine(
        DatabaseConfig(url=f"sqlite:///{tmp_path / 'fundrepo60_postfy.db'}")
    )
    try:
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "POSTFY.NS",
                        "date": "2026-03-31",
                        "ordinary_shares_number": 100_000_000.0,
                        "total_assets": 500.0,
                        "data_source": "yfinance",
                    },
                ]
            ).to_sql("balance_sheet", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": "POSTFY.NS",
                        "ex_date": "2026-06-15",
                        "action_type": "split",
                        "value": 2.0,
                        "data_source": "yfinance",
                        "updated_at": "2026-06-15",
                    }
                ]
            ).to_sql("corporate_actions", conn, index=False)
            pd.DataFrame(
                [
                    {
                        "ticker": "POSTFY.NS",
                        "sharesoutstanding": 200_000_000.0,
                        "updated_at": "2026-12-24",
                    }
                ]
            ).to_sql("company_info", conn, index=False)

        repo = FundamentalsRepository(QueryExecutor(engine), filing_lag_days=0)
        out = repo.get_financials("POSTFY.NS", "balance_sheet")
        assert np.isclose(
            out.loc[pd.Timestamp("2026-03-31"), "ordinary_shares_number"],
            200_000_000.0,
        )
        assert not out.loc[
            pd.Timestamp("2026-03-31"), "split_basis_quarantined"
        ]
    finally:
        engine.dispose()


def test_prepare_valuation_prices_uses_raw_close_without_double_adjusting(tmp_path):
    prices = pd.DataFrame(
        {
            "ticker": ["AAA.NS", "AAA.NS"],
            "date": pd.to_datetime(["2024-03-31", "2024-06-02"]),
            "close": [40.0, 40.0],
            "raw_close": [105.0, 52.5],
        }
    )
    splits = _split_frame([("AAA.NS", "2024-06-01", "split", 2.0)])
    out = prepare_valuation_prices(prices, splits)
    assert np.isclose(out.iloc[0]["close"], 52.5)
    assert np.isclose(out.iloc[1]["close"], 52.5)
    assert prices.iloc[0]["close"] == 40.0


def test_split_only_pe_and_fcf_yield_use_reconciled_share_eps_basis():
    raw_price = pd.Series(
        [105.0], index=pd.to_datetime(["2024-03-31"]), name="AAA.NS"
    )
    splits = _split_frame([("AAA.NS", "2024-06-01", "split", 2.0)])
    stmts = pd.DataFrame(
        _stmt_rows("AAA.NS", [("2024-03-31", 100.0, 100.0)])
        + _stmt_rows("AAA.NS", [("2024-06-02", 200.0, None)])
    )
    reconciled = reconcile_split_adjusted_shares(stmts, splits)
    price = float(compute_split_only_close(raw_price, splits).iloc[0])
    shares = float(reconciled.iloc[0]["ordinary_shares_number"])
    eps = float(reconciled.iloc[0]["diluted_eps"])
    free_cash_flow = 150.0
    assert np.isclose(price, 52.5)
    assert np.isclose(shares, 200.0)
    assert np.isclose(eps, 50.0)
    assert np.isclose(price / eps, 1.05)
    assert np.isclose(free_cash_flow / (price * shares), 150.0 / 10500.0)
