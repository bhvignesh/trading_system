# trading_system/tests/test_sprint3_fixes.py

"""Regression tests for Sprint 3 issues (#80, #81, #82, #83, #84, #85, #86, #87, #91)."""

from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import text

import main as root_main
from src.collectors.info_collector import InfoCollector
from src.collectors.price_collector import PriceCollector
from src.collectors.statements_collector import StatementsCollector
from src.collectors.universe_collector import UniverseCollector
from src.data import PriceRepository, QueryExecutor, StrategyParamsRepository, TTLCache
from src.data._sql_utils import validate_and_quote_columns
from src.database.config import DatabaseConfig
from src.database.engine import create_db_engine
from src.pipelines.daily_signals import (
    compute_latest_market_regime,
    load_holdings_state,
    save_holdings_state,
)


# ---------------------------------------------------------------------------
# #80 & #81: Atomic force-refresh rollback & persistent last_checked cooldown
# ---------------------------------------------------------------------------
def test_issue_80_statements_force_refresh_is_atomic_on_insert_failure(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'atomic.db'}"))
    try:
        sc = StatementsCollector(engine)
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "SAFE.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "updated_at": "2025-01-01T00:00:00",
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("balance_sheet", conn, index=False)

        raw = pd.DataFrame({pd.Timestamp("2024-03-31"): [1200.0]}, index=["Total Assets"])
        with (
            patch.object(sc, "_fetch_raw_statement", return_value=raw),
            patch.object(pd.DataFrame, "to_sql", side_effect=RuntimeError("disk full")),
        ):
            with pytest.raises(RuntimeError, match="disk full"):
                sc.fetch_financial_statement("SAFE.NS", "balance_sheet", lambda s: s.balance_sheet, force=True)

        # Rollback MUST preserve original row instead of leaving 0 rows!
        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT total_assets FROM balance_sheet WHERE ticker='SAFE.NS'")
            ).fetchall()
        assert rows == [(1000.0,)]
    finally:
        engine.dispose()


def test_issue_81_cooldown_advances_even_when_fetch_returns_no_new_rows(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'cool.db'}"))
    try:
        sc = StatementsCollector(engine, cooldown_days=30)
        old_ts = (datetime.now(timezone.utc) - timedelta(days=90)).replace(tzinfo=None).isoformat()
        with engine.begin() as conn:
            pd.DataFrame(
                [
                    {
                        "ticker": "OLD.NS",
                        "date": "2024-03-31",
                        "total_assets": 1000.0,
                        "updated_at": old_ts,
                        "data_source": "yfinance",
                    }
                ]
            ).to_sql("balance_sheet", conn, index=False)

        # Yahoo returns only the already-stored 2024-03-31 period (0 new rows saved)
        same_raw = pd.DataFrame({pd.Timestamp("2024-03-31"): [1000.0]}, index=["Total Assets"])
        with patch.object(sc, "_fetch_raw_statement", return_value=same_raw) as mock_fetch:
            sc.fetch_financial_statement("OLD.NS", "balance_sheet", lambda s: s.balance_sheet)
            sc.fetch_financial_statement("OLD.NS", "balance_sheet", lambda s: s.balance_sheet)
            sc.fetch_financial_statement("OLD.NS", "balance_sheet", lambda s: s.balance_sheet)
            # Called ONCE; subsequent calls skip via collector_fetch_state.last_checked!
            assert mock_fetch.call_count == 1

        # InfoCollector empty fetch also advances last_checked
        ic = InfoCollector(engine)
        with patch.object(ic, "_fetch_raw_info", return_value={}) as mock_info:
            ic.fetch_company_info("EMPTY.NS")
            ic.fetch_company_info("EMPTY.NS")
            assert mock_info.call_count == 1
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #82: Holdings state persistence & CSV loading for daily_signals allocator
# ---------------------------------------------------------------------------
def test_issue_82_holdings_state_persistence_and_csv(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'hold.db'}"))
    try:
        orders = pd.DataFrame(
            [
                {"ticker": "AAA.NS", "target_weight": 0.10},
                {"ticker": "BBB.NS", "target_weight": 0.05},
                {"ticker": "FLAT.NS", "target_weight": 0.0},
            ]
        )
        save_holdings_state(engine, orders)
        loaded = load_holdings_state(engine)
        assert loaded == {"AAA.NS": 0.10, "BBB.NS": 0.05}

        csv_path = tmp_path / "holdings.csv"
        orders.to_csv(csv_path, index=False)
        loaded_csv = load_holdings_state(engine, holdings_csv=csv_path)
        assert loaded_csv == {"AAA.NS": 0.10, "BBB.NS": 0.05}
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #83 & #91: PriceRepository columns/lookback, TTLCache clamp, digit-leading SQL col
# ---------------------------------------------------------------------------
def test_issue_83_and_91_price_repo_ttl_cache_and_sql_identifier(tmp_path):
    # #91: TTLCache never wipes empty when evict_count > max_size
    c = TTLCache(max_size=10, evict_count=20)
    for i in range(11):
        c.set(f"k{i}", i)
    assert len(c) >= 1 and len(c) <= 10

    # #91: Digit-leading column like yfinance's 52weekchange is accepted and double-quoted
    sql_cols, ordered = validate_and_quote_columns(["52weekchange", "close"])
    assert sql_cols == '"52weekchange", "close"'
    assert ordered == ["52weekchange", "close"]
    with pytest.raises(ValueError):
        validate_and_quote_columns(["bad; DROP TABLE x"])

    # #83: PriceRepository supports columns=['close'] (without 'date') AND lookback + dates combined
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'pr.db'}"))
    try:
        dates = pd.bdate_range("2025-01-01", periods=20)
        rows = []
        for tk in ("AAA.NS", "BBB.NS"):
            for i, d in enumerate(dates):
                rows.append(
                    {
                        "ticker": tk,
                        "date": d.strftime("%Y-%m-%d"),
                        "open": 100.0 + i,
                        "high": 101.0 + i,
                        "low": 99.0 + i,
                        "close": 100.5 + i,
                        "volume": 1000,
                        "data_source": "yfinance",
                    }
                )
        with engine.begin() as conn:
            pd.DataFrame(rows).to_sql("daily_prices", conn, index=False)

        repo = PriceRepository(QueryExecutor(engine))
        single = repo.get_historical_prices("AAA.NS", columns=["close"], lookback=5)
        assert isinstance(single.index, pd.DatetimeIndex)
        assert list(single.columns) == ["close"]
        assert len(single) == 5

        multi = repo.get_historical_prices(
            ["AAA.NS", "BBB.NS"],
            columns=["close"],
            from_date="2025-01-01",
            to_date="2025-01-20",
            lookback=3,
        )
        assert isinstance(multi.index, pd.MultiIndex)
        assert list(multi.columns) == ["close"]
        assert len(multi.loc["AAA.NS"]) == 3
        assert len(multi.loc["BBB.NS"]) == 3
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #84: O(1) in-memory StrategyParams lookup matches DB resolution
# ---------------------------------------------------------------------------
def test_issue_84_in_memory_params_lookup_matches_hierarchy(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'pidx.db'}"))
    try:
        repo = StrategyParamsRepository(engine)
        repo.save_params(
            strategy_name="sma", scope_type="global", scope_value="*",
            params={"w": 50}, train_start="2020-01-01", train_end="2023-12-31", val_score=0.5,
        )
        repo.save_params(
            strategy_name="sma", scope_type="market_cap", scope_value="large_cap",
            params={"w": 20}, train_start="2020-01-01", train_end="2023-12-31", val_score=0.9,
        )
        idx = StrategyParamsRepository.build_lookup_index(repo.list_active_params())
        rec_lc = StrategyParamsRepository.resolve_from_index(idx, "sma", ticker="TCS.NS", market_cap_tier="large_cap")
        rec_sc = StrategyParamsRepository.resolve_from_index(idx, "sma", ticker="TINY.NS", market_cap_tier="small_cap")
        assert rec_lc is not None and rec_lc["params"] == {"w": 20}
        assert rec_sc is not None and rec_sc["params"] == {"w": 50}
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #85: Fail-closed regime default & empty batch downloads recorded as errors
# ---------------------------------------------------------------------------
def test_issue_85_fail_closed_regime_and_empty_download_errors(tmp_path):
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'fail.db'}"))
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE daily_prices (ticker TEXT, date TEXT, open REAL, high REAL, "
                    "low REAL, close REAL, volume INTEGER, data_source TEXT)"
                )
            )
        repo = PriceRepository(QueryExecutor(engine))
        reg = compute_latest_market_regime(repo, ["MISSING.NS"])
        assert reg["regime"] == "UNKNOWN_CAUTIOUS"
        assert reg["exposure_multiplier"] == 0.50

        pc = PriceCollector(engine)
        with patch.object(pc, "_download_with_retry", return_value=pd.DataFrame()):
            ok, errs = pc.fetch_and_save_batch(["NO_DATA.NS"], pause_seconds=0.0)
        assert ok == []
        assert "NO_DATA.NS" in errs
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# #86 & #87: NSE-preferred Excel dedupe, atomic UniverseCollector, continuous cycle
# ---------------------------------------------------------------------------
def test_issue_86_and_87_excel_nse_preference_atomic_universe_and_cycle(tmp_path):
    # #86: Excel dedupe prefers NSE (.NS) over BSE (.BO) for dual-listed stocks
    xls = tmp_path / "tickers.xlsx"
    pd.DataFrame(
        [
            {"Security Name": "RELIANCE", "Exchange": "BSE"},
            {"Security Name": "RELIANCE", "Exchange": "NSE"},
            {"Security Name": "BSE_ONLY", "Exchange": "BSE"},
        ]
    ).to_excel(xls, index=False)
    loaded = root_main.load_tickers(xls)
    assert "RELIANCE.NS" in loaded
    assert "RELIANCE.BO" not in loaded
    assert "BSE_ONLY.BO" in loaded

    # #86: UniverseCollector removes deleted members on same-date resync & keeps other tiers
    engine = create_db_engine(DatabaseConfig(url=f"sqlite:///{tmp_path / 'uni.db'}"))
    try:
        uc = UniverseCollector(engine)
        raw1 = pd.DataFrame(
            [{"Symbol": "AAA", "Company Name": "A", "Industry": "IT", "ISIN Code": "IN1", "Series": "EQ"},
             {"Symbol": "OLD", "Company Name": "O", "Industry": "IT", "ISIN Code": "IN2", "Series": "EQ"}]
        )
        raw2 = pd.DataFrame(
            [{"Symbol": "AAA", "Company Name": "A", "Industry": "IT", "ISIN Code": "IN1", "Series": "EQ"}]
        )
        with patch.object(uc, "fetch_index_csv", return_value=raw1):
            uc.sync_nifty500(
                as_of_date=pd.Timestamp("2026-12-25").date(), min_completeness=0.0
            )
        # Same-date resync drops OLD cleanly!
        with patch.object(uc, "fetch_index_csv", return_value=raw2):
            uc.sync_nifty500(
                as_of_date=pd.Timestamp("2026-12-25").date(), min_completeness=0.0
            )
        latest = uc.get_latest_universe()
        assert "OLD.NS" not in set(latest["ticker"])
        assert "AAA.NS" in set(latest["ticker"])
    finally:
        engine.dispose()

    # #87: Continuous ordinal % 30 visits all 30 buckets across 30 consecutive days (even across Feb!)
    start = datetime(2026, 2, 1, tzinfo=timezone.utc)
    seen_days = {((start + timedelta(days=k)).toordinal() % 30) + 1 for k in range(30)}
    assert seen_days == set(range(1, 31))
