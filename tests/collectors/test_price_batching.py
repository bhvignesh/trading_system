"""Unit tests for batched price downloads and throttling."""

from datetime import datetime, timedelta
from unittest.mock import patch

import pandas as pd
from sqlalchemy import create_engine, text

from src.collectors.price_collector import PriceCollector


def _multi_ticker_df(tickers, dates, offset=0.0):
    frames = {}
    for idx, ticker in enumerate(tickers):
        base = 100.0 + idx * 10.0 + offset
        frames[ticker] = pd.DataFrame(
            {
                "Open": [base] * len(dates),
                "High": [base + 5.0] * len(dates),
                "Low": [base - 2.0] * len(dates),
                "Close": [base + 3.0] * len(dates),
                "Volume": [1000] * len(dates),
            },
            index=dates,
        )
    return pd.concat(frames, axis=1)


def test_fetch_and_save_batch_groups_jobs_filters_overlap_and_throttles():
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        today = datetime.now().date()
        yesterday = today - timedelta(days=1)
        three_days_ago = today - timedelta(days=3)

        # Seed UP_TO_DATE.NS with today, INC.NS with three_days_ago; NEW.NS has no rows.
        seed = pd.DataFrame(
            [
                {
                    "date": pd.Timestamp(today),
                    "open": 100.0, "high": 105.0, "low": 99.0, "close": 102.0,
                    "volume": 500, "ticker": "UP_TO_DATE.NS",
                    "updated_at": datetime.now(), "data_source": "yfinance",
                },
                {
                    "date": pd.Timestamp(three_days_ago),
                    "open": 200.0, "high": 205.0, "low": 199.0, "close": 202.0,
                    "volume": 600, "ticker": "INC.NS",
                    "updated_at": datetime.now(), "data_source": "yfinance",
                },
            ]
        )
        collector._ensure_table_schema("daily_prices", seed)
        collector._save_to_database(
            seed, "daily_prices", ["date", "open", "high", "low", "close", "volume", "ticker"]
        )

        tz_dates_inc = pd.DatetimeIndex(
            [
                pd.Timestamp(three_days_ago).tz_localize("Asia/Kolkata"),
                pd.Timestamp(yesterday).tz_localize("Asia/Kolkata"),
            ],
            name="Date",
        )
        tz_dates_new = pd.DatetimeIndex(
            [pd.Timestamp(yesterday).tz_localize("Asia/Kolkata")],
            name="Date",
        )

        def fake_download(
            tickers,
            period=None,
            group_by=None,
            auto_adjust=True,
            actions=False,
            progress=False,
            threads=False,
            start=None,
        ):
            assert auto_adjust is False
            assert actions is True
            if period == "max":
                assert tickers == ["NEW.NS"]
                return _multi_ticker_df(["NEW.NS"], tz_dates_new)
            assert tickers == ["INC.NS"]
            # Match stored close (202.0) on three_days_ago so split-healing does not trigger
            return _multi_ticker_df(["INC.NS"], tz_dates_inc, offset=99.0)

        with (
            patch("src.collectors.price_collector.yf.download", side_effect=fake_download) as mock_dl,
            patch("src.collectors.price_collector.time.sleep") as mock_sleep,
        ):
            succeeded, errors = collector.fetch_and_save_batch(
                ["UP_TO_DATE.NS", "NEW.NS", "INC.NS"],
                batch_size=2,
                pause_seconds=1.5,
            )

        assert errors == {}
        assert set(succeeded) == {"UP_TO_DATE.NS", "NEW.NS", "INC.NS"}
        assert mock_dl.call_count == 2
        # Sleeps once between the 2 jobs, never after the last job.
        mock_sleep.assert_called_once_with(1.5)

        with engine.connect() as conn:
            inc_rows = conn.execute(
                text("SELECT date FROM daily_prices WHERE ticker='INC.NS' ORDER BY date")
            ).fetchall()
            new_rows = conn.execute(
                text("SELECT date FROM daily_prices WHERE ticker='NEW.NS' ORDER BY date")
            ).fetchall()

        # Overlapping three_days_ago row was filtered out for INC.NS.
        assert len(inc_rows) == 2
        assert len(new_rows) == 1
        assert "+05:30" not in str(new_rows[0][0])
    finally:
        engine.dispose()


def test_fetch_and_save_batch_isolates_chunk_failures():
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        dates = pd.DatetimeIndex([pd.Timestamp("2026-12-20")], name="Date")

        calls = []

        def flaky_download(tickers, **kwargs):
            calls.append(list(tickers))
            if "BAD.NS" in tickers:
                raise RuntimeError("429 Too Many Requests")
            return _multi_ticker_df(tickers, dates)

        with (
            patch("src.collectors.price_collector.yf.download", side_effect=flaky_download),
            patch("src.collectors.price_collector.time.sleep"),
        ):
            succeeded, errors = collector.fetch_and_save_batch(
                ["BAD.NS", "GOOD.NS"], batch_size=1, pause_seconds=0.5
            )

        assert calls == [["BAD.NS"], ["GOOD.NS"]]
        assert succeeded == ["GOOD.NS"]
        assert "BAD.NS" in errors
        assert "429" in errors["BAD.NS"]
    finally:
        engine.dispose()


def test_fetch_and_save_batch_auto_heals_stock_split():
    """If Yahoo's adjusted close on latest_date differs >0.5%, trigger full refresh."""
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        today = datetime.now().date()
        d1 = today - timedelta(days=4)
        d2 = today - timedelta(days=3)
        d3 = today - timedelta(days=1)

        # Pre-split prices stored in DB (200 -> 204)
        seed = pd.DataFrame(
            [
                {
                    "date": pd.Timestamp(d1),
                    "open": 198.0, "high": 205.0, "low": 196.0, "close": 200.0,
                    "volume": 500, "ticker": "SPLIT.NS",
                    "updated_at": datetime.now(), "data_source": "yfinance",
                },
                {
                    "date": pd.Timestamp(d2),
                    "open": 200.0, "high": 208.0, "low": 199.0, "close": 204.0,
                    "volume": 600, "ticker": "SPLIT.NS",
                    "updated_at": datetime.now(), "data_source": "yfinance",
                },
            ]
        )
        collector._ensure_table_schema("daily_prices", seed)
        collector._save_to_database(
            seed, "daily_prices", ["date", "open", "high", "low", "close", "volume", "ticker"]
        )

        # Yahoo now returns post-2:1-split prices (100, 102, 105)
        def fake_download(tickers, period=None, **kwargs):
            if period == "max":
                dates = pd.DatetimeIndex([pd.Timestamp(d1), pd.Timestamp(d2), pd.Timestamp(d3)], name="Date")
                return pd.concat(
                    {
                        "SPLIT.NS": pd.DataFrame(
                            {
                                "Open": [99.0, 100.0, 102.0],
                                "High": [102.5, 104.0, 106.0],
                                "Low": [98.0, 99.5, 101.0],
                                "Close": [100.0, 102.0, 105.0],
                                "Volume": [1000, 1200, 1300],
                            },
                            index=dates,
                        )
                    },
                    axis=1,
                )
            dates = pd.DatetimeIndex([pd.Timestamp(d2), pd.Timestamp(d3)], name="Date")
            return pd.concat(
                {
                    "SPLIT.NS": pd.DataFrame(
                        {
                            "Open": [100.0, 102.0],
                            "High": [104.0, 106.0],
                            "Low": [99.5, 101.0],
                            "Close": [102.0, 105.0],
                            "Volume": [1200, 1300],
                        },
                        index=dates,
                    )
                },
                axis=1,
            )

        with (
            patch("src.collectors.price_collector.yf.download", side_effect=fake_download) as mock_dl,
            patch("src.collectors.price_collector.time.sleep"),
        ):
            succeeded, errors = collector.fetch_and_save_batch(["SPLIT.NS"], pause_seconds=0.0)

        assert errors == {}
        assert succeeded == ["SPLIT.NS"]
        # First incremental call detected the 50% adjustment; second call did period='max'
        assert mock_dl.call_count == 2

        with engine.connect() as conn:
            closes = [
                r[0]
                for r in conn.execute(
                    text("SELECT close FROM daily_prices WHERE ticker='SPLIT.NS' ORDER BY date")
                ).fetchall()
            ]
        # Entire history is now cleanly adjusted (100, 102, 105 — no 200->105 seam!)
        assert closes == [100.0, 102.0, 105.0]
    finally:
        engine.dispose()


def test_refresh_data_batch_preserves_existing_rows_on_empty_response():
    """If yfinance returns empty data on refresh, existing DB history must not be wiped."""
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        seed = pd.DataFrame(
            [
                {
                    "date": pd.Timestamp("2025-06-13"),
                    "open": 100.0, "high": 105.0, "low": 99.0, "close": 102.0,
                    "volume": 500, "ticker": "DELISTED.NS",
                    "updated_at": datetime.now(), "data_source": "yfinance",
                }
            ]
        )
        collector._ensure_table_schema("daily_prices", seed)
        collector._save_to_database(
            seed, "daily_prices", ["date", "open", "high", "low", "close", "volume", "ticker"]
        )

        with patch("src.collectors.price_collector.yf.download", return_value=pd.DataFrame()):
            succeeded, errors = collector.refresh_data_batch(["DELISTED.NS"], pause_seconds=0.0)

        assert succeeded == []
        assert "DELISTED.NS" in errors

        with engine.connect() as conn:
            count = conn.execute(
                text("SELECT COUNT(*) FROM daily_prices WHERE ticker='DELISTED.NS'")
            ).scalar()
        assert count == 1
    finally:
        engine.dispose()
