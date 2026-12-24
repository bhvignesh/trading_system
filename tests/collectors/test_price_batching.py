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

        def fake_download(tickers, period=None, group_by=None, progress=False, threads=False, start=None):
            if period == "max":
                assert tickers == ["NEW.NS"]
                return _multi_ticker_df(["NEW.NS"], tz_dates_new)
            assert tickers == ["INC.NS"]
            return _multi_ticker_df(["INC.NS"], tz_dates_inc)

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
