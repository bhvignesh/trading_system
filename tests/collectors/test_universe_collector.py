"""Offline unit tests for NSE Nifty 500 UniverseCollector."""

from datetime import date
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, text

from src.collectors.universe_collector import UniverseCollector


def _mock_response(csv_text: str) -> MagicMock:
    resp = MagicMock()
    resp.text = csv_text
    resp.raise_for_status.return_value = None
    return resp


def test_universe_collector_sync_filters_dummy_and_tracks_dated_snapshots():
    large_csv = (
        "Company Name,Industry,Symbol,Series,ISIN Code\n"
        "Reliance Industries,Oil Gas,RELIANCE,EQ,INE002A01018\n"
        "Dummy Demerger,Other,DUMMYRELI,EQ,INE000000000\n"
        "Preference Share,Other,PREFCO,BE,INE111111111\n"
    )
    mid_csv = (
        "Company Name,Industry,Symbol,Series,ISIN Code\n"
        "APL Apollo Tubes,Capital Goods,APLAPOLLO,EQ,INE702C01027\n"
    )
    small_csv = (
        "Company Name,Industry,Symbol,Series,ISIN Code\n"
        "Raymond Ltd,Textiles,RAYMOND,EQ,INE301A01014\n"
    )

    responses = {
        "nifty100": large_csv,
        "midcap150": mid_csv,
        "smallcap250": small_csv,
    }

    def fake_get(url, headers=None, timeout=20):
        for key, body in responses.items():
            if key in url:
                return _mock_response(body)
        raise AssertionError(f"Unexpected URL: {url}")

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = UniverseCollector(engine)
        with patch("src.collectors.universe_collector.requests.get", side_effect=fake_get):
            df1 = collector.sync_nifty500(
                as_of_date=date(2026, 6, 1), min_completeness=0.0
            )
            # Re-running same date is idempotent
            collector.sync_nifty500(
                as_of_date=date(2026, 6, 1), min_completeness=0.0
            )
            # Later snapshot preserves prior date for point-in-time history
            collector.sync_nifty500(
                as_of_date=date(2026, 12, 25), min_completeness=0.0
            )

        assert len(df1) == 3
        assert set(df1["ticker"]) == {"RELIANCE.NS", "APLAPOLLO.NS", "RAYMOND.NS"}

        with engine.connect() as conn:
            total_rows = conn.execute(text("SELECT COUNT(*) FROM universe_membership")).scalar()
        assert total_rows == 6  # 3 rows x 2 distinct snapshot dates

        assert collector.get_latest_tickers() == ["RELIANCE.NS", "APLAPOLLO.NS", "RAYMOND.NS"]
        assert collector.get_latest_tickers(market_cap_tier="large_cap") == ["RELIANCE.NS"]
        assert collector.get_latest_tickers(industry="Textiles") == ["RAYMOND.NS"]
    finally:
        engine.dispose()
