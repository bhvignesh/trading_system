"""Test verifying BaseCollector.save_signals delegates to SignalRepository."""

import pandas as pd
from sqlalchemy import create_engine, text

from src.collectors.base_collector import BaseCollector


class _DummyCollector(BaseCollector):
    def refresh_data(self, ticker: str) -> None:
        pass

    def fetch_and_save(self, ticker: str) -> None:
        pass


def test_base_collector_save_signals_delegates_to_signal_repository():
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = _DummyCollector(engine)
        df = pd.DataFrame(
            [{"ticker": "AAA.NS", "date": "2024-01-02", "signal": 1, "signal_strength": 0.8}]
        )
        collector.save_signals(df, strategy_name="sma")

        with engine.connect() as conn:
            rows = conn.execute(text("SELECT ticker, strategy_name, signal FROM signals")).fetchall()
        assert rows == [("AAA.NS", "sma", 1)]
    finally:
        engine.dispose()
