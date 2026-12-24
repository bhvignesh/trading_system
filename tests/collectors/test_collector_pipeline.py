"""Unit tests for collector pipeline reliability fixes."""

import os
import subprocess
import sys
import zlib
from unittest.mock import MagicMock, patch

import pandas as pd
from sqlalchemy import create_engine

from src.collectors.base_collector import BaseCollector
from src.collectors.data_collector import DataCollectionOrchestrator, main
from src.collectors.price_collector import PriceCollector


class _DummyCollector(BaseCollector):
    def refresh_data(self, ticker: str) -> None:
        pass

    def fetch_and_save(self, ticker: str) -> None:
        pass


def test_get_tickers_for_refresh_cycle_is_deterministic_across_hash_seeds():
    tickers = [f"T{i}.NS" for i in range(60)]
    script = "\n".join(
        [
            "import json",
            "from sqlalchemy import create_engine",
            "from src.collectors.base_collector import BaseCollector",
            "class C(BaseCollector):",
            "    def refresh_data(self, t): pass",
            "    def fetch_and_save(self, t): pass",
            "e = create_engine('sqlite:///:memory:')",
            "c = C(e)",
            f"tickers = {tickers!r}",
            "print(json.dumps({d: c.get_tickers_for_refresh_cycle(tickers, d) for d in range(1, 31)}))",
            "e.dispose()",
        ]
    )

    outputs = []
    for seed in ("1", "42"):
        env = os.environ.copy()
        env["PYTHONHASHSEED"] = seed
        result = subprocess.run(
            [sys.executable, "-c", script],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        outputs.append(result.stdout.strip())

    assert outputs[0] == outputs[1]

    engine = create_engine("sqlite:///:memory:")
    try:
        collector = _DummyCollector(engine)
        target_ticker = "RAYMOND.NS"
        expected_day = (zlib.crc32(target_ticker.encode("utf-8")) % 30) + 1
        assert target_ticker in collector.get_tickers_for_refresh_cycle([target_ticker], expected_day)
    finally:
        engine.dispose()


def test_orchestrator_skips_double_fetch_only_for_succeeded_refreshes():
    engine = create_engine("sqlite:///:memory:")
    try:
        with patch("src.collectors.data_collector.create_db_engine", return_value=engine):
            orchestrator = DataCollectionOrchestrator(max_workers=1, request_delay=0.0, batch_delay=0.0)

        orchestrator.price_collector = MagicMock()
        orchestrator.info_collector = MagicMock()
        orchestrator.statements_collector = MagicMock()
        orchestrator.statements_collector.financial_statements = []

        # "OK.NS" succeeds both refreshes; "FAIL_PRICE.NS" fails price refresh only;
        # "OTHER.NS" is not scheduled for full refresh.
        orchestrator.price_collector.get_tickers_for_refresh_cycle.return_value = [
            "OK.NS",
            "FAIL_PRICE.NS",
        ]
        orchestrator.price_collector.fetch_and_save_batch.side_effect = (
            lambda tickers, batch_size, pause_seconds: (list(tickers), {})
        )

        def refresh_price(ticker):
            if ticker == "FAIL_PRICE.NS":
                raise RuntimeError("transient network error")

        orchestrator.price_collector.refresh_data.side_effect = refresh_price

        results = orchestrator.run_collection_cycle(["OK.NS", "FAIL_PRICE.NS", "OTHER.NS"])

        incremental_price_calls = orchestrator.price_collector.fetch_and_save_batch.call_args.args[0]
        info_fetch_calls = [
            call.args[0] for call in orchestrator.info_collector.fetch_and_save.call_args_list
        ]

        # OK.NS succeeded in Phase 1 so must not be re-fetched in Phases 2 or 3.
        assert incremental_price_calls == ["FAIL_PRICE.NS", "OTHER.NS"]
        assert info_fetch_calls == ["OTHER.NS"]
        assert results["success_counts"]["price"] == 3
        assert results["success_counts"]["info"] == 3
        assert results["error_counts"]["price"] == 1
        assert results["error_counts"]["info"] == 0
    finally:
        engine.dispose()


def test_price_collector_strips_timezone_preserving_local_date():
    engine = create_engine("sqlite:///:memory:")
    try:
        collector = PriceCollector(engine)
        dates = pd.DatetimeIndex(
            ["2026-12-23 00:00:00+05:30", "2026-12-24 00:00:00+05:30"],
            name="Date",
        )
        raw = pd.DataFrame(
            {
                "Open": [100.0, 102.0],
                "High": [105.0, 106.0],
                "Low": [99.0, 101.0],
                "Close": [104.0, 105.0],
                "Volume": [1000, 1200],
            },
            index=dates,
        )

        processed = collector._process_price_data(raw, "RAYMOND.NS")
        assert processed["date"].dt.tz is None
        assert processed["date"].tolist() == [
            pd.Timestamp("2026-12-23 00:00:00"),
            pd.Timestamp("2026-12-24 00:00:00"),
        ]

        # Already timezone-naive input remains valid and unchanged.
        naive_raw = raw.copy()
        naive_raw.index = naive_raw.index.tz_localize(None)
        processed_naive = collector._process_price_data(naive_raw, "RAYMOND.NS")
        assert processed_naive["date"].dt.tz is None
        assert processed_naive["date"].tolist() == processed["date"].tolist()
    finally:
        engine.dispose()


def test_orchestrator_context_manager_and_main_dispose_engine():
    mock_engine = MagicMock()
    with patch("src.collectors.data_collector.create_db_engine", return_value=mock_engine):
        with DataCollectionOrchestrator(max_workers=1) as orchestrator:
            assert orchestrator.db_engine is mock_engine
            mock_engine.dispose.assert_not_called()
        mock_engine.dispose.assert_called_once()

    mock_engine.reset_mock()
    with (
        patch("src.collectors.data_collector.create_db_engine", return_value=mock_engine),
        patch.object(DataCollectionOrchestrator, "run_collection_cycle", return_value={"ok": True}),
    ):
        result = main(["RAYMOND.NS"])

    assert result == {"ok": True}
    mock_engine.dispose.assert_called_once()
